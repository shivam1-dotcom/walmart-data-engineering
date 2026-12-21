"""Offline contracts, pagination boundaries, cloud request shapes and S3 simulation."""

from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import boto3
import pytest
from moto import mock_aws

from databricks_notebooks.__main__ import LOOKUP_ROOT, batch_dir
from databricks_notebooks.config.sources import LOOKUPS, SOURCES, Source
from databricks_notebooks.ingestion.job import run_job
from databricks_notebooks.ingestion.postgres import local_jdbc_options
from databricks_notebooks.shared.lookups import (
    download,
    object_prefix,
    publish,
    read_release,
    release_id,
    validate_csv,
)
from databricks_notebooks.shared.staging import (
    arrow_schema,
    check_batch,
    filenames,
    stage,
    upload_volume,
)
from databricks_notebooks.shared.windows import FLOOR, Window, parse_utc, plan_window

END = datetime(2026, 1, 1, tzinfo=UTC)
EARLY = END - timedelta(days=1)
VOLUME = "/Volumes/workspace/walmart_landing/retail"


def test_contracts_cover_all_source_columns():
    assert len(SOURCES) == 5
    assert len(set(filenames())) == 7
    for source in SOURCES:
        assert list(source.columns) == arrow_schema(source).names
        assert source.key in source.columns
        assert source.columns[source.watermark] == "TIMESTAMP"
    assert SOURCES[0].columns["postal_code"] == "STRING"
    assert SOURCES[-1].columns["line_total"] == "DECIMAL(13,2)"


def test_incremental_boundaries_and_timezone():
    assert plan_window(None, END) == Window(FLOOR, END)
    assert plan_window(EARLY, END).start == EARLY - timedelta(minutes=5)
    assert plan_window(END, END) is None
    assert parse_utc("2026-01-01T05:30:00+05:30") == END
    assert parse_utc("2026-01-01T00:00:00Z") == END
    with pytest.raises(ValueError):
        parse_utc("2026-01-01")
    with pytest.raises(ValueError):
        Window(END, EARLY)
    with pytest.raises(ValueError):
        plan_window(EARLY, END, overlap_minutes=-1)
    query = Window(EARLY, END).query(SOURCES[0])
    assert "FROM retail.stores" in query
    assert "updated_at >= TIMESTAMPTZ" in query and "updated_at < TIMESTAMPTZ" in query


def test_overlapping_extract_and_backfill_rules():
    with pytest.raises(ValueError, match="gap"):
        plan_window(EARLY, END, available_from=EARLY)
    assert plan_window(EARLY, END, available_from=EARLY - timedelta(hours=1))
    replay = Window(EARLY, END, "backfill")
    assert plan_window(END, END, backfill=replay) == replay
    with pytest.raises(ValueError, match="covered"):
        plan_window(END, END, backfill=replay, available_from=END)
    with pytest.raises(ValueError):
        plan_window(END, EARLY, backfill=replay)


@pytest.mark.parametrize("bad_name", ["../secret", "x;DROP", "a.b", "a b", "a`b"])
def test_untrusted_identifiers_cannot_enter_sql_or_paths(bad_name):
    with pytest.raises(ValueError):
        Window(EARLY, END).query(Source(bad_name, "key", "name STRING"))
    with pytest.raises(ValueError):
        batch_dir(bad_name)


def test_credentials_are_never_part_of_jdbc_url():
    options = local_jdbc_options("postgresql://example:placeholder@127.0.0.1:5432/retail")
    assert options["url"] == "jdbc:postgresql://127.0.0.1:5432/retail"
    with pytest.raises(ValueError):
        local_jdbc_options("postgresql://example:placeholder@remote.example/retail")


@pytest.mark.parametrize(
    "bad_csv",
    [
        "wrong,header\nAA,Food",
        "category_code,category_name,department\n",
        "category_code,category_name,department\nA,One,Food\nA,Two,Home",
        "category_code,category_name,department\nA,One,",
        "category_code,category_name,department\nA,One,Home,Extra",
    ],
)
def test_invalid_lookups_rejected(bad_csv):
    with pytest.raises(ValueError):
        validate_csv(LOOKUPS[0], bad_csv.encode())


@mock_aws
def test_s3_first_publish_repeat_and_tamper():
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "walmart-synthetic-tests"
    s3.create_bucket(Bucket=bucket)
    data = read_release(LOOKUP_ROOT)
    release = publish(s3, bucket, "lookups/", LOOKUP_ROOT)
    assert release == release_id(data) == publish(s3, bucket, "lookups/", LOOKUP_ROOT)
    assert download(s3, bucket, "lookups/", release) == data
    assert s3.list_objects_v2(Bucket=bucket)["KeyCount"] == 2
    key = object_prefix("lookups/", release) + "state_regions.csv"
    assert s3.head_object(Bucket=bucket, Key=key)["ServerSideEncryption"] == "AES256"
    edited = data["state_regions.csv"].replace(b"South", b"East")
    s3.put_object(Bucket=bucket, Key=key, Body=edited)
    with pytest.raises(ValueError, match="checksum"):
        download(s3, bucket, "lookups/", release)
    with pytest.raises(ValueError, match="content"):
        publish(s3, bucket, "lookups/", LOOKUP_ROOT)


def test_volume_publish_and_incomplete_snapshot(scratch):
    folder = scratch / "batch_1"

    def fake_extract(conn, directory, start, **kwargs):
        import pyarrow.parquet as pq

        for source in SOURCES:
            pq.write_table(
                arrow_schema(source).empty_table(), directory / (source.name + ".parquet")
            )
        return {
            "start": start.isoformat(),
            "end": END.isoformat(),
            "counts": {source.name: 0 for source in SOURCES},
        }

    with patch("databricks_notebooks.shared.staging.extract", side_effect=fake_extract):
        stage(None, folder, read_release(LOOKUP_ROOT))
    sdk = Mock()
    dest = upload_volume(sdk, folder, VOLUME)
    assert dest == VOLUME + "/batch_1"
    assert sdk.upload.call_count == 8
    assert sdk.upload.call_args.args[0] == dest + "/manifest.json"
    assert all(not call.kwargs["overwrite"] for call in sdk.upload.call_args_list)
    (folder / "orders.parquet").write_bytes(b"damaged")
    with pytest.raises(ValueError, match="corrupted"):
        check_batch(folder)


@pytest.mark.parametrize(
    "bad_params",
    [
        {},
        {"jdbc_connection": "demo"},
        {"batch_path": "../tmp"},
        {"jdbc_connection": "demo", "batch_path": VOLUME + "/batch_1"},
        {"jdbc_connection": "postgresql://fake/", "lookup_path": "s3://example/lookup"},
        {"jdbc_connection": "demo", "lookup_path": "s3://example/../bad"},
        {"batch_path": VOLUME + "/batch_1", "backfill_start": "2025-01-01T00:00:00Z"},
    ],
)
def test_invalid_job_inputs_fail_before_spark(bad_params):
    spark = Mock()
    with pytest.raises(ValueError):
        run_job(spark, {"catalog": "workspace", **bad_params})
    spark.sql.assert_not_called()


def test_serverless_connection_uses_managed_credentials():
    spark = Mock()
    with patch("databricks_notebooks.ingestion.job.ingest") as ingest:
        run_job(
            spark,
            {
                "catalog": "workspace",
                "jdbc_connection": "retail_source",
                "lookup_path": "s3://walmart-example/lookups/release/",
            },
        )
        assert ingest.call_args.kwargs["jdbc"] == {"databricks.connection": "retail_source"}
        assert ingest.call_args.kwargs["lookup_root"] == "s3://walmart-example/lookups/release"
        spark.sql.assert_called_once_with(
            "CREATE SCHEMA IF NOT EXISTS `workspace`.`walmart_bronze`"
        )
