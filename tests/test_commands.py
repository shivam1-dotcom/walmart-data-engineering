"""Exercise the actual parsers, failure boundaries and orchestration without cloud access."""

import io
import json
import os
import runpy
import sys
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import boto3
import psycopg
import pytest
from databricks.sdk.errors import ResourceAlreadyExists
from moto import mock_aws
from psycopg.conninfo import make_conninfo

from databricks_notebooks import __main__ as bronze
from databricks_notebooks import verify
from databricks_notebooks.ingestion import job, pipeline
from databricks_notebooks.shared import local_spark
from databricks_notebooks.shared.staging import check_batch
from retail.config import EXAMPLE, load
from retail.inputs import read, stage_csv
from scripts import warehouse
from sql_source import __main__ as source
from sql_source import database


def invoke(monkeypatch, capsys, module, *args):
    monkeypatch.setattr(sys, "argv", ["test", *args])
    module.main()
    return json.loads(capsys.readouterr().out)


@pytest.mark.skipif(os.getenv("WALMART_TEST_LOCAL") != "1", reason="Disposable PostgreSQL required")
def test_cli_migrate_seed_stage_reconcile_and_change(
    isolated_database, monkeypatch, scratch, capsys
):
    """Use the real DB client, with the URL forced to our database for this module."""
    monkeypatch.setenv("DATABASE_URL", make_conninfo(**isolated_database))
    monkeypatch.setenv("RETAIL_SOURCE_SCHEMA", "retail")
    monkeypatch.setattr(bronze, "ROOT", scratch)
    monkeypatch.setattr(bronze, "LANDING", scratch / "batches")

    def run(*args):
        return invoke(monkeypatch, capsys, source, *args)

    assert run("init")["applied"] == ["001_retail.sql"]
    assert not run("init")["applied"]
    args = ("seed", "--customers", "30", "--orders", "200")
    assert run(*args)["loaded"]
    assert not run(*args)["loaded"]
    check = run("validate")
    assert check["counts"]["orders"] == 200
    assert not any(check["violations"].values())
    assert check["sales"]
    batch = invoke(monkeypatch, capsys, bronze, "stage")
    assert check_batch(bronze.batch_dir(batch["batch"]))["counts"] == check["counts"]
    change = ("demo-change", "--batch-id", "recovery")
    assert not run(*change)["replayed"]
    assert run(*change)["replayed"]
    assert run("validate")["counts"]["orders"] == 201
    with pytest.raises(SystemExit, match="batch ID"):
        run("demo-change", "--batch-id", "../path")


def test_no_database_or_private_exception_in_output(monkeypatch, scratch, capsys):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setattr(database, "BASE", scratch / "sql_source")
    with pytest.raises(SystemExit, match="Set DATABASE_URL"):
        invoke(monkeypatch, capsys, source, "init")
    marker = "do-not-log-payload"
    monkeypatch.setattr(source, "connect", Mock(side_effect=psycopg.OperationalError(marker)))
    with pytest.raises(SystemExit, match="SQLSTATE") as failure:
        invoke(monkeypatch, capsys, source, "validate")
    assert marker not in str(failure.value) + capsys.readouterr().err
    monkeypatch.setattr(bronze, "ROOT", scratch)
    monkeypatch.setattr(verify, "reconcile", Mock(side_effect=ValueError(marker)))
    with pytest.raises(SystemExit, match="Bronze verify failed") as failure:
        invoke(monkeypatch, capsys, bronze, "verify")
    assert marker not in str(failure.value) + capsys.readouterr().err


def test_immutable_volume_resume_and_conflicting_content(monkeypatch, scratch):
    """Simulate a lost connection mid-upload. Check the manifest is always last."""
    import databricks.sdk

    monkeypatch.setattr(bronze, "LANDING", scratch)
    batch = scratch / "partial"
    stage_csv(read(load(EXAMPLE)), batch, datetime(2026, 1, 1, tzinfo=UTC))
    destination = "/Volumes/retail/landing/feeds"
    cli = bronze.arguments(["upload", "--batch", batch.name, "--volume", destination])
    saved = {}
    provider = Mock()

    def put(path, handle, *, overwrite):
        assert not overwrite
        if path in saved:
            raise ResourceAlreadyExists("immutable")
        if len(saved) == 2 and provider.upload.call_count == 3:
            raise TimeoutError
        saved[path] = handle.read()

    def get(path):
        return SimpleNamespace(contents=io.BytesIO(saved[path]))

    provider.upload.side_effect = put
    provider.download.side_effect = get
    monkeypatch.setattr(databricks.sdk, "WorkspaceClient", lambda: SimpleNamespace(files=provider))
    with pytest.raises(TimeoutError):
        bronze.execute(cli)
    assert len(saved) == 2
    assert not any(key.endswith("manifest.json") for key in saved)
    for _ in range(2):
        assert bronze.execute(cli) == {"batch_path": destination + "/partial"}
        assert len(saved) == 8
        assert next(reversed(saved)).endswith("manifest.json")
    saved[next(iter(saved))] = b"different"
    with pytest.raises(ValueError, match="Conflicting upload"):
        bronze.execute(cli)
    provider.download.side_effect = lambda path: SimpleNamespace(contents=None)
    with pytest.raises(ValueError, match="Unable to verify"):
        bronze.execute(cli)


@mock_aws
def test_publish_and_fetch_release_at_command_boundary(monkeypatch, scratch):
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("S3_BUCKET", "invalid bucket")
    with pytest.raises(ValueError, match="S3_BUCKET"):
        bronze.s3_settings()
    monkeypatch.setenv("S3_BUCKET", "demo-retail-lookups")
    monkeypatch.setenv("S3_LOOKUP_PREFIX", "stores/maps/")
    monkeypatch.setattr(bronze, "LANDING", scratch)
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="demo-retail-lookups")
    result = bronze.execute(bronze.arguments(["s3-publish"]))
    assert result["prefix"] == f"s3://demo-retail-lookups/stores/maps/{result['release']}/"
    monkeypatch.setattr(database, "connect", Mock(side_effect=ConnectionError))
    with pytest.raises(ConnectionError):
        bronze.execute(bronze.arguments(["stage", "--s3-release", result["release"]]))
    database.connect.assert_called_once()


@pytest.mark.parametrize(
    "options",
    [
        [],
        ["--start", "2025-02-01T00:00:00Z"],
        ["--table", "orders"],
        ["--overlap-minutes", "-1"],
        ["--batch", "../escape"],
    ],
)
def test_bad_local_calls_do_not_start_a_jvm(monkeypatch, options):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setattr(local_spark, "local_session", Mock(side_effect=AssertionError))
    with pytest.raises(ValueError):
        bronze.execute(bronze.arguments(["local", *options]))
    local_spark.local_session.assert_not_called()


def test_local_spark_stops_on_failed_backfill(monkeypatch, scratch):
    monkeypatch.setattr(bronze, "LAKE", scratch)
    spark = Mock()
    monkeypatch.setattr(local_spark, "local_session", lambda: spark)
    monkeypatch.setattr(pipeline, "ingest", Mock(side_effect=RuntimeError))
    with pytest.raises(RuntimeError):
        bronze.execute(
            bronze.arguments(
                [
                    "local",
                    "--batch",
                    "retry",
                    "--start",
                    "2025-02-01T00:00:00Z",
                    "--end",
                    "2025-02-02T00:00:00Z",
                    "--table",
                    "orders",
                ]
            )
        )
    options = pipeline.ingest.call_args.kwargs
    assert options["backfill"].mode == "backfill"
    assert options["tables"] == ("orders",)
    assert options["jdbc"] is None
    spark.stop.assert_called_once()


def test_notebook_widget_defaults_and_job_result(monkeypatch):
    dbutils, spark = Mock(), Mock()
    widgets = {}
    dbutils.widgets.text.side_effect = widgets.setdefault
    dbutils.widgets.getAll.return_value = widgets
    monkeypatch.setitem(
        sys.modules,
        "databricks.sdk.runtime",
        SimpleNamespace(
            dbutils=dbutils,
            spark=spark,
        ),
    )
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(job, "run_job", Mock(return_value=[{"rows_written": 3}]))
    runpy.run_path(str(bronze.ROOT / "databricks_notebooks" / "bronze_job.py"))
    assert widgets["schema"] == "walmart_bronze"
    assert widgets["source_schema"] == "retail" and widgets["overlap_minutes"] == "5"
    assert not widgets["batch_path"] and not widgets["jdbc_connection"]
    job.run_job.assert_called_once_with(spark, widgets)
    spark.sql.assert_called_once_with("SET TIME ZONE 'UTC'")
    assert json.loads(dbutils.notebook.exit.call_args.args[0])[0]["rows_written"] == 3


@pytest.mark.parametrize(
    "args,steps",
    [
        (["local", "--quiet"], ["snapshot", "run", "test"]),
        (["databricks", "--step", "test"], ["test"]),
        (["local", "--step", "load"], []),
        (["check"], ["compile"]),
        (["check", "--step", "test"], None),
        (["databricks", "--step", "load"], None),
    ],
)
def test_warehouse_phase_selection(monkeypatch, scratch, args, steps):
    monkeypatch.setattr(warehouse, "PROJECT", scratch)
    monkeypatch.setattr(warehouse, "copy_bronze", Mock(return_value={"orders": 5}))
    monkeypatch.setattr(warehouse, "run_dbt", Mock())
    monkeypatch.setattr(sys, "argv", ["warehouse", *args])
    if steps is None:
        with pytest.raises(SystemExit):
            warehouse.main()
        warehouse.run_dbt.assert_not_called()
        warehouse.copy_bronze.assert_not_called()
        return
    warehouse.main()
    assert [call.args[1] for call in warehouse.run_dbt.call_args_list] == steps
    assert warehouse.copy_bronze.called == (args[0] == "local")
    assert all(
        call.kwargs["quiet"] == ("--quiet" in args) for call in warehouse.run_dbt.call_args_list
    )
