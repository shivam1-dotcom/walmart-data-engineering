"""Generate a new synthetic batch from a disposable PostgreSQL database."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from uuid import uuid4

import boto3
import psycopg

from databricks_notebooks.shared.lookups import download, publish, read_release, release_id
from databricks_notebooks.shared.staging import check_batch, checksum, filenames, stage
from sql_source.database import counts, migrate, validate
from sql_source.seed.generate import SeedConfig
from sql_source.seed.load import seed

from .common import (
    BATCH_PATTERN,
    FIXTURE,
    ROOT,
    SOURCE,
    isolated_database,
    load,
    require,
    revision,
    save,
)

LOOKUPS = SOURCE / "data" / "lookups"


def check_maps() -> dict[str, bytes]:
    """Round-trip the packaged CSVs twice through Moto without contacting AWS."""
    from moto import mock_aws

    values = read_release(LOOKUPS)
    key = release_id(values)
    bucket = "synthetic-retail-test"
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=bucket)
        for _ in range(2):
            require(publish(s3, bucket, "retail/lookups", LOOKUPS) == key, "Lookup ID mismatch.")
        require(download(s3, bucket, "retail/lookups", key) == values, "Lookup bytes changed.")
        require(s3.list_objects_v2(Bucket=bucket)["KeyCount"] == len(values), "Duplicate maps.")
    return values


def build() -> tuple[dict[str, Any], Path]:
    """Create the only input format accepted by the optional live verifier."""
    sha = revision()
    maps = check_maps()
    batch = ROOT / ("retail_010_" + uuid4().hex[:10])
    with isolated_database() as params:
        with psycopg.connect(**params) as conn:
            migrate(conn)
            require(seed(conn, SeedConfig()), "Clean seed failed.")
        with psycopg.connect(**params) as conn:
            require(not seed(conn, SeedConfig()), "Source replay was not idempotent.")
            rows = counts(conn)
            quality = validate(conn)
            require(quality and not any(quality.values()), "Source checks failed.")
            metrics = conn.execute("""
                SELECT count(distinct o.order_id), sum(i.quantity), sum(i.line_total),
                       sum(i.line_total - i.unit_cost * i.quantity)
                FROM retail.orders o JOIN retail.order_items i USING (order_id)
                WHERE o.status = 'completed'
            """).fetchone()
            require(
                metrics
                and tuple(map(str, metrics)) == ("18806", "110339", "829283.04", "233173.85"),
                "Source totals mismatch.",
            )
        with psycopg.connect(**params) as conn:
            manifest = stage(conn, batch, maps)
        require(
            check_batch(batch) == manifest and manifest["counts"] == rows,
            "Staged manifest mismatch.",
        )
    state = {
        "version": FIXTURE,
        "commit": sha,
        "seed": 42,
        "synthetic": True,
        "batch": batch.name,
        "manifest_sha256": checksum(batch / "manifest.json"),
        "lookup_release": manifest["release"],
        "source_tables": rows,
        "violations": quality,
        "source_replay_inserts": 0,
        "orders_completed": metrics[0],
        "units": metrics[1],
        "sales_usd": str(metrics[2]),
        "profit_usd": str(metrics[3]),
        "lookups_s3_test": "Moto simulation only",
        "lookup_rows": {"category_map": 8, "state_regions": 11},
        "staged_files": len(filenames()) + 1,
    }
    save(batch.parent / "runs" / batch.name / "source-checks.json", state)
    return state, batch


def inputs(*, live: bool = False) -> tuple[dict[str, Any], Path, str]:
    """Read only the last fully verified local batch. Fail closed on changes or stale evidence."""
    record = ROOT / "verified.json"
    require(record.is_file(), "Run python -m deployment.local_run first.")
    state = load(record)
    require(
        state.get("synthetic") is True
        and state.get("version") == FIXTURE
        and state.get("seed") == 42,
        "Expected the bundled synthetic fixture.",
    )
    require(re.fullmatch(BATCH_PATTERN, state["batch"]), "Invalid batch ID.")
    batch = ROOT / state["batch"]
    require(
        not batch.is_symlink() and batch.resolve().parent == ROOT.resolve(),
        "Unexpected source directory.",
    )
    require(checksum(batch / "manifest.json") == state["manifest_sha256"], "Batch changed.")
    manifest = check_batch(batch)
    require(
        manifest["counts"] == state["source_tables"]
        and manifest["release"] == state["lookup_release"] == release_id(read_release(LOOKUPS)),
        "Source input mismatch.",
    )
    if live:
        require(state["commit"] == revision(clean=True), "Re-run locally on the current commit.")
        expected = load(SOURCE / "dashboard" / "sample.json")["counts"]["bronze"]
        require(
            {**state["source_tables"], **state["lookup_rows"]} == expected,
            "Wrong dataset size for this fixture.",
        )
        path = ROOT / "runs" / batch.name
        require(load(path / "source-checks.json") == state, "Local validation record changed.")
        for name in ("bronze-replay", "local-warehouse", "local-spark-parity"):
            proof = load(path / f"{name}.json")
            require(
                proof["manifest_sha256"] == state["manifest_sha256"], "Incomplete local validation."
            )
    return state, batch, "retail_lab_" + batch.name[-10:]
