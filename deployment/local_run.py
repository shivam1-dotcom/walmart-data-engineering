"""Run a fresh synthetic source, Delta replay, dbt build and Spark SQL comparison."""

from __future__ import annotations

import argparse
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from databricks_notebooks.ingestion.pipeline import ingest
from databricks_notebooks.shared.local_spark import local_session
from databricks_notebooks.shared.target import Target
from scripts import check_spark_sql, report, warehouse

from .common import EXPECTED, ROOT, SOURCE, load, require, save
from .prepare_source import build


def bronze(target: Target, batch: Path, expected: dict[str, int]) -> dict:
    """Write once, then compare all Delta versions including the commit ledger."""
    first = ingest(target, batch=batch)
    require(
        {row["table_name"]: row["rows_written"] for row in first} == expected,
        "First load did not match source rows.",
    )
    versions = {name: target.version(name) for name in [*expected, "_bronze_runs"]}
    require(ingest(target, batch=batch) == [], "Duplicate replay wrote additional rows.")
    require(
        {name: target.version(name) for name in versions} == versions,
        "Duplicate replay changed Delta versions.",
    )
    return {
        "runtime": "local Spark and Delta",
        "first_load": expected,
        "replay_writes": 0,
        "delta_versions_unchanged": True,
        "versions": versions,
    }


def models(run: Path, state: dict, expected: dict[str, int]) -> dict:
    """Reconcile both Gold tables against PostgreSQL and the released aggregate fixture."""
    import duckdb

    lake, database = run / "delta", run / "local.duckdb"
    artifacts, profiles = run / "dbt-local", run / "profile"
    profiles.mkdir(exist_ok=True)
    shutil.copyfile(warehouse.PROJECT / "profiles.yml.example", profiles / "profiles.yml")
    require(warehouse.copy_bronze(lake, database) == expected, "Delta copy mismatch.")
    for step in warehouse.STEPS:
        warehouse.run_dbt(
            "local", step, database=database, artifacts=artifacts, profiles=profiles, quiet=True
        )
    require(report.dbt_counts(artifacts) == EXPECTED, "Unexpected build counts.")
    with duckdb.connect(str(database), read_only=True) as conn:
        conn.execute("set timezone='UTC'")
        data = report.collect(conn, artifacts, origin="sample")
        for table in ("fct_sales", "obt_sales"):
            metrics = conn.execute(f"""
                SELECT count(*), count(distinct order_item_id),
                       count(distinct case when is_completed then order_id end),
                       sum(units_sold), sum(net_sales), sum(gross_profit)
                FROM walmart_dev_gold.{table}
            """).fetchone()  # noqa: S608 - fixed two-table allowlist
            require(
                list(map(str, metrics))
                == [
                    str(expected["order_items"]),
                    str(expected["order_items"]),
                    str(state["orders_completed"]),
                    str(state["units"]),
                    state["sales_usd"],
                    state["profit_usd"],
                ],
                "Gold financial reconciliation failed.",
            )
    ref = load(SOURCE / "dashboard" / "sample.json")
    require(
        all(data[k] == ref[k] for k in ("rows", "stores", "orders", "counts")),
        "Dashboard differs from the released example.",
    )
    report.write_report(data, run / "fresh-local-report.html")
    return {
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "runtime": "Local Spark, Delta, dbt and DuckDB",
        "commit": state["commit"],
        "counts": data["counts"],
        "orders": data["orders"],
        "sales_usd": state["sales_usd"],
        "profit_usd": state["profit_usd"],
        "units": state["units"],
        "dashboard_groups_matched": len(data["rows"]),
        "first_load_rows": sum(expected.values()),
        "replay_writes": 0,
    }


def parity(run: Path) -> dict:
    """Use Databricks-compiled expressions against local Spark. No workspace is contacted."""
    import duckdb

    output = run / "compile"
    warehouse.run_dbt("check", "compile", artifacts=output, profiles=run / "profile", quiet=True)
    manifest = load(output / "manifest.json")
    with (
        TemporaryDirectory(dir=run) as scratch,
        duckdb.connect(str(run / "local.duckdb"), read_only=True) as conn,
    ):
        conn.execute("set timezone='UTC'")
        spark = local_session()
        try:
            results = check_spark_sql.verify(
                spark, conn, Path(scratch), manifest, bronze=run / "delta"
            )
        finally:
            spark.stop()
    gold = {
        n["name"]
        for n in manifest["nodes"].values()
        if n["resource_type"] == "model" and "gold" in n["tags"]
    }
    require(
        len(gold) == 6
        and gold.issubset(results["spark_rows"])
        and results["spark_tests"] == EXPECTED["test"],
        "Unexpected parity check count.",
    )
    return {
        "runtime": "Databricks SQL compiled offline and executed on local Spark",
        "matched_gold_tables": len(gold),
        **results,
    }


def verify() -> Path:
    state, batch = build()
    run = ROOT / "runs" / batch.name
    expected = {**state["source_tables"], **state["lookup_rows"]}
    spark = local_session()
    try:
        initial = bronze(Target(spark, root=run / "delta"), batch, expected)
    finally:
        spark.stop()
    proof = {"manifest_sha256": state["manifest_sha256"]}
    save(run / "bronze-replay.json", {**proof, **initial})
    result = models(run, state, expected)
    save(run / "local-warehouse.json", {**proof, **result})
    save(run / "local-spark-parity.json", {**proof, **parity(run)})
    # An interruption can never promote an unverified batch.
    save(ROOT / "verified.json", state)
    print(json.dumps({"step": "local_verification_passed", "run": str(run), **result}))
    return run


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    verify()
