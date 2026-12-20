"""Run one serialized Bronze batch. Only complete batches can advance a cursor."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from time import perf_counter
from typing import TYPE_CHECKING
from uuid import uuid4

from databricks_notebooks.config.sources import LOOKUPS, SOURCES, Source, sources_for
from databricks_notebooks.ingestion.lookups import read_lookup, replace_lookup
from databricks_notebooks.ingestion.postgres import read_source
from databricks_notebooks.shared.events import event, operation
from databricks_notebooks.shared.staging import check_batch
from databricks_notebooks.shared.target import Target
from databricks_notebooks.shared.windows import FLOOR, UTC, Window, parse_utc, plan_window

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

LOG = "_bronze_runs"


def inspect_rows(frame: DataFrame, spec: Source) -> int:
    """One distributed aggregate for required values, key uniqueness and row counts."""
    from pyspark.sql import functions as F

    invalid = (F.col(spec.key) <= 0) | (F.col("updated_at") < F.col("created_at"))
    for column, dtype in spec.columns.items():
        field = F.col(column)
        invalid = invalid | field.isNull()
        if dtype == "STRING":
            invalid = invalid | (F.trim(field) == "")
    if spec.name == "order_items":
        gross = F.col("quantity") * F.col("unit_price")
        invalid = (
            invalid
            | (~F.col("quantity").between(1, 999))
            | (~F.col("line_number").between(1, 32767))
            | (F.col("unit_cost") < 0)
            | (F.col("unit_price") <= 0)
            | (F.col("discount_amount") < 0)
            | (F.col("discount_amount") > gross)
            | (F.col("line_total") != gross - F.col("discount_amount"))
        )
    counters = frame.agg(
        F.count("*").alias("rows"),
        F.countDistinct(spec.key).alias("distinct_keys"),
        F.max(F.when(invalid, 1).otherwise(0)).alias("bad"),
    ).first()
    if counters.rows != counters.distinct_keys:
        raise ValueError(f"Null or duplicate keys for {spec.name}")
    if counters.bad:
        raise ValueError(f"Missing or invalid value for {spec.name}")
    return counters.rows


def watermarks(target: Target) -> dict[str, datetime]:
    if not target.exists(LOG):
        return {}
    # Use epoch microseconds to avoid converting collected timestamps in a local PC time zone.
    rows = target.spark.sql(
        f"SELECT table_name, unix_micros(max(upper_bound)) AS micros FROM {target.name(LOG)} "  # noqa: S608
        "WHERE mode = 'incremental' GROUP BY table_name"
    ).collect()
    return {row.table_name: FLOOR + timedelta(microseconds=row.micros) for row in rows}


def commit(target: Target, records: list[dict]) -> None:
    """Commit all successful source boundaries in one append-only Delta transaction."""
    if not records:
        return
    schema = (
        "run_id STRING, table_name STRING, mode STRING, lower_bound TIMESTAMP, "
        "upper_bound TIMESTAMP, rows_written BIGINT, source_kind STRING, completed_at TIMESTAMP, "
        "rows_read BIGINT, duration_ms BIGINT, delta_version BIGINT"
    )
    finished = datetime.now(UTC)
    events = [dict(row, completed_at=finished) for row in records]
    target.write(LOG, target.spark.createDataFrame(events, schema), "append", evolve=True)


def ingest(
    target: Target,
    *,
    batch: Path | None = None,
    jdbc: dict[str, str] | None = None,
    lookup_root: str | None = None,
    backfill: Window | None = None,
    tables: tuple[str, ...] = (),
    overlap_minutes: int = 5,
    until: datetime | None = None,
    source_schema: str = "retail",
) -> list[dict]:
    from pyspark.sql import functions as F

    if (batch is None) == (jdbc is None):
        raise ValueError("Set exactly one of batch or jdbc")
    if set(tables) - {s.name for s in SOURCES}:
        raise ValueError("Unknown PostgreSQL source")
    if tables and not backfill:
        raise ValueError("Table selection applies only to backfills")
    if overlap_minutes < 0:
        raise ValueError("Overlap must be nonnegative")
    run = uuid4().hex
    start = FLOOR
    high = datetime.now(UTC) if until is None else until
    kind = "jdbc"
    if batch is not None:
        manifest = check_batch(batch)
        source_schema = manifest.get("source_schema", "retail")
        high = parse_utc(manifest["end"])
        start = parse_utc(manifest["start"])
        lookup_root = batch.as_posix() if lookup_root is None else lookup_root
        kind = "parquet"
    if not backfill and not lookup_root:
        raise ValueError("An S3 prefix or staged lookup directory is required")

    sources = sources_for(source_schema)
    previous = watermarks(target)
    windows = {}
    for spec in sources:
        if tables and spec.name not in tables:
            continue
        prior = previous.get(spec.name) if target.exists(spec.name) else None
        windows[spec.name] = plan_window(prior, high, backfill, overlap_minutes, start)

    if not any(windows.values()):
        event("bronze", run_id=run, status="already_processed", rows_written=0)
        return []
    references = (
        [] if backfill else [(item, *read_lookup(target, item, lookup_root)) for item in LOOKUPS]
    )

    records = []
    for source in sources:
        bounds = windows.get(source.name)
        if bounds is None:
            continue
        started = perf_counter()
        with operation("bronze_table", run_id=run, table=source.name, mode=bounds.mode) as metrics:
            frame = read_source(target.spark, source, bounds, jdbc=jdbc, batch=batch)
            # Local JDBC is lazy. Materialize the checked rows exactly once for reuse by MERGE.
            # Serverless Spark cannot cache, so prefer immutable staged inputs there.
            cached = target.root is not None and jdbc is not None
            if cached:
                frame = frame.persist()
            try:
                n = inspect_rows(frame, source)
                existing = target.exists(source.name)
                if n == 0 and not existing and not backfill:
                    raise ValueError(f"Empty initial source: {source.name}")
                if not n and existing:
                    written = 0
                else:
                    enriched = (
                        frame.withColumn("_run_id", F.lit(run))
                        .withColumn("_source", F.lit(source.relation))
                        .withColumn("_ingested_at", F.current_timestamp())
                    )
                    changed = target.merge(source, enriched)
                    if not existing:
                        written = n
                    elif changed is not None:
                        written = changed
                    else:
                        written = target.read(source.name).where(F.col("_run_id") == run).count()
            finally:
                if cached:
                    frame.unpersist()
            version = target.version(source.name)
            metrics.update(rows_read=n, rows_written=written, version=version)
            records.append(
                {
                    "run_id": run,
                    "table_name": source.name,
                    "mode": bounds.mode,
                    "lower_bound": bounds.start,
                    "upper_bound": bounds.end,
                    "rows_written": written,
                    "source_kind": kind,
                    "rows_read": n,
                    "duration_ms": round((perf_counter() - started) * 1000),
                    "delta_version": version,
                }
            )

    for ref, data, n in references:
        started = perf_counter()
        written = replace_lookup(target, ref, data, run, n)
        version = target.version(ref.name)
        event(
            "bronze_lookup",
            table=ref.name,
            run_id=run,
            rows_read=n,
            rows_written=written,
            version=version,
        )
        records.append(
            {
                "run_id": run,
                "table_name": ref.name,
                "mode": "snapshot",
                "lower_bound": None,
                "upper_bound": high,
                "rows_written": written,
                "rows_read": n,
                "source_kind": "s3" if lookup_root.startswith("s3://") else "csv",
                "duration_ms": round((perf_counter() - started) * 1000),
                "delta_version": version,
            }
        )
    commit(target, records)
    event(
        "bronze_commit",
        run_id=run,
        count=len(records),
        rows_written=sum(row["rows_written"] for row in records),
    )
    return records
