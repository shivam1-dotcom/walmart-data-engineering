"""Run one serialized Bronze batch. Only complete batches can advance a cursor."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

from databricks_notebooks.config.sources import LOOKUPS, SOURCES
from databricks_notebooks.ingestion.lookups import read_lookup, replace_lookup
from databricks_notebooks.ingestion.postgres import read_source
from databricks_notebooks.shared.staging import check_batch
from databricks_notebooks.shared.target import Target
from databricks_notebooks.shared.windows import FLOOR, UTC, Window, parse_utc, plan_window

LOG = "_bronze_runs"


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
        "upper_bound TIMESTAMP, rows_written BIGINT, source_kind STRING, completed_at TIMESTAMP"
    )
    finished = datetime.now(UTC)
    events = [dict(row, completed_at=finished) for row in records]
    target.write(LOG, target.spark.createDataFrame(events, schema), "append")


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
) -> list[dict]:
    from pyspark.sql import functions as F

    if (batch is None) == (jdbc is None):
        raise ValueError("Set exactly one of batch or jdbc")
    if set(tables) - {s.name for s in SOURCES}:
        raise ValueError("Unknown PostgreSQL source")
    if tables and not backfill:
        raise ValueError("Table selection applies only to backfills")
    run = uuid4().hex
    start = FLOOR
    high = datetime.now(UTC) if until is None else until
    kind = "jdbc"
    if batch is not None:
        manifest = check_batch(batch)
        high = parse_utc(manifest["end"])
        start = parse_utc(manifest["start"])
        lookup_root = batch.as_posix() if lookup_root is None else lookup_root
        kind = "parquet"
    if not backfill and not lookup_root:
        raise ValueError("An S3 prefix or staged lookup directory is required")

    previous = watermarks(target)
    windows = {}
    for spec in SOURCES:
        if tables and spec.name not in tables:
            continue
        prior = previous.get(spec.name) if target.exists(spec.name) else None
        windows[spec.name] = plan_window(prior, high, backfill, overlap_minutes, start)

    if not any(windows.values()):
        return []  # Already processed or stale immutable batch, including its lookup release.
    references = (
        [] if backfill else [(item, read_lookup(target, item, lookup_root)) for item in LOOKUPS]
    )

    records = []
    for source in SOURCES:
        bounds = windows.get(source.name)
        if bounds is None:
            continue
        frame = read_source(target.spark, source, bounds, jdbc=jdbc, batch=batch)
        if batch is not None:
            # A malformed staged file must not introduce duplicate keys into MERGE.
            metrics = frame.agg(
                F.count("*").alias("n"), F.countDistinct(source.key).alias("keys")
            ).first()
            if metrics.n != metrics.keys:
                raise ValueError(f"Null or duplicate keys for {source.name}")
            if bounds.start == start and bounds.end == high:
                if metrics.n != manifest["counts"][source.name]:
                    raise ValueError(f"Unexpected staged row count for {source.name}")
        enriched = (
            frame.withColumn("_run_id", F.lit(run))
            .withColumn("_source", F.lit(source.relation))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        target.merge(source, enriched)
        written = target.read(source.name).where(F.col("_run_id") == run).count()
        print(f"Bronze {source.name}: {written} inserted or updated", flush=True)
        records.append(
            {
                "run_id": run,
                "table_name": source.name,
                "mode": bounds.mode,
                "lower_bound": bounds.start,
                "upper_bound": bounds.end,
                "rows_written": written,
                "source_kind": kind,
            }
        )

    for ref, data in references:
        written = replace_lookup(target, ref, data, run)
        print(f"Bronze {ref.name}: {written} rows replaced", flush=True)
        records.append(
            {
                "run_id": run,
                "table_name": ref.name,
                "mode": "snapshot",
                "lower_bound": None,
                "upper_bound": high,
                "rows_written": written,
                "source_kind": "s3" if lookup_root.startswith("s3://") else "csv",
            }
        )
    commit(target, records)
    return records
