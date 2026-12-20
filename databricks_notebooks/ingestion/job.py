"""Validate job inputs before touching a Unity Catalog target."""

import re
from pathlib import Path

from databricks_notebooks.config.sources import SOURCES, identifier
from databricks_notebooks.ingestion.pipeline import ingest
from databricks_notebooks.shared.target import Target
from databricks_notebooks.shared.windows import Window, parse_utc


def run_job(spark, params: dict[str, str]) -> list[dict]:
    catalog = identifier(params["catalog"])
    schema = identifier(params.get("schema", "walmart_bronze"))
    location = params.get("batch_path", "").strip()
    connection = params.get("jdbc_connection", "").strip()
    lookups = params.get("lookup_path", "").strip().rstrip("/")
    start, end = params.get("backfill_start"), params.get("backfill_end")
    overlap = int(params.get("overlap_minutes", "5"))
    tables = tuple(x.strip() for x in params.get("backfill_tables", "").split(",") if x.strip())
    if bool(location) == bool(connection):
        raise ValueError("Use exactly one of batch_path or jdbc_connection")
    if location and not re.fullmatch(r"/Volumes/(?:[A-Za-z0-9_-]+/){3}[A-Za-z0-9_-]+", location):
        raise ValueError("Supply a batch under /Volumes/catalog/schema/volume")
    if connection and not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_-]*", connection):
        raise ValueError("Provide a Unity Catalog connection name, never a connection string")
    if lookups and not re.fullmatch(
        r"(?:s3://[a-z0-9][a-z0-9.-]+|/Volumes/[A-Za-z0-9_-]+)(?:/[a-zA-Z0-9_-]+)+", lookups
    ):
        raise ValueError("Use a governed S3 release prefix or a Unity Catalog volume directory")
    if bool(start) != bool(end) or (tables and not start):
        raise ValueError("Backfill requires two bounds")
    if set(tables) - {s.name for s in SOURCES} or overlap < 0:
        raise ValueError("Unknown table or negative overlap")
    if not location and not lookups and not start:
        raise ValueError("Supply a lookup_path with JDBC")
    bounds = Window(parse_utc(start), parse_utc(end), "backfill") if start else None
    return ingest(
        Target(spark, catalog=catalog, schema=schema),
        batch=Path(location) if location else None,
        jdbc={"databricks.connection": connection} if connection else None,
        lookup_root=lookups or None,
        backfill=bounds,
        tables=tables,
        overlap_minutes=overlap,
    )
