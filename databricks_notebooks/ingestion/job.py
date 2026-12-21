"""Validate job inputs before touching a Unity Catalog target."""

from pathlib import Path

from databricks_notebooks.config.runtime import DEFAULT_BRONZE, overlap, validate_input
from databricks_notebooks.config.sources import SOURCES, identifier, sources_for
from databricks_notebooks.ingestion.pipeline import ingest
from databricks_notebooks.shared.target import Target
from databricks_notebooks.shared.windows import Window, parse_utc


def run_job(spark, params: dict[str, str]) -> list[dict]:
    catalog = identifier(params["catalog"])
    schema = identifier(params.get("schema", DEFAULT_BRONZE))
    location = params.get("batch_path", "").strip()
    connection = params.get("jdbc_connection", "").strip()
    lookups = params.get("lookup_path", "").strip().rstrip("/")
    start, end = params.get("backfill_start"), params.get("backfill_end")
    minutes = overlap(params.get("overlap_minutes", "5"))
    tables = tuple(x.strip() for x in params.get("backfill_tables", "").split(",") if x.strip())
    validate_input(location, connection, lookups, backfill=bool(start))
    if bool(start) != bool(end) or (tables and not start):
        raise ValueError("Backfill requires two bounds")
    if set(tables) - {s.name for s in SOURCES}:
        raise ValueError("Unknown table")
    source_schema = params.get("source_schema", "retail")
    sources_for(source_schema)
    bounds = Window(parse_utc(start), parse_utc(end), "backfill") if start else None
    return ingest(
        Target(spark, catalog=catalog, schema=schema),
        batch=Path(location) if location else None,
        jdbc={"databricks.connection": connection} if connection else None,
        lookup_root=lookups or None,
        backfill=bounds,
        tables=tables,
        overlap_minutes=minutes,
        source_schema=source_schema,
    )
