"""Validation shared by CLI clients and the notebook. Never echo raw configuration."""

import re
from collections.abc import Mapping

from databricks_notebooks.config.sources import identifier

DEFAULT_BRONZE = "walmart_bronze"
DEFAULT_SCHEMA = "walmart_dev"
VOLUME = r"/Volumes/(?:[A-Za-z0-9_-]+/){2}[A-Za-z0-9_-]+"
BATCH = VOLUME + r"/[A-Za-z0-9_-]+"
CONNECTION = r"[A-Za-z_][a-zA-Z0-9_-]*"


def validate_lookup(value: str) -> None:
    if value and not (
        re.fullmatch(VOLUME + r"(?:/[A-Za-z0-9_-]+)*", value)
        or re.fullmatch(r"s3://[a-z0-9][a-z0-9.-]+(?:/[a-zA-Z0-9_-]+)+", value)
    ):
        raise ValueError("Use a governed S3 prefix or Unity Catalog volume without credentials")


def validate_input(batch: str, jdbc: str, lookup: str, *, backfill: bool = False) -> None:
    """Validate the same mode and path combinations before submission and execution."""
    if bool(batch) == bool(jdbc):
        raise ValueError("Use exactly one of batch_path or jdbc_connection")
    if batch and not re.fullmatch(BATCH, batch):
        raise ValueError("Supply a batch under /Volumes/catalog/schema/volume")
    if jdbc and (not re.fullmatch(CONNECTION, jdbc) or (not lookup and not backfill)):
        raise ValueError("Use a managed JDBC connection name and a governed lookup path")
    validate_lookup(lookup)


def workspace(config: Mapping[str, str], *, unattended: bool = False) -> None:
    """Check origin, warehouse, namespace and optional unattended authentication."""
    required = ["DATABRICKS_HOST", "DATABRICKS_CATALOG", "DATABRICKS_HTTP_PATH"]
    if unattended:
        required.append("DATABRICKS_TOKEN")
    for key in required:
        if not config.get(key, "").strip():
            raise ValueError(f"Set {key} for this Databricks run")
    identifier(config["DATABRICKS_CATALOG"])
    identifier(config.get("DBT_SCHEMA", DEFAULT_SCHEMA))
    identifier(config.get("RETAIL_BRONZE_SCHEMA", DEFAULT_BRONZE))
    if not re.fullmatch(
        r"https://(?:[a-zA-Z0-9][a-zA-Z0-9-]*\.)+[a-zA-Z0-9-]+/?", config["DATABRICKS_HOST"]
    ):
        raise ValueError("Use the HTTPS workspace origin without a path")
    if not re.fullmatch(r"/sql/1\.0/warehouses/[a-zA-Z0-9_-]+", config["DATABRICKS_HTTP_PATH"]):
        raise ValueError("Expected /sql/1.0/warehouses/<id> for DATABRICKS_HTTP_PATH")


def overlap(value: str) -> int:
    if not re.fullmatch(r"\d{1,7}", value):
        raise ValueError("Use nonnegative whole minutes for overlap")
    return int(value)


def pg_connection(url: str) -> str:
    """Validate libpq options before sending credentials to a non-loopback database."""
    from psycopg import ProgrammingError
    from psycopg.conninfo import conninfo_to_dict

    try:
        config = conninfo_to_dict(url)
    except ProgrammingError:
        raise ValueError("Invalid PostgreSQL connection settings") from None
    host = config.get("host", "")
    if not host or not config.get("dbname") or "service" in config or "hostaddr" in config:
        raise ValueError("Specify a PostgreSQL host and database directly")
    if host not in {"127.0.0.1", "localhost", "::1"} and config.get("sslmode") not in {
        "require",
        "verify-ca",
        "verify-full",
    }:
        raise ValueError("Remote PostgreSQL requires TLS. Use sslmode=verify-full when possible.")
    return url
