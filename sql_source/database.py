"""Migrations and independent source checks. The caller owns the transaction."""

import hashlib
import os
from pathlib import Path

import psycopg
from dotenv import dotenv_values
from psycopg import sql
from psycopg.types.json import Jsonb

from databricks_notebooks.config.runtime import pg_connection

BASE = Path(__file__).resolve().parent
TABLES = ("stores", "customers", "products", "orders", "order_items")


class SourceError(Exception):
    """A failed precondition or data quality check."""


def connect() -> psycopg.Connection:
    config = dotenv_values(BASE.parent / ".env", interpolate=False)
    url = os.environ.get("DATABASE_URL") or config.get("DATABASE_URL")
    if not url:
        raise SourceError("Set DATABASE_URL in .env or start the local PostgreSQL helper.")
    return psycopg.connect(
        pg_connection(url), connect_timeout=10, application_name="walmart_source"
    )


def lock_setup(conn: psycopg.Connection) -> None:
    """Serialize migrations, initial loads and demo changes until commit or rollback."""
    conn.execute("SELECT pg_advisory_xact_lock(hashtext('walmart_retail_source'))")


def recorded(conn: psycopg.Connection, key: str) -> dict | None:
    row = conn.execute(
        "SELECT details FROM walmart_setup.history WHERE name = %s", (key,)
    ).fetchone()
    return row[0] if row else None


def record(conn: psycopg.Connection, key: str, details: dict) -> None:
    conn.execute(
        "INSERT INTO walmart_setup.history (name, details) VALUES (%s, %s)",
        (key, Jsonb(details)),
    )


def migrate(conn: psycopg.Connection) -> list[str]:
    """Apply each version exactly once and detect edits to previously applied SQL."""
    lock_setup(conn)
    conn.execute("CREATE SCHEMA IF NOT EXISTS walmart_setup")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS walmart_setup.history (
            name text PRIMARY KEY,
            details jsonb NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )
        """
    )
    applied = []
    for path in sorted((BASE / "ddl").glob("[0-9]*.sql")):
        script = path.read_text(encoding="utf-8")
        checksum = hashlib.sha256(script.encode()).hexdigest()
        previous = recorded(conn, path.name)
        if previous:
            if previous["sha256"] != checksum:
                raise SourceError(f"{path.name} changed after deployment. Add a new migration.")
            continue
        conn.execute(script)
        record(conn, path.name, {"sha256": checksum})
        applied.append(path.name)
    return applied


def counts(conn: psycopg.Connection) -> dict[str, int]:
    return {
        table: conn.execute(
            sql.SQL("SELECT count(*) FROM retail.{}").format(sql.Identifier(table))
        ).fetchone()[0]
        for table in TABLES
    }


def validate(conn: psycopg.Connection) -> dict[str, int]:
    checks = (BASE / "validation" / "checks.sql").read_text(encoding="utf-8")
    results = dict(conn.execute(checks).fetchall())
    failures = [f"{name}={value}" for name, value in results.items() if value]
    if failures:
        raise SourceError("Source checks failed: " + ", ".join(failures))
    return results


def sales_summary(conn: psycopg.Connection) -> list[dict]:
    statement = (BASE / "validation" / "sales_summary.sql").read_text(encoding="utf-8")
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(statement).fetchall()
