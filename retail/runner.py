"""Publish small CSV datasets only after local dbt and report checks succeed."""

from __future__ import annotations

import json
import re
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import TYPE_CHECKING
from uuid import uuid4

from databricks_notebooks.config.sources import LOOKUPS, SOURCES, identifier
from databricks_notebooks.shared.events import operation
from retail.config import ROOT, ContractError, Dataset
from retail.inputs import read

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection
    from pyarrow import Table

OUTPUT = ROOT / ".local" / "retail"


@contextmanager
def exclusive(root: Path) -> Iterator[None]:
    """A single publisher per dataset. Keep the old pointer intact across any failure."""
    root.mkdir(parents=True, exist_ok=True)
    lock = root / "writer.lock"
    try:
        file = lock.open("x", encoding="utf8")
    except FileExistsError:
        raise ContractError(
            "Dataset is locked. Check for an active writer before retrying."
        ) from None
    try:
        with file:
            file.write(datetime.now(UTC).isoformat())
        yield
    finally:
        lock.unlink(missing_ok=True)


def current(root: Path, config: Dataset) -> Path | None:
    marker = root / "current.json"
    if not marker.exists():
        return None
    record = json.loads(marker.read_text("utf8"))
    if (
        not isinstance(record, dict)
        or not re.fullmatch("[0-9a-f]{32}", str(record.get("release", "")))
        or record.get("bronze_schema") != config.bronze_schema
        or record.get("schema_prefix") != config.schema_prefix
    ):
        raise ContractError("Invalid release pointer or namespace change. Choose a new dataset id.")
    directory = root / record["release"]
    if directory.is_symlink() or not (directory / "retail.duckdb").is_file():
        raise ContractError("Current warehouse is missing")
    return directory


def merge_image(
    db: DuckDBPyConnection, cfg: Dataset, tables: dict[str, Table], run: str
) -> dict[str, int]:
    """Merge a complete image in one transaction. Missing keys are never implicit deletes."""
    bronze = identifier(cfg.bronze_schema)
    db.execute("set timezone='UTC'")
    db.execute("begin transaction")
    changed = {}
    try:
        db.execute(f'create schema if not exists "{bronze}"')
        db.execute(
            f'create table if not exists "{bronze}"._bronze_runs ('
            "run_id varchar, table_name varchar, rows_read bigint, rows_written bigint, "
            "duration_ms bigint, completed_at timestamptz)"
        )
        for spec in (*SOURCES, *LOOKUPS):
            start = perf_counter()
            name = identifier(spec.name)
            key = identifier(spec.key)
            relation = f'"{bronze}".{name}'
            data = tables[name]
            db.register("incoming", data)
            db.execute(
                """create or replace temp table image as
                       select *, ? as _run_id, ? as _source, now() as _ingested_at
                       from incoming""",
                [run, name + ".csv"],
            )
            db.unregister("incoming")
            db.execute(f"create table if not exists {relation} as from image limit 0")
            if spec in SOURCES:
                # Interpolated identifiers come only from the reviewed registry and checked schema.
                compare = " or ".join(f"o.{c} is distinct from n.{c}" for c in spec.columns)
                conflict = db.execute(f"""
                    select 1 from {relation} o left join image n using ({key})
                    where n.{key} is null or n.updated_at < o.updated_at
                       or n.created_at <> o.created_at
                       or (n.updated_at = o.updated_at and ({compare})) limit 1
                    """).fetchone()  # noqa: S608
                if conflict:
                    raise ContractError(f"Missing, stale or conflicting source version in {name}")
                updates = ", ".join(
                    f"{c} = new.{c}"
                    for c in (*spec.columns, "_run_id", "_source", "_ingested_at")
                    if c != key
                )
                result = db.execute(f"""
                    merge into {relation} as old using image as new on old.{key}=new.{key}
                    when matched and new.updated_at>old.updated_at then update set {updates}
                    when not matched then insert by name
                """).fetchone()  # noqa: S608
                count = int(result[0])
            else:
                fields = ", ".join(spec.columns)
                different = db.execute(f"""
                    (select {fields} from image except all select {fields} from {relation})
                    union all
                    (select {fields} from {relation} except all select {fields} from image)
                    limit 1
                """).fetchone()  # noqa: S608
                count = len(data) if different else 0
                if count:
                    db.execute(f"create or replace table {relation} as from image")
            db.execute(
                f'insert into "{bronze}"._bronze_runs values (?,?,?,?,?,now())',  # noqa: S608
                [run, name, len(data), count, round((perf_counter() - start) * 1000)],
            )
            changed[name] = count
        db.execute("commit")
    except Exception:
        db.execute("rollback")
        raise
    return changed


def run(cfg: Dataset, *, example: bool = False) -> dict:
    """Publish one immutable local release. Reuse history only for the same namespace."""
    import duckdb

    from scripts.report import collect, render
    from scripts.warehouse import PROJECT, STEPS, run_dbt

    root = OUTPUT / cfg.id
    revision = uuid4().hex
    with exclusive(root), operation("publish", run_id=revision) as metrics:
        previous = current(root, cfg)
        with operation("validate", run_id=revision):
            tables = read(cfg)
        with TemporaryDirectory(dir=root, prefix="build-") as workspace:
            stage = Path(workspace)
            release = stage / "release"
            release.mkdir()
            dbfile = release / "retail.duckdb"
            if previous:
                shutil.copyfile(previous / dbfile.name, dbfile)
            with duckdb.connect(str(dbfile)) as db:
                changes = merge_image(db, cfg, tables, revision)
            artifacts = release / "dbt"
            shutil.copyfile(PROJECT / "profiles.yml.example", stage / "profiles.yml")
            for step in STEPS:
                run_dbt(
                    "local",
                    step,
                    database=dbfile,
                    artifacts=artifacts,
                    quiet=True,
                    profiles=stage,
                    bronze_schema=cfg.bronze_schema,
                    local_schema=cfg.schema_prefix,
                )
            with duckdb.connect(str(dbfile), read_only=True) as db:
                report = collect(
                    db,
                    artifacts,
                    bronze_schema=cfg.bronze_schema,
                    gold_schema=cfg.schema_prefix + "_gold",
                    title=cfg.title,
                    origin="example" if example else "csv",
                )
            (release / "retail-sales.html").write_text(render(report), encoding="utf8")
            record = {
                "release": revision,
                "bronze_schema": cfg.bronze_schema,
                "schema_prefix": cfg.schema_prefix,
                "rows_written": changes,
                "completed_orders": report["orders"]["completed"],
                "net_sales_cents": sum(r["sales"] for r in report["rows"]),
                "tests": report["counts"]["test"],
            }
            pending = stage / "current.json"
            pending.write_text(json.dumps(record, indent=2) + "\n", "utf8")
            release.rename(root / revision)
            pending.replace(root / "current.json")
            metrics["rows_written"] = sum(changes.values())
            return {**record, "report": str(root / revision / "retail-sales.html")}
