"""Execute one dbt project against Unity Catalog or a local copy of the Delta tables."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

from dotenv import dotenv_values

from databricks_notebooks.config.runtime import DEFAULT_BRONZE, DEFAULT_SCHEMA, workspace
from databricks_notebooks.config.sources import LOOKUPS, SOURCES, identifier
from databricks_notebooks.shared.events import operation

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "dbt_walmart"
LOCAL = ROOT / ".local"
DATABASE = LOCAL / "walmart.duckdb"
STEPS = ("snapshot", "run", "test")


def copy_bronze(lake: Path, database: Path) -> dict[str, int]:
    """Import real Delta snapshots via Arrow. Publish all seven copies in one transaction."""
    import duckdb
    from deltalake import DeltaTable

    if not (lake / "_bronze_runs" / "_delta_log").exists():
        raise ValueError("Run the Bronze job successfully before loading Silver.")
    database.parent.mkdir(parents=True, exist_ok=True)
    counts = {}
    with duckdb.connect(str(database)) as conn:
        conn.execute("set timezone='UTC'")
        conn.execute("begin transaction")
        conn.execute("create schema if not exists walmart_bronze")
        log = DeltaTable(str(lake / "_bronze_runs")).to_pyarrow_table(engine="datafusion")
        if "delta_version" not in log.column_names:
            raise ValueError("Legacy Bronze log. Complete one incremental refresh before loading.")
        conn.register("run_log", log)
        conn.execute("create or replace table walmart_bronze._bronze_runs as select * from run_log")
        rows = conn.execute("""
            select table_name, max(delta_version)
            from walmart_bronze._bronze_runs
            group by table_name
            having count(*) filter (where mode in ('incremental','snapshot')
                                     and delta_version is not null) > 0
        """).fetchall()
        committed = dict(rows)
        for spec in (*SOURCES, *LOOKUPS):
            name = identifier(spec.name)
            if name not in committed:
                raise ValueError(f"No successful initial load for {name}")
            snapshot = DeltaTable(str(lake / name))
            if snapshot.version() != committed[name]:
                raise ValueError(f"Uncommitted changes in {name}. Retry Bronze before loading.")
            # DeltaTable is pinned to the inspected version even if another writer advances.
            table = snapshot.to_pyarrow_table(engine="datafusion")
            conn.register("delta_rows", table)
            conn.execute(
                f"create or replace table walmart_bronze.{name} as select * from delta_rows"  # noqa: S608
            )
            conn.unregister("delta_rows")
            counts[name] = len(table)
        conn.execute("commit")
    return counts


def profile_dir() -> Path:
    directory = Path(os.getenv("DBT_PROFILES_DIR") or PROJECT).resolve()
    if directory == PROJECT and not (directory / "profiles.yml").exists():
        shutil.copyfile(directory / "profiles.yml.example", directory / "profiles.yml")
    if not (directory / "profiles.yml").is_file():
        raise ValueError("DBT_PROFILES_DIR must point to a directory containing profiles.yml")
    return directory


def dbt_environment(
    target: str,
    database: Path = DATABASE,
    *,
    bronze_schema: str = DEFAULT_BRONZE,
    local_schema: str = DEFAULT_SCHEMA,
    connection: Mapping[str, str] | None = None,
) -> dict[str, str]:
    env = os.environ.copy()
    if connection is not None:
        if target != "databricks":
            raise ValueError("Explicit cloud configuration requires the Databricks target")
        allowed = {
            "DATABRICKS_HOST",
            "DATABRICKS_HTTP_PATH",
            "DATABRICKS_CATALOG",
            "DBT_SCHEMA",
            "RETAIL_BRONZE_SCHEMA",
            "DATABRICKS_TOKEN",
        }
        if set(connection) != allowed:
            raise ValueError("Unexpected or incomplete explicit dbt connection")
        for key in list(env):
            if key.startswith(("DATABRICKS_", "DBT_", "AWS_", "WALMART_", "RETAIL_")) or (
                key == "DATABASE_URL"
            ):
                env.pop(key)
        env.update(connection)
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    env["DBT_USE_COLORS"] = "false"
    if target in {"check", "local"}:
        for key in list(env):
            if key.startswith(("DATABRICKS_", "DBT_ENV_SECRET_", "AWS_")) or key in {
                "DATABASE_URL",
                "WALMART_STAGE_URL",
                "WALMART_RUNTIME_FILE",
            }:
                env.pop(key)
        env["RETAIL_BRONZE_SCHEMA"] = identifier(bronze_schema)
        env["RETAIL_LOCAL_SCHEMA"] = identifier(local_schema)
    if target == "local":
        env["WALMART_DUCKDB_PATH"] = str(database.resolve())
    elif target == "check":
        # A reserved non-routable name. Compile never introspects the warehouse.
        env.update(
            DATABRICKS_HOST="https://offline.invalid",
            DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/0000000000000000",
            DATABRICKS_CATALOG="offline",
            DBT_SCHEMA="walmart_dev",
        )
    elif target == "databricks":
        config = Path(env.get("WALMART_RUNTIME_FILE") or ROOT / ".env")
        values = {} if connection is not None else dotenv_values(config, interpolate=False)
        for key in (
            "DATABRICKS_HOST",
            "DATABRICKS_HTTP_PATH",
            "DATABRICKS_CATALOG",
            "DATABRICKS_TOKEN",
            "DBT_SCHEMA",
            "RETAIL_BRONZE_SCHEMA",
        ):
            if not env.get(key) and values.get(key):
                env[key] = values[key]
        workspace(env, unattended=connection is not None or bool(env.get("WALMART_RUNTIME_FILE")))
        if env.get("DATABRICKS_TOKEN"):
            env["DBT_ENV_SECRET_DATABRICKS_TOKEN"] = env.pop("DATABRICKS_TOKEN")
    else:
        raise ValueError("Unknown warehouse target")
    return env


def invalidate(output: Path, step: str) -> None:
    output.mkdir(exist_ok=True, parents=True)
    (output / f"results-{step}.json").write_text(
        json.dumps({"results": [], "metadata": {"generated_at": ""}}),
        encoding="utf-8",
    )


def run_dbt(
    target: str,
    step: str,
    *,
    database: Path = DATABASE,
    artifacts: Path | None = None,
    quiet: bool = False,
    bronze_schema: str = DEFAULT_BRONZE,
    local_schema: str = DEFAULT_SCHEMA,
    profiles: Path | None = None,
    connection: Mapping[str, str] | None = None,
) -> None:
    if step not in (*STEPS, "debug", "docs", "compile"):
        raise ValueError("Unknown dbt command")
    if target == "check" and step != "compile":
        raise ValueError("The offline check only supports compilation")
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    output = (artifacts or PROJECT / "target" / target).resolve()
    if step in STEPS:
        for pending in STEPS[STEPS.index(step) :]:
            invalidate(output, pending)
    env = dbt_environment(
        target,
        database,
        bronze_schema=bronze_schema,
        local_schema=local_schema,
        connection=connection,
    )
    env["DBT_LOG_PATH"] = str(output / "logs")
    cli = [str(dbt), step]
    if step == "docs":
        cli.append("generate")
    if step == "compile":
        cli += ["--full-refresh", "--no-introspect", "--no-populate-cache", "--no-partial-parse"]
    if quiet:
        cli.append("--quiet")
    cli.extend(
        [
            "--profiles-dir",
            str(profiles or profile_dir()),
            "--project-dir",
            str(PROJECT),
            "--target-path",
            str(output),
            "--target",
            "databricks" if target == "check" else target,
        ]
    )
    with operation("dbt", step=step, mode=target) as metrics:
        result = output / "run_results.json"
        if step in STEPS:
            # A zero exit without fresh artifacts cannot certify an earlier result.
            result.unlink(missing_ok=True)
        subprocess.run(cli, cwd=PROJECT, env=env, check=True)  # noqa: S603 - fixed executable
        if step in STEPS:
            if not result.is_file():
                raise ValueError(f"Missing dbt result for {step}")
            payload = json.loads(result.read_text("utf-8"))
            rows = payload.get("results", [])
            if (
                not payload.get("metadata", {}).get("generated_at")
                or not rows
                or any(row["status"] not in {"success", "pass"} for row in rows)
            ):
                raise ValueError(f"Missing or failed dbt {step} results")
            pending = output / f"results-{step}.tmp"
            shutil.copyfile(result, pending)
            pending.replace(output / f"results-{step}.json")
            metrics["count"] = len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=["local", "databricks", "check"])
    parser.add_argument("--step", choices=["load", *STEPS, "debug", "docs"])
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()
    if args.target == "check":
        if args.step:
            parser.error("check performs a full offline compile and accepts no --step")
        run_dbt("check", "compile", quiet=args.quiet)
        return
    if args.target == "local" and args.step in (None, "load"):
        invalidate(PROJECT / "target" / "local", "snapshot")
        print(json.dumps(copy_bronze(LOCAL / "bronze", DATABASE)), flush=True)
    if args.step == "load":
        if args.target != "local":
            parser.error("load is only needed for the local target")
        return
    for step in [args.step] if args.step else STEPS:
        run_dbt(args.target, step, quiet=args.quiet)


if __name__ == "__main__":
    main()
