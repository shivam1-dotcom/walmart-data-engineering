"""Execute one dbt project against Unity Catalog or a local copy of the Delta tables."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

from dotenv import dotenv_values

from databricks_notebooks.config.sources import LOOKUPS, SOURCES, identifier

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
        log = DeltaTable(str(lake / "_bronze_runs")).to_pyarrow_table(
            engine="datafusion", columns=["table_name", "mode"]
        )
        committed = {r["table_name"] for r in log.to_pylist() if r["mode"] != "backfill"}
        for spec in (*SOURCES, *LOOKUPS):
            name = identifier(spec.name)
            if name not in committed:
                raise ValueError(f"No successful initial load for {name}")
            table = DeltaTable(str(lake / name)).to_pyarrow_table(engine="datafusion")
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


def dbt_environment(target: str, database: Path = DATABASE) -> dict[str, str]:
    env = os.environ.copy()
    env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"
    env["DBT_USE_COLORS"] = "false"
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
        for name in ("DATABRICKS_TOKEN", "DBT_ENV_SECRET_DATABRICKS_TOKEN"):
            env.pop(name, None)
    elif target == "databricks":
        config = Path(env.get("WALMART_RUNTIME_FILE") or ROOT / ".env")
        for key, value in dotenv_values(config, interpolate=False).items():
            if value and key.startswith(("DATABRICKS_", "DBT_")):
                env.setdefault(key, value)
        for key in ("DATABRICKS_HOST", "DATABRICKS_HTTP_PATH", "DATABRICKS_CATALOG"):
            if not env.get(key):
                raise ValueError(f"Set {key} to use the Databricks target")
        identifier(env["DATABRICKS_CATALOG"])
        identifier(env.get("DBT_SCHEMA", "walmart_dev"))
        if env.get("WALMART_RUNTIME_FILE") and not env.get("DATABRICKS_TOKEN"):
            raise ValueError("Unattended dbt needs a Databricks token in the Airflow secret file")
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
) -> None:
    if step not in (*STEPS, "debug", "docs", "compile"):
        raise ValueError("Unknown dbt command")
    if target == "check" and step != "compile":
        raise ValueError("The offline check only supports compilation")
    dbt = Path(sys.executable).with_name("dbt.exe" if os.name == "nt" else "dbt")
    output = (artifacts or PROJECT / "target" / target).resolve()
    env = dbt_environment(target, database)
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
            str(profile_dir()),
            "--project-dir",
            str(PROJECT),
            "--target-path",
            str(output),
            "--target",
            "databricks" if target == "check" else target,
        ]
    )
    # Invalidate the previous outcome before invoking dbt so a failed rerun
    # cannot leave a report pointing at an earlier successful quality gate.
    if step in STEPS:
        invalidate(output, step)
    subprocess.run(cli, cwd=PROJECT, env=env, check=True)  # noqa: S603 - fixed dbt executable
    result = output / "run_results.json"
    if result.is_file() and step in STEPS:
        shutil.copyfile(result, output / f"results-{step}.json")
        print(
            f"{step}: {len(json.loads(result.read_text('utf-8'))['results'])} succeeded", flush=True
        )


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
