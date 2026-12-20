"""Run the local Windows portfolio without routing writes to an existing remote source."""

import argparse
import os
import subprocess
import sys
from pathlib import Path

from databricks_notebooks.shared.events import event
from scripts import local_postgres as postgres

ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-spark-sql", action="store_true")
    args = parser.parse_args()
    if sys.platform != "win32":
        parser.error("The bundled PostgreSQL runtime requires Windows x64.")
    postgres.start()
    password = (postgres.RUNTIME / "app.pass").read_text(encoding="ascii").strip()
    env = {
        **os.environ,
        "DATABASE_URL": (
            f"postgresql://{postgres.APP}:{password}@{postgres.HOST}:"
            f"{postgres.PORT}/{postgres.DATABASE}"
        ),
        "DBT_PROFILES_DIR": str(ROOT / "dbt_walmart"),
        "PYTHONUTF8": "1",
        "RETAIL_SOURCE_SCHEMA": "retail",
        "RETAIL_OVERLAP_MINUTES": "5",
    }
    steps = [
        ("sql_source", "init"),
        ("sql_source", "seed"),
        ("sql_source", "validate"),
        ("databricks_notebooks", "local"),
        ("databricks_notebooks", "verify"),
        ("scripts.warehouse", "local", "--quiet"),
    ]
    if args.check_spark_sql:
        steps.append(("scripts.check_spark_sql",))
    steps.append(("scripts.report",))
    for step in steps:
        event("demo", step=step[0], status="started")
        subprocess.run(  # noqa: S603 - fixed modules and arguments
            [sys.executable, "-m", *step], check=True, cwd=ROOT, env=env
        )


if __name__ == "__main__":
    main()
