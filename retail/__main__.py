"""Run a local retail example, validate CSVs or stage a batch for Spark."""

import argparse
import json
import re
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from databricks_notebooks.shared.windows import parse_utc
from retail.config import EXAMPLE, ROOT, ContractError, load


def arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m retail", description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("doctor", help="Check Python and local dependencies without network access")
    actions.add_parser("sample", help="Openable Walmart sample HTML, no dependencies")
    actions.add_parser("demo", help="Build and test the synthetic Corner Market example locally")
    for command, help_text in (
        ("validate", "Check all seven CSV contracts and references without writing"),
        ("run", "Merge, snapshot, transform, test and publish an offline report"),
        ("stage", "Create a new complete Parquet batch for Spark or a Unity Catalog volume"),
    ):
        action = actions.add_parser(command, help=help_text)
        action.add_argument("--config", type=Path, required=True, help="Retailer TOML profile")
        if command == "stage":
            action.add_argument("--batch", required=True, help="New ID under data/landing")
            action.add_argument(
                "--end", type=parse_utc, required=True, help="Exclusive source cutoff with offset"
            )
    return parser.parse_args(argv)


def doctor() -> dict:
    packages = {}
    for name in [
        "dbt-core",
        "dbt-duckdb",
        "duckdb",
        "pyarrow",
        "dbt-databricks",
        "pyspark",
        "delta-spark",
    ]:
        try:
            packages[name] = version(name)
        except PackageNotFoundError:
            packages[name] = None
    return {
        "python": sys.version.split()[0],
        "packages": packages,
        "example_dependencies": all(
            packages[k] for k in ("dbt-core", "dbt-duckdb", "duckdb", "pyarrow")
        ),
    }


def execute(args: argparse.Namespace) -> dict:
    if args.action == "doctor":
        return doctor()
    if args.action == "sample":
        from scripts.report import sample

        return {"report": str(sample())}
    from retail.inputs import read, stage_csv
    from retail.runner import run

    cfg = load(EXAMPLE if args.action == "demo" else args.config)
    if args.action in ("demo", "run"):
        return run(cfg, example=args.action == "demo")
    data = read(cfg)
    if args.action == "stage":
        if not re.fullmatch("[A-Za-z0-9_-]{1,80}", args.batch):
            raise ContractError("Use a simple batch id")
        return stage_csv(data, ROOT / "data" / "landing" / args.batch, args.end)
    return {"rows": {table: len(values) for table, values in data.items()}}


def main(argv: list[str] | None = None) -> None:
    args = arguments(argv)
    try:
        result = execute(args)
    except ContractError as exc:
        raise SystemExit(str(exc)) from None
    except ModuleNotFoundError:
        raise SystemExit(
            "Install the local dependencies with uv sync --locked --group warehouse"
        ) from None
    except Exception as exc:
        raise SystemExit(
            f"Retail {args.action} failed ({type(exc).__name__}). "
            "Review the failed step and the troubleshooting guide."
        ) from None
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
