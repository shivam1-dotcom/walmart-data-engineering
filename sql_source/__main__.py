"""Manage the synthetic PostgreSQL source with python -m sql_source."""

import argparse
import json

import psycopg

from databricks_notebooks.shared.events import operation

from .database import SourceError, connect, counts, migrate, sales_summary, validate
from .seed.generate import SeedConfig
from .seed.load import demo_change, seed


def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="command", required=True)
    actions.add_parser("init", help="Apply pending SQL migrations")
    load = actions.add_parser("seed", help="Populate an empty source or verify a retry")
    for field in ("customers", "orders", "year", "seed"):
        load.add_argument(f"--{field}", type=int, default=getattr(SeedConfig, field))
    actions.add_parser("validate", help="Check data quality and reconcile sales")
    change = actions.add_parser("demo-change", help="Apply one repeatable change batch")
    change.add_argument("--batch-id", required=True)
    return parser.parse_args()


def run(args: argparse.Namespace) -> dict:
    with connect() as conn:
        conn.execute("SET LOCAL TIME ZONE 'UTC'")
        conn.execute("SET LOCAL lock_timeout = '10s'")
        if args.command == "init":
            return {"applied": migrate(conn)}
        if args.command == "seed":
            config = SeedConfig(args.customers, args.orders, args.year, args.seed)
            inserted = seed(conn, config)
            return {"loaded": inserted, "counts": counts(conn)}
        if args.command == "demo-change":
            return demo_change(conn, args.batch_id)
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        return {"counts": counts(conn), "violations": validate(conn), "sales": sales_summary(conn)}


def main() -> None:
    args = arguments()
    try:
        with operation("postgres", step=args.command):
            result = run(args)
    except (SourceError, ValueError) as error:
        raise SystemExit(str(error)) from None
    except psycopg.Error as error:
        code = error.sqlstate or "unavailable"
        raise SystemExit(
            f"PostgreSQL operation failed (SQLSTATE {code}). Check the server."
        ) from None
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
