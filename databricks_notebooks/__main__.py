"""Bronze command-line entry points. Run python -m databricks_notebooks --help."""

import argparse
import json
import os
import re
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from dotenv import dotenv_values

from databricks_notebooks.config.sources import SOURCES
from databricks_notebooks.shared.events import operation
from databricks_notebooks.shared.lookups import download, publish, read_release
from databricks_notebooks.shared.staging import stage, upload_volume
from databricks_notebooks.shared.windows import FLOOR, UTC, Window, parse_utc

ROOT = Path(__file__).resolve().parents[1]
LANDING = ROOT / "data" / "landing"
LOOKUP_ROOT = ROOT / "data" / "lookups"
LAKE = ROOT / ".local" / "bronze"


def arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("s3-publish", help="Publish immutable synthetic lookup CSVs only")
    transfer = actions.add_parser("stage", help="Write Parquet and CSVs to a new local batch")
    transfer.add_argument("--since", type=parse_utc, default=FLOOR)
    transfer.add_argument("--s3-release", help="Fetch the two CSVs from the configured S3 release")
    upload = actions.add_parser("upload", help="Upload a complete batch to an existing UC volume")
    upload.add_argument("--batch", required=True)
    upload.add_argument("--volume", required=True, help="/Volumes/catalog/schema/volume")
    run = actions.add_parser("local", help="Run the shared ingestion code using local Spark")
    run.add_argument("--batch", help="Read a staged batch instead of local PostgreSQL JDBC")
    run.add_argument("--start", type=parse_utc, help="Inclusive backfill lower bound")
    run.add_argument("--end", type=parse_utc, help="Exclusive backfill upper bound")
    run.add_argument("--table", action="append", choices=[s.name for s in SOURCES])
    run.add_argument(
        "--overlap-minutes", type=int, default=os.getenv("RETAIL_OVERLAP_MINUTES", "5")
    )
    actions.add_parser("verify", help="Reconcile the local Delta tables to PostgreSQL")
    return parser.parse_args(argv)


def s3_settings():
    import boto3

    bucket = os.getenv("S3_BUCKET")
    if not bucket or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("Set S3_BUCKET to an existing private bucket")
    session = boto3.Session(
        profile_name=os.getenv("AWS_PROFILE") or None,
        region_name=os.getenv("AWS_REGION") or None,
    )
    return session.client("s3"), bucket, os.getenv("S3_LOOKUP_PREFIX", "walmart/lookups/")


def batch_dir(name: str) -> Path:
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", name):
        raise ValueError("Use the batch ID printed by the stage command")
    return LANDING / name


def execute(args: argparse.Namespace) -> dict | list[dict]:
    if args.action == "s3-publish":
        client, bucket, prefix = s3_settings()
        release = publish(client, bucket, prefix, LOOKUP_ROOT)
        return {"release": release, "prefix": f"s3://{bucket}/{prefix.strip('/')}/{release}/"}
    if args.action == "stage":
        from sql_source.database import connect

        payload = (
            download(*s3_settings(), args.s3_release)
            if args.s3_release
            else read_release(LOOKUP_ROOT)
        )
        name = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ_") + uuid4().hex[:8]
        with connect() as conn:
            report = stage(
                conn,
                batch_dir(name),
                payload,
                args.since,
                source_schema=os.getenv("RETAIL_SOURCE_SCHEMA", "retail"),
            )
        return {"batch": name, **report}
    if args.action == "upload":
        from databricks.sdk import WorkspaceClient

        files = WorkspaceClient().files
        return {"batch_path": upload_volume(files, batch_dir(args.batch), args.volume)}
    if args.action == "verify":
        from databricks_notebooks.verify import reconcile

        return reconcile(LAKE, source_schema=os.getenv("RETAIL_SOURCE_SCHEMA", "retail"))

    from databricks_notebooks.ingestion.pipeline import ingest
    from databricks_notebooks.ingestion.postgres import local_jdbc_options
    from databricks_notebooks.shared.local_spark import local_session
    from databricks_notebooks.shared.target import Target

    if bool(args.start) != bool(args.end):
        raise ValueError("Supply both --start and --end for backfills")
    bounds = Window(args.start, args.end, "backfill") if args.start else None
    batch = batch_dir(args.batch) if args.batch else None
    if args.overlap_minutes < 0 or (args.table and not bounds):
        raise ValueError("Check the nonnegative overlap and backfill table selection")
    if not batch and not os.environ.get("DATABASE_URL"):
        raise ValueError("Set DATABASE_URL or supply a staged batch")
    options = None if batch else local_jdbc_options(os.environ["DATABASE_URL"])
    spark = local_session()
    try:
        return ingest(
            Target(spark, root=LAKE),
            jdbc=options,
            batch=batch,
            lookup_root=None if batch else LOOKUP_ROOT.as_uri(),
            backfill=bounds,
            tables=tuple(args.table or ()),
            overlap_minutes=args.overlap_minutes,
            source_schema=os.getenv("RETAIL_SOURCE_SCHEMA", "retail"),
        )
    finally:
        spark.stop()


def main() -> None:
    for key, value in dotenv_values(ROOT / ".env", interpolate=False).items():
        if value:
            os.environ.setdefault(key, value)
    args = arguments()
    try:
        with operation("bronze_cli", step=args.action):
            result = execute(args)
    except Exception as exc:
        raise SystemExit(
            f"Bronze {args.action} failed ({type(exc).__name__}). "
            "Check source settings, input contracts and run events."
        ) from None
    print(json.dumps(result, default=str, indent=2))


if __name__ == "__main__":
    main()
