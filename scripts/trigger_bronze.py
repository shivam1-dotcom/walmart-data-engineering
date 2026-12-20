"""Trigger a parameterized Databricks notebook job. Wait for explicit SUCCESS."""

import hashlib
import os
import re
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState
from dotenv import dotenv_values

from databricks_notebooks.config.sources import identifier
from databricks_notebooks.shared.lookups import read_release
from databricks_notebooks.shared.staging import stage, upload_volume

ROOT = Path(__file__).resolve().parents[1]


def settings() -> dict[str, str]:
    path = Path(os.getenv("WALMART_RUNTIME_FILE") or ROOT / ".env")
    values = dotenv_values(path, interpolate=False)
    config = {key: value for key, value in values.items() if value}
    config.update({key: value for key, value in os.environ.items() if value})
    for field in (
        "DATABRICKS_HOST",
        "DATABRICKS_CATALOG",
        "DATABRICKS_JOB_ID",
        "DATABRICKS_HTTP_PATH",
        "DATABRICKS_TOKEN",
    ):
        if not config.get(field):
            raise ValueError(f"Set {field} for unattended Databricks runs")
    if not re.fullmatch(r"https://[A-Za-z0-9.-]+/?", config["DATABRICKS_HOST"]):
        raise ValueError("Use the HTTPS workspace origin without a path")
    if not re.fullmatch(r"[1-9][0-9]*", config["DATABRICKS_JOB_ID"]):
        raise ValueError("The job ID must be a positive integer")
    return config


def parameters(config: Mapping[str, str]) -> dict[str, str]:
    catalog = identifier(config["DATABRICKS_CATALOG"])
    batch = config.get("DATABRICKS_BATCH_PATH", "")
    jdbc = config.get("DATABRICKS_JDBC_CONNECTION", "")
    lookup = config.get("DATABRICKS_LOOKUP_PATH", "").rstrip("/")
    auto_stage = config.get("WALMART_STAGE_URL")
    if sum(map(bool, (batch, jdbc, auto_stage))) != 1:
        raise ValueError(
            "Choose one input: an uploaded batch, a UC connection or WALMART_STAGE_URL"
        )
    if batch and not re.fullmatch(r"/Volumes/(?:[A-Za-z0-9_-]+/){3}[A-Za-z0-9_-]+", batch):
        raise ValueError("The input must be a batch directory under a Unity Catalog volume")
    if jdbc and (not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", jdbc) or not lookup):
        raise ValueError("Use a UC connection name and a governed lookup path")
    if lookup and not re.fullmatch(
        r"(?:s3://[a-z0-9][a-z0-9.-]+|/Volumes/[A-Za-z0-9_-]+)(?:/[a-zA-Z0-9_-]+)+", lookup
    ):
        raise ValueError("Expected a governed lookup path without embedded credentials")
    return {
        "catalog": catalog,
        "schema": "walmart_bronze",
        "batch_path": batch,
        "jdbc_connection": jdbc,
        "lookup_path": lookup,
        "backfill_start": "",
        "backfill_end": "",
        "backfill_tables": "",
        "overlap_minutes": "5",
    }


def stage_once(files, url: str, catalog: str, run_key: str, state: Path) -> str:
    """Keep one completed upload per logical Airflow run, even after a task retry."""
    import psycopg

    state.mkdir(parents=True, exist_ok=True)
    marker = state / f"{run_key}.txt"
    if marker.exists():
        return marker.read_text(encoding="utf-8")
    volume = f"/Volumes/{catalog}/walmart_landing/retail"
    with TemporaryDirectory() as scratch:
        folder = Path(scratch) / f"airflow_{uuid4().hex}"
        with psycopg.connect(url, connect_timeout=15) as conn:
            stage(conn, folder, read_release(ROOT / "data" / "lookups"))
        uploaded = upload_volume(files, folder, volume)
    pending = marker.with_suffix(".tmp")
    pending.write_text(uploaded, encoding="utf-8")
    pending.replace(marker)
    return uploaded


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def trigger(client, config: Mapping[str, str], run_id: str, attempt: int) -> int:
    """Reconnect after lost responses. Advance the token only on a known failed run."""
    if not run_id or not 1 <= attempt <= 10:
        raise ValueError("Missing run ID or invalid attempt number")
    params = parameters(config)
    job_id = int(config["DATABRICKS_JOB_ID"])
    key = digest(f"{config['DATABRICKS_HOST']}|{job_id}|{run_id}")
    if url := config.get("WALMART_STAGE_URL"):
        params["batch_path"] = stage_once(
            client.files, url, params["catalog"], key, ROOT / ".local" / "uploads"
        )
    for number in range(1, attempt + 1):
        handle = client.jobs.run_now(
            job_id=job_id,
            job_parameters=params,
            idempotency_token=digest(f"{key}|{number}"),
        )
        run = handle.result(timeout=timedelta(minutes=35))
        status = run.state.result_state if run.state else None
        if status == RunResultState.SUCCESS:
            print(f"Databricks Bronze run {run.run_id} succeeded")
            return run.run_id
        # An unknown state is unsafe to resubmit. A subsequent retry will reattach.
        if status is None:
            raise RuntimeError(f"Databricks run {run.run_id} has no final result")
        print(f"Databricks run {run.run_id} returned {status.value}")
    raise RuntimeError("Bronze ingestion did not succeed. Downstream dbt is blocked.")


def main() -> None:
    config = settings()
    client = WorkspaceClient(host=config["DATABRICKS_HOST"], token=config["DATABRICKS_TOKEN"])
    trigger(
        client,
        config,
        os.getenv("WALMART_RUN_ID") or str(uuid4()),
        int(os.getenv("WALMART_TRY_NUMBER", "1")),
    )


if __name__ == "__main__":
    main()
