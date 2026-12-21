"""Verify a local synthetic batch in a personally confirmed Databricks Free Edition workspace."""

from __future__ import annotations

import argparse
import configparser
import contextlib
import hashlib
import json
import logging
import os
import re
import shutil
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service import catalog, jobs, sql, workspace

from databricks_notebooks.config.sources import identifier
from databricks_notebooks.shared.staging import (
    checksum,
    stream_checksum,
    upload_volume,
)
from scripts import warehouse
from scripts.report import dbt_counts
from scripts.trigger_bronze import parameters, trigger

from .common import EXPECTED, Stop, git, load, revision, save
from .common import RESULTS as delivery
from .common import ROOT as root
from .common import SOURCE as source
from .common import require as check
from .prepare_source import inputs

PROFILE = "RETAIL_FREE"
LABEL = "Retail engineering demo v0.1.0"
MODULES = (
    "__init__",
    "bronze_job",
    "config/__init__",
    "config/runtime",
    "config/sources",
    "ingestion/__init__",
    "ingestion/job",
    "ingestion/lookups",
    "ingestion/pipeline",
    "ingestion/postgres",
    "shared/__init__",
    "shared/events",
    "shared/lookups",
    "shared/staging",
    "shared/target",
    "shared/windows",
)


def event(step: str, **data: Any) -> None:
    print(json.dumps({"step": step, **data}, separators=(",", ":")), flush=True)


def origin(url: str) -> str:
    pattern = r"https://[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)*\.cloud\.databricks\.com/?"
    check(
        isinstance(url, str) and re.fullmatch(pattern, url),
        "Use the HTTPS origin of a Databricks Free Edition workspace on AWS.",
    )
    return url.rstrip("/").lower()


def digest(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def approved_workspace() -> tuple[WorkspaceClient, str]:
    """Use a single dedicated CLI OAuth profile. Reject conflicting credentials."""
    check(
        not any(
            key.startswith(("DATABRICKS_", "DBT_ENV_SECRET_", "ARM_", "AZURE_"))
            for key in os.environ
            if key != "DATABRICKS_CLI_PATH"
        ),
        "Use a clean shell without other cloud credentials or configuration overrides.",
    )
    cfg = configparser.ConfigParser(interpolation=None)
    cfg.read(Path.home() / ".databrickscfg", encoding="utf-8-sig")
    check(PROFILE in cfg, "Sign in using Databricks CLI profile RETAIL_FREE.")
    profile = cfg[PROFILE]
    check(
        not any(profile.get(k, "") for k in ("token", "password", "client_secret")),
        "This runner only uses CLI OAuth.",
    )
    host = origin(profile.get("host", ""))
    client = WorkspaceClient(profile=PROFILE, auth_type="databricks-cli")
    check(origin(client.config.host) == host, "SDK profile and login host differ.")
    return client, host


def inspect_free(client: WorkspaceClient, chosen: str) -> tuple[str, str]:
    """Check the expected shape only. The operator must confirm the billing plan."""
    identifier(chosen)
    me = client.current_user.me()
    check(
        me.active is not False and re.fullmatch(r"[a-zA-Z0-9_@.+-]+", me.user_name or ""),
        "Could not confirm workspace user.",
    )
    found = [c.name for c in client.catalogs.list() if c.name == chosen]
    check(
        found == [chosen] and chosen not in {"system", "samples", "hive_metastore"},
        "Select an existing personal catalog.",
    )
    pool = list(client.warehouses.list())
    check(
        len(pool) == 1,
        "Expected one existing Free Edition warehouse. No warehouse will be created.",
    )
    w = pool[0]
    size = re.sub("[^A-Z0-9]", "", str(w.cluster_size or "").upper())
    check(
        size in {"2XSMALL", "XXSMALL"}
        and w.enable_serverless_compute is True
        and re.fullmatch("[0-9a-fA-F-]{8,48}", w.id or ""),
        "Expected a single 2X-Small serverless SQL warehouse.",
    )
    check(not w.max_num_clusters or w.max_num_clusters == 1, "Unexpected multi-cluster warehouse.")
    return me.user_name, w.id


def source_files() -> dict[str, bytes]:
    """Upload exactly the tracked runtime modules. Never sync a working directory."""
    listed = set(git("ls-files", "--", "databricks_notebooks").splitlines())
    files = {}
    for module in MODULES:
        path = f"databricks_notebooks/{module}.py"
        file = source / path
        check(
            path in listed and file.resolve() == file and not file.is_symlink(),
            "Expected a tracked notebook module.",
        )
        files[path] = file.read_bytes()
    return files


def options(cat: str, prefix: str, batch: Path) -> dict[str, str]:
    for x in [cat, prefix]:
        identifier(x)
    landing = f"{prefix}_landing"
    path = f"/Volumes/{cat}/{landing}/retail/{batch.name}"
    return {
        "DATABRICKS_CATALOG": cat,
        "DBT_SCHEMA": prefix,
        "RETAIL_BRONZE_SCHEMA": prefix + "_bronze",
        "DATABRICKS_BATCH_PATH": path,
    }


def job_settings(cfg: dict[str, str], home: str) -> dict[str, Any]:
    # Read the exact notebook task, parameters, queue and time limits from the release.
    item = yaml.safe_load((source / "databricks.yml").read_text("utf-8"))["resources"]["jobs"][
        "walmart_bronze"
    ]
    path = home + "/databricks_notebooks/bronze_job"
    check(
        item["tasks"]
        == [
            {
                "task_key": "ingest_retail",
                "notebook_task": {"notebook_path": "./databricks_notebooks/bronze_job.py"},
                "max_retries": 0,
            }
        ],
        "The job must have exactly one serverless notebook task.",
    )
    item["tasks"][0]["notebook_task"] = {"notebook_path": path, "source": "WORKSPACE"}
    settings = parameters(cfg)
    check({p["name"] for p in item["parameters"]} == set(settings), "Notebook parameters changed.")
    for p in item["parameters"]:
        p["default"] = settings[p["name"]]
    item["name"] = LABEL + " " + cfg["DBT_SCHEMA"]
    item["tags"] = {"example": "synthetic", "source_commit": revision(), "lab": cfg["DBT_SCHEMA"]}
    js = jobs.JobSettings.from_dict(item)
    check(
        not js.schedule
        and not js.job_clusters
        and js.max_concurrent_runs == 1
        and js.timeout_seconds == 1800,
        "Unexpected job compute settings.",
    )
    return {
        k: getattr(js, k)
        for k in (
            "name",
            "tasks",
            "parameters",
            "tags",
            "queue",
            "timeout_seconds",
            "max_concurrent_runs",
        )
    }


def execute(client: WorkspaceClient, wh: str, statement: str) -> list[list[str | None]]:
    r = client.statement_execution.execute_statement(
        statement=statement, warehouse_id=wh, wait_timeout="30s", row_limit=10000
    )
    end = time.monotonic() + 240
    while (
        r.status.state in {sql.StatementState.PENDING, sql.StatementState.RUNNING}
        and time.monotonic() < end
    ):
        time.sleep(3)
        r = client.statement_execution.get_statement(r.statement_id)
    check(
        r.status.state == sql.StatementState.SUCCEEDED,
        "A verification query did not succeed. Check SQL history.",
    )
    check(
        not r.manifest or (not r.manifest.truncated and (r.manifest.total_chunk_count or 0) <= 1),
        "Query output was incomplete.",
    )
    return (r.result.data_array or []) if r.result else []


def ensure_schemas(client: WorkspaceClient, cat: str, prefix: str) -> None:
    for suffix in ["landing", "bronze", "history", "silver", "gold"]:
        name = identifier(prefix + "_" + suffix)
        label = f"{LABEL} / {prefix} / {suffix}"
        try:
            info = client.schemas.get(f"{cat}.{name}")
        except NotFound:
            info = client.schemas.create(name, cat, comment=label)
        check(
            info.comment == label, "Schema exists without our ownership marker. No write allowed."
        )
    vol = f"{cat}.{prefix}_landing.retail"
    try:
        obj = client.volumes.read(vol)
    except NotFound:
        obj = client.volumes.create(
            cat,
            prefix + "_landing",
            "retail",
            catalog.VolumeType.MANAGED,
            comment=LABEL + " " + prefix,
        )
    check(
        obj.volume_type == catalog.VolumeType.MANAGED and obj.comment == LABEL + " " + prefix,
        "Existing volume belongs to another run.",
    )


def upload_code(client: WorkspaceClient, home: str) -> None:
    files = source_files()
    for folder in sorted({str(Path(k).parent).replace("\\", "/") for k in files}):
        client.workspace.mkdirs(home + "/" + folder)
    for key, content in sorted(files.items()):
        notebook = key.endswith("/bronze_job.py")
        remote = home + "/" + (key[:-3] if notebook else key)
        try:
            client.workspace.get_status(remote)
        except NotFound:
            if notebook:
                client.workspace.upload(
                    remote,
                    content,
                    format=workspace.ImportFormat.SOURCE,
                    language=workspace.Language.PYTHON,
                    overwrite=False,
                )
            else:
                client.workspace.upload(
                    remote, content, format=workspace.ImportFormat.RAW, overwrite=False
                )
        with contextlib.closing(
            client.workspace.download(
                remote,
                format=workspace.ExportFormat.SOURCE if notebook else workspace.ExportFormat.RAW,
            )
        ) as f:
            got = f.read()
        check(
            got.replace(b"\r\n", b"\n").strip() == content.replace(b"\r\n", b"\n").strip(),
            "Workspace code conflict. No overwrite performed.",
        )
    event("workspace_files_verified", count=len(files))


def ensure_job(client: WorkspaceClient, config: dict[str, str], home: str) -> int:
    """Reuse only the same single-task job with unchanged parameters and compute settings."""
    desired = job_settings(config, home)
    matches = list(client.jobs.list(name=desired["name"]))
    check(len(matches) <= 1, "Multiple jobs with the same deployment name.")
    jobid = matches[0].job_id if matches else client.jobs.create(**desired).job_id
    actual = client.jobs.get(jobid).settings
    check(
        not any(
            (
                actual.schedule,
                actual.trigger,
                actual.continuous,
                actual.job_clusters,
                actual.git_source,
            )
        )
        and actual.tags == desired["tags"]
        and actual.max_concurrent_runs == 1
        and actual.timeout_seconds == 1800
        and len(actual.tasks) == 1,
        "Unexpected job settings.",
    )
    task = actual.tasks[0]
    expected = desired["tasks"][0]
    check(
        task.notebook_task
        and task.task_key == expected.task_key
        and task.notebook_task.notebook_path == expected.notebook_task.notebook_path
        and task.notebook_task.source == expected.notebook_task.source
        and not any(
            (
                task.new_cluster,
                task.existing_cluster_id,
                task.job_cluster_key,
                task.libraries,
                task.max_retries,
                task.notebook_task.base_parameters,
            )
        ),
        "Unexpected job source or compute.",
    )
    check(
        {p.name: p.default for p in actual.parameters}
        == {p.name: p.default for p in desired["parameters"]},
        "Job parameters changed.",
    )
    return jobid


def launch_data(client: WorkspaceClient, cfg: dict[str, str], batch: Path) -> None:
    base = cfg["DATABRICKS_BATCH_PATH"].rsplit("/", 1)[0]
    remote = upload_volume(client.files, batch, base)
    check(remote == cfg["DATABRICKS_BATCH_PATH"], "Unexpected volume location.")
    from databricks_notebooks.shared.staging import filenames

    for name in [*filenames(), "manifest.json"]:
        stream = client.files.download(remote + "/" + name).contents
        check(stream is not None, "No data received from the uploaded file.")
        with contextlib.closing(stream):
            check(stream_checksum(stream) == checksum(batch / name), "Remote checksum mismatch.")
    event("volume_verified", files=8)


def run_models(client: WorkspaceClient, cfg: dict[str, str], artifact: Path) -> None:
    """Supply refreshed bearer credentials only to the child process for each dbt command."""
    config_dir = root / "cloud-profile"
    config_dir.mkdir(exist_ok=True)
    shutil.copyfile(warehouse.PROJECT / "profiles.yml.example", config_dir / "profiles.yml")
    values = {
        k: cfg[k]
        for k in (
            "DATABRICKS_HOST",
            "DATABRICKS_HTTP_PATH",
            "DATABRICKS_CATALOG",
            "DBT_SCHEMA",
            "RETAIL_BRONZE_SCHEMA",
        )
    }
    for step in ("debug", *warehouse.STEPS):
        bearer = client.config.authenticate().get("Authorization", "")
        check(bearer.startswith("Bearer ") and len(bearer) > 15, "CLI OAuth sign-in expired.")
        warehouse.run_dbt(
            "databricks",
            step,
            artifacts=artifact,
            profiles=config_dir,
            quiet=True,
            connection={**values, "DATABRICKS_TOKEN": bearer[7:]},
        )
    check(dbt_counts(artifact) == EXPECTED, "Incomplete dbt run.")


class RemoteReport:
    """Adapt just the repository's read-only aggregate report SQL to the SQL Statements API."""

    def __init__(self, client: WorkspaceClient, wh: str, cat: str, prefix: str):
        self.client, self.wh = client, wh
        self.cat = identifier(cat)
        self.prefix = identifier(prefix)

    def execute(self, query: str) -> RemoteReport:
        for schema in (self.prefix + "_bronze", self.prefix + "_gold"):
            query = query.replace(f'"{schema}".', f"`{self.cat}`.`{schema}`.")
        check(
            ";" not in query and query.lstrip().lower().startswith(("select", "--")),
            "Unexpected report command.",
        )
        self.rows = []
        for line in execute(self.client, self.wh, query):
            # All numeric fields in report.py are explicitly integer counts or cents.
            self.rows.append(
                tuple(
                    int(x) if isinstance(x, str) and re.fullmatch(r"-?\d+", x) else x for x in line
                )
            )
        return self

    def fetchall(self) -> list[tuple]:
        return self.rows

    def fetchone(self) -> tuple:
        check(len(self.rows) == 1, "Unexpected number of aggregate rows.")
        return self.rows[0]


def report_checks(client: WorkspaceClient, wh: str, cat: str, prefix: str, artifact: Path) -> dict:
    from scripts.report import collect, write_report

    data = collect(
        RemoteReport(client, wh, cat, prefix),
        artifact,
        bronze_schema=prefix + "_bronze",
        gold_schema=prefix + "_gold",
        title="Retail • Databricks",
        origin="sample",
    )
    expected = load(source / "dashboard" / "sample.json")
    for name in ("rows", "stores", "orders", "counts"):
        check(data[name] == expected[name], "Live report mismatch for " + name)
    write_report(data, delivery / "databricks-report.html")
    return {
        "dbt": data["counts"],
        "groups": len(data["rows"]),
        "sales_cents": sum(r["sales"] for r in data["rows"]),
        "profit_cents": sum(r["profit"] for r in data["rows"]),
        "units": sum(r["units"] for r in data["rows"]),
    }


def commit_evidence(client: WorkspaceClient, wh: str, cat: str, prefix: str) -> list:
    """Check the unique initial commit and actual table versions after each job run."""
    table = f"`{identifier(cat)}`.`{identifier(prefix)}_bronze`.`_bronze_runs`"
    result = execute(
        client,
        wh,
        f"SELECT table_name, rows_written, delta_version, run_id FROM {table} "  # noqa: S608
        "ORDER BY table_name, completed_at",
    )
    check(
        len(result) == 7 and len({r[0] for r in result}) == 7 and len({r[3] for r in result}) == 1,
        "Partial or duplicate Bronze commit.",
    )
    for name, _, version, _ in result:
        path = f"`{cat}`.`{prefix}_bronze`.`{identifier(name)}`"
        history = execute(client, wh, f"DESCRIBE HISTORY {path} LIMIT 1")
        check(
            len(history) == 1 and int(history[0][0]) == int(version),
            "A Delta table changed outside the recorded commit.",
        )
    return result


def deploy(cat: str, use_s3: bool = False, attempt: int = 1) -> None:
    """Use the most recent local success and keep the job unscheduled."""
    state, batch, prefix = inputs(live=True)
    stamp = state["commit"]
    client, host = approved_workspace()
    user, wh = inspect_free(client, cat)
    # A random batch-scoped namespace keeps the lab separate from every existing dataset.
    if use_s3:
        prefix = prefix + "_s3"
    fingerprint = digest("|".join([host, user, cat, wh, prefix, stamp]))
    local = root / ("session-" + prefix + ".json")
    if local.exists():
        check(load(local)["target"] == fingerprint, "Target changed since the last run.")
    else:
        save(local, {"target": fingerprint, "namespace": prefix})
    if use_s3:
        from .free_aws import live_lookup

        batch = live_lookup(batch, state)
    cfg = options(cat, prefix, batch)
    cfg.update(DATABRICKS_HOST=host, DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/" + wh)
    home = "/Users/" + user + "/" + prefix
    ensure_schemas(client, cat, prefix)
    upload_code(client, home)
    launch_data(client, cfg, batch)
    jobid = ensure_job(client, cfg, home)
    cfg["DATABRICKS_JOB_ID"] = str(jobid)
    event("unscheduled_job_ready", namespace=prefix)
    first = trigger(client, cfg, "first-" + prefix, attempt)
    prev = commit_evidence(client, wh, cat, prefix)
    check(
        {a: int(b) for a, b, _, _ in prev} == {**state["source_tables"], **state["lookup_rows"]},
        "Bronze count mismatch.",
    )
    replay = trigger(client, cfg, "unchanged-" + prefix, attempt)
    check(
        first != replay and commit_evidence(client, wh, cat, prefix) == prev,
        "Identical batch produced another commit.",
    )
    event("databricks_bronze_verified", duplicate_commits=0)
    artifacts = root / ("dbt-" + prefix)
    run_models(client, cfg, artifacts)
    checked = report_checks(client, wh, cat, prefix, artifacts)
    status = {
        "mode": "Databricks Free Edition, operator-confirmed workspace",
        "lookup_transport": "S3 download to staged Unity Catalog volume"
        if use_s3
        else "CSV staged in Unity Catalog volume",
        "aws": use_s3,
        "timestamp": datetime.now(UTC).isoformat(),
        "source": stamp,
        "replay_duplicate_commits": 0,
        "proof": checked,
    }
    save(delivery / "databricks-verified.json", status)
    save(
        local,
        {
            "target": fingerprint,
            "namespace": prefix,
            "job_id": jobid,
            "first_run": first,
            "replay_run": replay,
        },
    )
    event("cloud_success", **checked)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["plan", "check-login", "deploy"])
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument(
        "--confirmed-free-edition",
        action="store_true",
        help="Confirm the selected personal workspace is Free Edition.",
    )
    parser.add_argument(
        "--include-aws-free-plan",
        action="store_true",
        help="Also verify two S3 lookups on an active AWS Free account plan.",
    )
    parser.add_argument(
        "--attempt",
        type=int,
        choices=[1, 2, 3],
        default=1,
        help="Allow a new attempt only after a confirmed job failure.",
    )
    args = parser.parse_args()
    cat = identifier(args.catalog)
    if args.action == "plan":
        s, b, p = inputs()
        cfg = options(
            cat,
            p + ("_s3" if args.include_aws_free_plan else ""),
            Path(b.name + ("_s3" if args.include_aws_free_plan else "")),
        )
        settings = job_settings(cfg, "/Users/example/" + p)
        event(
            "offline_plan",
            version=s["version"],
            source=s["commit"],
            notebook_files=len(source_files()),
            data_files=8,
            scheduled=False,
            aws=args.include_aws_free_plan,
            task=settings["tasks"][0].task_key,
            tables=len(s["source_tables"]) + 2,
            requires_login=True,
        )
    elif args.action == "check-login":
        client, _ = approved_workspace()
        inspect_free(client, cat)
        event(
            "workspace_access_checked",
            warehouse_shape="one serverless 2X-Small",
            billing_tier_verified_by_api=False,
        )
    else:
        check(
            args.confirmed_free_edition,
            "Select and verify a Free Edition workspace before continuing.",
        )
        deploy(cat, args.include_aws_free_plan, args.attempt)


if __name__ == "__main__":
    logging.getLogger("databricks").setLevel(logging.CRITICAL)
    try:
        main()
    except Stop as exc:
        event("blocked", reason=str(exc))
        sys.exit(2)
    except Exception as exc:
        event("blocked", reason=type(exc).__name__)
        sys.exit(3)
