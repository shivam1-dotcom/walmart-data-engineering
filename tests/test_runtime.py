"""Exercise failures at the boundary without exposing credentials to output."""

import json
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from databricks.sdk.errors import OperationFailed
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

from databricks_notebooks.config.runtime import (
    overlap,
    pg_connection,
    validate_input,
    workspace,
)
from databricks_notebooks.shared.events import event, operation
from scripts import trigger_bronze, warehouse

SETTINGS = {
    "DATABRICKS_CATALOG": "workspace",
    "DATABRICKS_HOST": "https://lake.example.org",
    "DATABRICKS_HTTP_PATH": "/sql/1.0/warehouses/123abc",
    "DATABRICKS_JOB_ID": "41",
    "DATABRICKS_BATCH_PATH": "/Volumes/workspace/landing/sales/v1",
}


def test_logs_exclude_error_and_payload(capsys):
    with pytest.raises(ValueError, match="private"), operation("test", run_id="42"):
        raise ValueError("private")
    log = capsys.readouterr()
    assert "private" not in log.err and not log.out
    start, end = map(json.loads, log.err.splitlines())
    assert start["status"] == "started"
    assert end["status"] == "failed" and end["duration_ms"] >= 0
    assert end["error_type"] == "ValueError"
    with pytest.raises(ValueError, match="Unsupported"):
        event("test", password="fixture")  # noqa: S106


@pytest.mark.parametrize(
    "key,value",
    [
        ("DATABRICKS_HOST", "http://workspace.invalid"),
        ("DATABRICKS_HOST", "https://user@workspace.invalid"),
        ("DATABRICKS_CATALOG", "no.dot"),
        ("DATABRICKS_HTTP_PATH", "/sql/1.0/warehouses/invalid?token=private"),
        ("DATABRICKS_HTTP_PATH", ""),
        ("DBT_SCHEMA", "one;two"),
        ("RETAIL_BRONZE_SCHEMA", ""),
    ],
)
def test_invalid_settings_do_not_echo_input(key, value):
    with pytest.raises(ValueError) as error:
        workspace(SETTINGS | {key: value})
    if value:
        assert value not in str(error.value)


def test_remote_pg_needs_tls_and_direct_target():
    tls = "postgresql://example.invalid/db?sslmode=verify-full"
    assert pg_connection(tls) == tls
    for value in [
        "host=localhost",
        "service=x",
        "postgresql://example.invalid/db",
        "host=localhost dbname=test hostaddr=192.0.2.1",
        "bad option",
    ]:
        with pytest.raises(ValueError):
            pg_connection(value)


def test_overlap_and_partial_paths():
    assert overlap("0") == 0
    for bad in ["-5", "2.5", " ", "100000000000"]:
        with pytest.raises(ValueError):
            overlap(bad)
    with pytest.raises(ValueError):
        validate_input("", "demo", "/Volumes/incomplete/path")
    validate_input("", "demo", "", backfill=True)


def test_unattended_settings_and_target_env(scratch, monkeypatch):
    monkeypatch.setattr(warehouse.os, "environ", {"WALMART_RUNTIME_FILE": str(scratch / "runtime")})
    runtime = scratch / "runtime"
    runtime.write_text("\n".join(f"{k}={v}" for k, v in SETTINGS.items()), encoding="utf8")
    with pytest.raises(ValueError, match="TOKEN"):
        trigger_bronze.settings()
    with runtime.open("a", encoding="utf8") as out:
        out.write("\nDATABRICKS_TOKEN=fixture\nDBT_LOG_PATH=unused\nRETAIL_BRONZE_SCHEMA=west\n")
    config = trigger_bronze.settings()
    assert trigger_bronze.parameters(config)["schema"] == "west"
    env = warehouse.dbt_environment("databricks")
    assert env["DBT_ENV_SECRET_DATABRICKS_TOKEN"] == config["DATABRICKS_TOKEN"]
    assert "DATABRICKS_TOKEN" not in env and "DBT_LOG_PATH" not in env
    monkeypatch.setenv("DATABRICKS_JOB_ID", "0")
    with pytest.raises(ValueError, match="positive"):
        trigger_bronze.settings()


@pytest.mark.parametrize("terminal", [False, True])
def test_sdk_failure_requires_confirmed_terminal_state(terminal):
    jobs = Mock()
    one = Mock()
    one.response.run_id = 101
    one.result.side_effect = OperationFailed("private details")
    two = Mock()
    two.result.return_value = SimpleNamespace(
        state=SimpleNamespace(result_state=RunResultState.SUCCESS), run_id=102
    )
    jobs.run_now.side_effect = [one, two]
    status = RunLifeCycleState.INTERNAL_ERROR if terminal else RunLifeCycleState.RUNNING
    jobs.get_run.return_value = SimpleNamespace(
        state=SimpleNamespace(life_cycle_state=status), run_id=101
    )
    client = SimpleNamespace(jobs=jobs)
    if terminal:
        assert trigger_bronze.trigger(client, SETTINGS, "retry", 2) == 102
        assert jobs.run_now.call_count == 2
    else:
        with pytest.raises(OperationFailed):
            trigger_bronze.trigger(client, SETTINGS, "retry", 2)
        assert jobs.run_now.call_count == 1
    one.result.assert_called_once_with(timeout=timedelta(minutes=35))


def test_stale_result_does_not_certify_a_failed_rerun(scratch, monkeypatch):
    (scratch / "run_results.json").write_text('{"results":[{"status":"pass"}]}')
    monkeypatch.setattr(warehouse.subprocess, "run", Mock())
    with pytest.raises(ValueError, match="Missing dbt"):
        warehouse.run_dbt("local", "run", profiles=scratch, artifacts=scratch)
    for step in ["run", "test"]:
        assert not json.loads((scratch / f"results-{step}.json").read_text())["results"]
