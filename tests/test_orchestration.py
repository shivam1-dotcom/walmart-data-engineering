"""No cloud account needed. Exercise retry, input validation and local secret handling."""

import base64
from contextlib import nullcontext
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from databricks.sdk.service.jobs import RunResultState
from dotenv import dotenv_values

from scripts import prepare_airflow, trigger_bronze

CONFIG = {
    "DATABRICKS_HOST": "https://workspace.invalid",
    "DATABRICKS_CATALOG": "workspace",
    "DATABRICKS_JOB_ID": "123",
    "DATABRICKS_BATCH_PATH": "/Volumes/workspace/walmart_landing/retail/demo_1",
}


def result(state, run_id=987):
    handle = Mock()
    handle.result.return_value = SimpleNamespace(
        run_id=run_id, state=SimpleNamespace(result_state=state)
    )
    return handle


def test_only_explicit_success_unblocks_dbt():
    client = Mock()
    wait = result(RunResultState.SUCCESS)
    client.jobs.run_now.return_value = wait
    run_id = trigger_bronze.trigger(client, CONFIG, "manual-01", 1)
    assert run_id == 987
    wait.result.assert_called_once_with(timeout=timedelta(minutes=35))
    submission = client.jobs.run_now.call_args.kwargs
    assert submission["job_id"] == 123
    assert len(submission["idempotency_token"]) == 64
    assert submission["job_parameters"]["catalog"] == "workspace"
    assert submission["job_parameters"]["batch_path"] == CONFIG["DATABRICKS_BATCH_PATH"]


@pytest.mark.parametrize("state", [RunResultState.CANCELED, RunResultState.FAILED, None])
def test_non_success_stops_pipeline(state):
    client = Mock()
    client.jobs.run_now.return_value = result(state)
    with pytest.raises(RuntimeError):
        trigger_bronze.trigger(client, CONFIG, "manual-02", 1)


def test_lost_reply_reattaches_instead_of_submitting_a_second_run():
    client = Mock()
    client.jobs.run_now.side_effect = [TimeoutError(), result(RunResultState.SUCCESS)]
    with pytest.raises(TimeoutError):
        trigger_bronze.trigger(client, CONFIG, "lost", 1)
    assert trigger_bronze.trigger(client, CONFIG, "lost", 2) == 987
    first, retry = client.jobs.run_now.call_args_list
    assert first == retry


def test_terminal_failure_allows_one_new_attempt():
    client = Mock()
    failure = result(RunResultState.FAILED)
    client.jobs.run_now.side_effect = [failure, failure, result(RunResultState.SUCCESS, 988)]
    with pytest.raises(RuntimeError):
        trigger_bronze.trigger(client, CONFIG, "failure", 1)
    assert trigger_bronze.trigger(client, CONFIG, "failure", 2) == 988
    first, replay, retry = client.jobs.run_now.call_args_list
    assert first == replay
    assert first.kwargs["idempotency_token"] != retry.kwargs["idempotency_token"]


@pytest.mark.parametrize(
    "change",
    [
        {"DATABRICKS_BATCH_PATH": ""},
        {"DATABRICKS_JDBC_CONNECTION": "also_jdbc"},
        {"DATABRICKS_BATCH_PATH": "/not-a-volume/retail"},
        {"DATABRICKS_LOOKUP_PATH": "s3://bad path"},
        {"DATABRICKS_BATCH_PATH": "", "DATABRICKS_JDBC_CONNECTION": "postgresql://unsafe"},
        {"WALMART_STAGE_URL": "ambiguous"},
    ],
)
def test_invalid_input_fails_before_submission(change):
    client = Mock()
    with pytest.raises(ValueError):
        trigger_bronze.trigger(client, CONFIG | change, "bad", 1)
    client.jobs.run_now.assert_not_called()


def test_governed_jdbc_does_not_forward_credentials():
    params = trigger_bronze.parameters(
        CONFIG
        | {
            "DATABRICKS_BATCH_PATH": "",
            "DATABRICKS_JDBC_CONNECTION": "managed",
            "DATABRICKS_LOOKUP_PATH": "s3://retail-example/lookups/release/",
            "DATABRICKS_TOKEN": "fixture",
        }
    )
    assert params["lookup_path"] == "s3://retail-example/lookups/release"
    assert params["jdbc_connection"] == "managed"
    assert "fixture" not in params.values()


def test_auto_stage_reuses_only_a_completed_batch(scratch, monkeypatch):
    import psycopg

    upload = Mock(side_effect=[TimeoutError(), CONFIG["DATABRICKS_BATCH_PATH"]])
    monkeypatch.setattr(trigger_bronze, "upload_volume", upload)
    monkeypatch.setattr(trigger_bronze, "stage", Mock())
    monkeypatch.setattr(psycopg, "connect", lambda *a, **kw: nullcontext())
    args = (Mock(), "fixture", "workspace", "batch", scratch)
    with pytest.raises(TimeoutError):
        trigger_bronze.stage_once(*args)
    assert not (scratch / "batch.txt").exists()
    assert trigger_bronze.stage_once(*args) == trigger_bronze.stage_once(*args)
    assert upload.call_count == 2


def test_compose_keys_are_independent_and_stable(scratch):
    templates = scratch / "airflow" / "include"
    templates.mkdir(parents=True)
    (templates / "runtime.env.example").write_text("DATABRICKS_TOKEN=\n")
    prepare_airflow.prepare(scratch)
    path = scratch / ".local" / "airflow.env"
    generated = dotenv_values(path)
    assert len(set(generated.values())) == 4
    assert len(base64.urlsafe_b64decode(generated["AIRFLOW_FERNET_KEY"])) == 32
    runtime = scratch / "airflow" / ".env"
    runtime.write_text("CUSTOM_SETTING=preserve")
    prepare_airflow.prepare(scratch)
    assert dotenv_values(path) == generated
    assert runtime.read_text() == "CUSTOM_SETTING=preserve"
