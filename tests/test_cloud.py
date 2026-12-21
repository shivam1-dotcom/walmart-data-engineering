"""Local regression checks. All provider resources in this file are test doubles."""

import io
import json
import os
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace as NS
from unittest.mock import Mock, create_autospec

import boto3
import pyarrow.parquet as pq
import pytest
from databricks.sdk.errors import NotFound, ResourceAlreadyExists
from databricks.sdk.service import jobs, sql
from moto import mock_aws

from databricks_notebooks.config.sources import SOURCES
from databricks_notebooks.shared import staging
from databricks_notebooks.shared.windows import FLOOR
from deployment import cloud_run as cr
from deployment import free_aws as aw
from deployment import prepare_source as prep
from deployment.common import load, save


@pytest.fixture
def payload(scratch, monkeypatch):
    """Use tiny, typed Parquet tables. No provider, credentials or prebuilt files required."""
    monkeypatch.setattr(prep, "ROOT", scratch)
    monkeypatch.setattr(cr, "root", scratch)
    monkeypatch.setattr(cr, "delivery", scratch / "results")
    monkeypatch.setattr(aw, "ROOT", scratch)

    def emit(conn, directory, start, **kwargs):
        for spec in SOURCES:
            pq.write_table(
                staging.arrow_schema(spec).empty_table(), directory / f"{spec.name}.parquet"
            )
        return {
            "start": FLOOR.isoformat(),
            "end": "2025-01-01T00:00:00Z",
            "counts": {spec.name: 0 for spec in SOURCES},
        }

    monkeypatch.setattr(staging, "extract", emit)
    batch = scratch / "retail_010_0123456789"
    manifest = staging.stage(None, batch, aw.read_release(prep.LOOKUPS))
    state = {
        "version": prep.FIXTURE,
        "commit": prep.revision(),
        "seed": 42,
        "synthetic": True,
        "batch": batch.name,
        "manifest_sha256": staging.checksum(batch / "manifest.json"),
        "lookup_release": manifest["release"],
        "source_tables": manifest["counts"],
        "lookup_rows": {"category_map": 8, "state_regions": 11},
    }
    save(scratch / "verified.json", state)
    return cr.inputs()


ID = "123456789012"


def free(**overrides):
    return dict(
        {
            "accountPlanType": "FREE",
            "accountPlanStatus": "ACTIVE",
            "accountId": ID,
            "accountPlanExpirationDate": datetime.now(UTC) + timedelta(days=1),
            "accountPlanRemainingCredits": {"unit": "USD", "amount": 1.1},
        },
        **overrides,
    )


def test_active_plan():
    aw.require_free(free(), ID)


@pytest.mark.parametrize(
    "override",
    [
        {"accountPlanType": "PAID"},
        {"accountPlanType": None},
        {"accountPlanStatus": "NOT_STARTED"},
        {"accountPlanStatus": "EXPIRED"},
        {"accountId": "123456789013"},
        {"accountId": None},
        {"accountPlanExpirationDate": datetime.now(UTC) - timedelta(hours=1)},
        {"accountPlanExpirationDate": None},
        {"accountPlanRemainingCredits": {"amount": 0, "unit": "USD"}},
        {"accountPlanRemainingCredits": {"unit": "USD", "amount": "NaN"}},
        {"accountPlanRemainingCredits": {"unit": "USD", "amount": "Infinity"}},
        {"accountPlanRemainingCredits": {"unit": "USD", "amount": "bad"}},
        {"accountPlanRemainingCredits": None},
        {"accountPlanRemainingCredits": {"unit": "USD", "amount": -30}},
    ],
)
def test_refuse_ineligible(override):
    with pytest.raises(RuntimeError):
        aw.require_free(free(**override), ID)


def test_no_s3_when_paid(monkeypatch):
    wf = Mock()
    clients = {"sts": Mock(), "freetier": Mock()}
    clients["sts"].get_caller_identity.return_value = {"Account": ID}
    clients["freetier"].get_account_plan_state.return_value = free(accountPlanType="PAID")
    wf.region_name = "us-east-1"
    wf.client.side_effect = lambda n, **kw: clients[n]
    monkeypatch.setattr(aw.boto3, "Session", lambda **kw: wf)
    with pytest.raises(RuntimeError):
        aw.live_lookup(None, {})
    assert [call.args[0] for call in wf.client.call_args_list] == ["sts", "freetier"]


@pytest.mark.parametrize("region", ["us-east-1", "us-west-2"])
@mock_aws
def test_moto_only(region, payload, scratch):
    s, b, p = payload
    cli = boto3.client("s3", region_name=region)
    marker = scratch / "s3-session.json"
    got = aw.transfer(cli, region, ID, b, marker)
    assert aw.transfer(cli, region, ID, b, marker) == got
    bucket = load(marker)["bucket"]
    keys = cli.list_objects_v2(Bucket=bucket)["Contents"]
    assert len(keys) == 2 and sum(r["Size"] for r in keys) == 602 and got == aw.read_release(b)
    for key in keys:
        assert cli.head_object(Bucket=bucket, Key=key["Key"])["ServerSideEncryption"] == "AES256"


@pytest.mark.parametrize(
    "url",
    [
        "http://foo.cloud.databricks.com",
        "https://db.example.org",
        "https://bad.cloud.databricks.com.evil.invalid",
        "https://localhost/",
        "https://x.cloud.databricks.com?oauth=bad",
    ],
)
def test_origin(url):
    with pytest.raises(cr.Stop):
        cr.origin(url)


def fake_workspace():
    w = Mock()
    w.current_user.me.return_value = NS(active=True, user_name="user@example.invalid")
    w.catalogs.list.return_value = [NS(name="workspace")]
    w.warehouses.list.return_value = [
        NS(
            id="0123456789abcdef",
            cluster_size="2X-Small",
            max_num_clusters=1,
            enable_serverless_compute=True,
        )
    ]
    return w


def test_warehouse():
    c = fake_workspace()
    cr.inspect_free(c, "workspace")
    c.warehouses.list.return_value[0].cluster_size = "Large"
    with pytest.raises(cr.Stop):
        cr.inspect_free(c, "workspace")
    c.warehouses.list.return_value = []
    with pytest.raises(cr.Stop):
        cr.inspect_free(c, "workspace")
    c.warehouses.create.assert_not_called()


def test_namespace():
    w = fake_workspace()
    w.schemas.get.side_effect = NotFound("test")
    w.schemas.create.side_effect = lambda name, cat, comment: NS(comment=comment)
    w.volumes.read.side_effect = NotFound("test")
    w.volumes.create.side_effect = lambda cat, sch, name, kind, comment: NS(
        comment=comment, volume_type=kind
    )
    cr.ensure_schemas(w, "workspace", "retail_lab_synthetic")
    assert w.schemas.create.call_count == 5 and w.volumes.create.call_count == 1
    w.schemas.get.side_effect = None
    w.schemas.get.return_value = NS(comment="different")
    with pytest.raises(cr.Stop):
        cr.ensure_schemas(w, "workspace", "retail_lab_synthetic")
    assert w.schemas.create.call_count == 5


def test_workspace_upload():
    w = fake_workspace()
    ws = w.workspace
    data = {}

    def status(p):
        if p not in data:
            raise NotFound("missing")

    def write(p, b, **kw):
        assert not kw["overwrite"] and p not in data
        data[p] = bytes(b)

    ws.get_status.side_effect = status
    ws.upload.side_effect = write
    ws.download.side_effect = lambda p, **kw: io.BytesIO(data[p])
    cr.upload_code(w, "/Users/user@example.invalid/plan")
    before = len(data)
    cr.upload_code(w, "/Users/user@example.invalid/plan")
    assert len(data) == before == 16
    assert all("/databricks_notebooks/" in p for p in data)
    data[next(iter(data))] = b"changed"
    with pytest.raises(cr.Stop):
        cr.upload_code(w, "/Users/user@example.invalid/plan")


def test_commit_last_and_resume(payload):
    s, b, p = payload
    w = fake_workspace()
    files = w.files
    data = {}

    def send(path, f, overwrite=False):
        assert not overwrite
        if path in data:
            raise ResourceAlreadyExists("test")
        data[path] = f.read()

    files.upload.side_effect = send
    files.download.side_effect = lambda path: NS(contents=io.BytesIO(data[path]))
    config = cr.options("workspace", p, b)
    cr.launch_data(w, config, b)
    assert list(data)[-1].endswith("/manifest.json") and len(data) == 8
    cr.launch_data(w, config, b)
    data[next(iter(data))] = b"replaced"
    with pytest.raises(ValueError):
        cr.launch_data(w, config, b)


def test_job(payload):
    s, b, p = payload
    c = fake_workspace()
    cfg = cr.options("workspace", p, b)
    h = "/Users/user@example.invalid/" + p
    spec = cr.job_settings(cfg, h)
    c.jobs = create_autospec(jobs.JobsAPI, instance=True)
    c.jobs.list.return_value = []
    c.jobs.create.return_value = NS(job_id=301)
    c.jobs.get.return_value = NS(settings=jobs.JobSettings(**spec))
    assert cr.ensure_job(c, cfg, h) == 301
    assert "schedule" not in spec and "job_clusters" not in spec
    assert spec["tasks"][0].new_cluster is None and spec["tasks"][0].existing_cluster_id is None
    c.jobs.list.return_value = [NS(job_id=301)]
    assert cr.ensure_job(c, cfg, h) == 301
    assert c.jobs.create.call_count == 1
    spec["tasks"][0].existing_cluster_id = "unexpected"
    with pytest.raises(cr.Stop):
        cr.ensure_job(c, cfg, h)
    spec["tasks"][0].existing_cluster_id = None
    c.jobs.get.return_value.settings.tags = {}
    with pytest.raises(cr.Stop):
        cr.ensure_job(c, cfg, h)


def test_too_many_rows():
    w = fake_workspace()
    w.statement_execution.execute_statement.return_value = NS(
        status=NS(state=sql.StatementState.SUCCEEDED), manifest=NS(truncated=True), result=None
    )
    with pytest.raises(cr.Stop):
        cr.execute(w, "ab", "select x from t")


def test_moto_live_transport(payload, monkeypatch, scratch):
    state, batch, _ = payload
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        clients = {"sts": Mock(), "freetier": Mock(), "s3": s3}
        clients["sts"].get_caller_identity.return_value = {"Account": ID}
        clients["freetier"].get_account_plan_state.return_value = free()
        session = Mock(region_name="us-east-1")
        session.client.side_effect = lambda name, **kwargs: clients[name]
        monkeypatch.setattr(aw.boto3, "Session", lambda **kwargs: session)
        result = aw.live_lookup(batch, state)
        assert result.name == batch.name + "_s3"
        assert staging.check_batch(batch) == staging.check_batch(result)
        assert aw.live_lookup(batch, state) == result
        (result / "manifest.json").write_text("damaged")
        with pytest.raises(cr.Stop, match="Changed S3"):
            aw.live_lookup(batch, state)
        cli = load(scratch / "s3-session.json")
        s3.put_public_access_block(
            Bucket=cli["bucket"],
            PublicAccessBlockConfiguration={**aw.ACCESS, "BlockPublicAcls": False},
        )
        with pytest.raises(cr.Stop, match="Public access"):
            aw.live_lookup(batch, state)


def test_wrong_input_blocked_before_cloud(payload, monkeypatch):
    state, batch, _ = payload
    protect = Mock(side_effect=AssertionError("No SDK initialization expected"))
    monkeypatch.setattr(cr, "approved_workspace", protect)
    for bad in ({"synthetic": False}, {"batch": "../private"}, {"manifest_sha256": "modified"}):
        save(prep.ROOT / "verified.json", {**state, **bad})
        with pytest.raises(cr.Stop):
            cr.deploy("workspace")
    save(prep.ROOT / "verified.json", state)
    monkeypatch.setattr(prep, "revision", lambda **kwargs: state["commit"])
    with pytest.raises(cr.Stop, match="dataset size"):
        cr.deploy("workspace")
    protect.assert_not_called()


def test_no_cloud_from_plan_or_missing_opt_in(payload, monkeypatch, capsys):
    import sys

    blocked = Mock(side_effect=AssertionError("No network expected"))
    monkeypatch.setattr(cr, "approved_workspace", blocked)
    monkeypatch.setattr(sys, "argv", ["verify", "plan", "--include-aws-free-plan"])
    cr.main()
    plan = json.loads(capsys.readouterr().out)
    assert plan["notebook_files"] == 16 and plan["data_files"] == 8
    assert plan["aws"] and not plan["scheduled"]
    monkeypatch.setattr(sys, "argv", ["verify", "deploy"])
    with pytest.raises(cr.Stop, match="Free Edition"):
        cr.main()
    blocked.assert_not_called()


def test_login_is_cli_only(monkeypatch, scratch):
    for key in list(os.environ):
        if key.startswith(("DATABRICKS_", "DBT_ENV_SECRET_", "ARM_", "AZURE_")):
            monkeypatch.delenv(key)
    monkeypatch.setattr(cr.Path, "home", lambda: scratch)
    with pytest.raises(cr.Stop, match="Sign in"):
        cr.approved_workspace()
    cfg = scratch / ".databrickscfg"
    host = "https://example.cloud.databricks.com"
    cfg.write_text(f"[RETAIL_FREE]\nhost={host}\ntoken=unused\n")
    with pytest.raises(cr.Stop, match="OAuth"):
        cr.approved_workspace()
    cfg.write_text(f"[RETAIL_FREE]\nhost={host}\n")
    w = fake_workspace()
    w.config.host = host
    init = Mock(return_value=w)
    monkeypatch.setattr(cr, "WorkspaceClient", init)
    assert cr.approved_workspace() == (w, host)
    init.assert_called_once_with(profile="RETAIL_FREE", auth_type="databricks-cli")
    w.config.host = "https://different.cloud.databricks.com"
    with pytest.raises(cr.Stop, match="differ"):
        cr.approved_workspace()
    monkeypatch.setenv("DATABRICKS_HOST", host)
    with pytest.raises(cr.Stop, match="clean shell"):
        cr.approved_workspace()
    assert os.environ["DATABRICKS_HOST"] == host


def test_statement_wait_and_failure(monkeypatch):
    w = fake_workspace()
    api = w.statement_execution
    pending = NS(status=NS(state=sql.StatementState.RUNNING), statement_id="test")
    ok = NS(
        status=NS(state=sql.StatementState.SUCCEEDED), manifest=None, result=NS(data_array=[["1"]])
    )
    api.execute_statement.return_value = pending
    api.get_statement.return_value = ok
    monkeypatch.setattr(cr.time, "sleep", lambda *_: None)
    assert cr.execute(w, "id", "select 1") == [["1"]]
    api.execute_statement.return_value = NS(status=NS(state=sql.StatementState.FAILED))
    with pytest.raises(cr.Stop, match="did not succeed"):
        cr.execute(w, "id", "select 1")


def test_commit_log_and_versions(payload, monkeypatch):
    state, _, prefix = payload
    rows = [
        [name, str(count), "4", "first"]
        for name, count in {**state["source_tables"], **state["lookup_rows"]}.items()
    ]

    def check(version):
        monkeypatch.setattr(
            cr,
            "execute",
            lambda _c, _wh, stmt: [[version]] if stmt.startswith("DESCRIBE") else rows,
        )
        return cr.commit_evidence(None, "id", "workspace", prefix)

    assert check("4") == rows
    with pytest.raises(cr.Stop, match="Delta"):
        check("5")
    rows.append(rows[-1])
    with pytest.raises(cr.Stop, match="duplicate"):
        check("4")


def test_explicit_dbt_isolated(monkeypatch, scratch, payload):
    _, batch, prefix = payload
    cfg = cr.options("workspace", prefix, batch)
    cfg.update(
        DATABRICKS_HOST="https://example.cloud.databricks.com",
        DATABRICKS_HTTP_PATH="/sql/1.0/warehouses/abcdef12",
    )
    monkeypatch.setenv("DBT_SCHEMA", "ambient")
    monkeypatch.setenv("AWS_PROFILE", "ambient")
    w = fake_workspace()
    headers = [{"Authorization": f"Bearer simulated-{n}"} for n in range(4)]
    w.config.authenticate.side_effect = headers
    calls = []

    def dbt(target, step, **kw):
        env = cr.warehouse.dbt_environment(target, connection=kw["connection"])
        assert env["DBT_SCHEMA"] == prefix and "DATABRICKS_TOKEN" not in env
        assert env["DBT_ENV_SECRET_DATABRICKS_TOKEN"] == f"simulated-{len(calls)}"
        assert "AWS_PROFILE" not in env
        calls.append(step)

    monkeypatch.setattr(cr.warehouse, "run_dbt", dbt)
    monkeypatch.setattr(cr, "dbt_counts", lambda _: cr.EXPECTED)
    cr.run_models(w, cfg, scratch / "dbt")
    assert calls == ["debug", "snapshot", "run", "test"]
    assert os.environ["DBT_SCHEMA"] == "ambient"
    with pytest.raises(ValueError, match="incomplete"):
        cr.warehouse.dbt_environment("databricks", connection={})
    with pytest.raises(ValueError, match="requires"):
        cr.warehouse.dbt_environment("local", connection={})


@pytest.mark.parametrize("replay_fails", [True, False])
def test_deployment_order_and_recovery(payload, monkeypatch, replay_fails, scratch):
    state, _, prefix = payload
    ops = []
    monkeypatch.setattr(cr, "inputs", lambda **kwargs: payload)
    client = fake_workspace()
    monkeypatch.setattr(
        cr, "approved_workspace", lambda: (client, "https://demo.cloud.databricks.com")
    )
    for method in ("ensure_schemas", "upload_code", "launch_data", "run_models"):
        monkeypatch.setattr(cr, method, lambda *args, step=method: ops.append(step))
    monkeypatch.setattr(cr, "ensure_job", lambda *_: 123)
    monkeypatch.setattr(cr, "trigger", Mock(side_effect=[101, 102, 101, 102]))
    rows = [
        [name, str(count), "4", "first"]
        for name, count in {**state["source_tables"], **state["lookup_rows"]}.items()
    ]
    monkeypatch.setattr(
        cr, "commit_evidence", Mock(side_effect=[rows, [] if replay_fails else rows, rows, rows])
    )
    monkeypatch.setattr(cr, "report_checks", lambda *_: {"groups": 432})
    receipt = scratch / "results" / "databricks-verified.json"
    if replay_fails:
        with pytest.raises(cr.Stop, match="another commit"):
            cr.deploy("workspace")
        assert "run_models" not in ops and not receipt.exists()
    cr.deploy("workspace")
    assert ops[-4:] == ["ensure_schemas", "upload_code", "launch_data", "run_models"]
    assert load(receipt)["source"] == state["commit"] and not load(receipt)["aws"]
    assert load(scratch / f"session-{prefix}.json")["first_run"] == 101
    client.warehouses.list.return_value[0].id = "abcd1234"
    with pytest.raises(cr.Stop, match="Target changed"):
        cr.deploy("workspace")


def test_login_command_discloses_the_plan_limit(monkeypatch, capsys):
    import sys

    client = fake_workspace()
    monkeypatch.setattr(
        cr, "approved_workspace", lambda: (client, "https://test.cloud.databricks.com")
    )
    monkeypatch.setattr(sys, "argv", ["verify", "check-login"])
    cr.main()
    result = json.loads(capsys.readouterr().out)
    assert result["billing_tier_verified_by_api"] is False
    client.jobs.create.assert_not_called()
    client.warehouses.create.assert_not_called()


def test_aws_guard_precedes_workspace_writes(payload, monkeypatch):
    client = fake_workspace()
    monkeypatch.setattr(
        cr, "approved_workspace", lambda: (client, "https://test.cloud.databricks.com")
    )
    monkeypatch.setattr(cr, "inputs", lambda **kwargs: payload)
    refuse = Mock(side_effect=cr.Stop("No active Free plan"))
    monkeypatch.setattr(aw, "live_lookup", refuse)
    with pytest.raises(cr.Stop, match="Free plan"):
        cr.deploy("workspace", use_s3=True)
    refuse.assert_called_once_with(payload[1], payload[0])
    client.schemas.create.assert_not_called()
    client.jobs.create.assert_not_called()
    client.workspace.upload.assert_not_called()
