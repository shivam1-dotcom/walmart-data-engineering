"""Test setup and cleanup boundaries with temporary files and no actual service changes."""

import hashlib
import io
import sys
from subprocess import CalledProcessError
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock
from urllib.error import HTTPError, URLError
from zipfile import ZipFile

import pytest
from dotenv import dotenv_values

from databricks_notebooks.shared import local_spark
from scripts import demo, prepare_airflow
from scripts import local_postgres as pg


@pytest.fixture
def cluster(scratch, monkeypatch):
    root = scratch / "postgres"
    root.mkdir()
    tools = scratch / "tools"
    for attr, path in {
        "ROOT": scratch,
        "TOOLS": tools,
        "BIN": tools / "server" / "pgsql" / "bin",
        "RUNTIME": root,
        "DATA": root / "data",
        "ENV": scratch / ".env",
    }.items():
        monkeypatch.setattr(pg, attr, path)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    (scratch / ".env.example").write_text("DATABASE_URL=\n", encoding="utf8")
    return root


def test_bundled_archive_download_and_checksum(cluster, monkeypatch):
    archive = io.BytesIO()
    with ZipFile(archive, "w") as content:
        content.writestr("pgsql/bin/initdb.exe", b"test")
        content.writestr("pgsql/docs/ignored", b"unnecessary")
    payload = archive.getvalue()
    monkeypatch.setattr(pg, "urlopen", Mock(return_value=io.BytesIO(payload)))
    with pytest.raises(SystemExit, match="Checksum"):
        pg.install()
    assert not pg.BIN.exists()
    monkeypatch.setattr(pg, "SHA256", hashlib.sha256(payload).hexdigest())
    pg.install()
    assert (pg.BIN / "initdb.exe").read_bytes() == b"test"
    assert not (pg.BIN.parent / "docs").exists()
    pg.urlopen.assert_called_once()


def test_maven_download_rejects_unverified_contents(monkeypatch, scratch):
    payload = b"jar fixture"
    monkeypatch.setattr(local_spark, "ROOT", scratch)
    monkeypatch.setattr(
        local_spark, "JARS", {"sample/demo.jar": hashlib.sha256(payload).hexdigest()}
    )
    monkeypatch.setattr(
        local_spark, "urlopen", Mock(side_effect=[io.BytesIO(b"invalid"), io.BytesIO(payload)])
    )
    with pytest.raises(ValueError, match="Checksum"):
        local_spark.jars()
    (jar,) = local_spark.jars()
    assert jar.read_bytes() == payload
    jar.write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="Unexpected local"):
        local_spark.jars()
    assert local_spark.urlopen.call_count == 2


def test_password_stable_for_an_existing_cluster(cluster):
    value = pg.credential("app.pass")
    assert value == pg.credential("app.pass")
    assert value != pg.credential("admin.pass")
    (cluster / "app.pass").write_text("", encoding="ascii")
    with pytest.raises(SystemExit, match="Invalid local credential"):
        pg.credential("app.pass")


def test_provision_preserves_existing_database_and_no_password_output(monkeypatch, cluster, capsys):
    server = MagicMock()
    connection = server.return_value.__enter__.return_value
    connection.execute.return_value.fetchone.side_effect = [None, None, ["18"], [1], [1], ["18"]]
    monkeypatch.setattr(pg.psycopg, "connect", server)
    pg.provision()
    url = dotenv_values(pg.ENV, interpolate=False)["DATABASE_URL"]
    assert url.endswith(f"@{pg.HOST}:{pg.PORT}/{pg.DATABASE}")
    assert pg.credential("app.pass") in url
    pg.ENV.write_text("DATABASE_URL=preserve-me\n", encoding="utf8")
    pg.provision()
    assert dotenv_values(pg.ENV)["DATABASE_URL"] == "preserve-me"
    output = capsys.readouterr().out
    assert "preserved" in output
    assert pg.credential("app.pass") not in output
    assert pg.credential("admin.pass") not in output
    assert connection.execute.call_count == 8


def test_start_status_stop_and_unhealthy_cluster(cluster, monkeypatch):
    fake = Mock()
    monkeypatch.setattr(pg, "install", Mock())
    monkeypatch.setattr(pg, "provision", Mock())
    monkeypatch.setattr(pg, "sys", SimpleNamespace(platform="win32"))
    monkeypatch.setattr(pg, "subprocess", SimpleNamespace(run=fake))

    def command(cmd):
        monkeypatch.setattr(sys, "argv", ["postgres", cmd])
        pg.main()

    with pytest.raises(SystemExit, match="no local"):
        command("stop")

    def simulate(argv, **kwargs):
        if argv[0].endswith("initdb.exe"):
            assert "--auth=scram-sha-256" in argv
            pg.DATA.mkdir()
            (pg.DATA / "PG_VERSION").write_text("18")
        return SimpleNamespace(returncode=3 if "status" in argv else 0)

    fake.side_effect = simulate
    command("start")
    assert len(fake.call_args_list) == 3
    assert "start" in fake.call_args.args[0]
    assert "listen_addresses = '127.0.0.1'" in (pg.DATA / "postgresql.conf").read_text()
    pg.provision.assert_called_once()
    with pytest.raises(SystemExit) as status:
        command("status")
    assert status.value.code == 3
    command("stop")
    assert "fast" in fake.call_args.args[0]
    fake.side_effect = None
    fake.return_value = SimpleNamespace(returncode=4)
    with pytest.raises(SystemExit, match="Could not inspect"):
        command("start")
    pg.provision.assert_called_once()


@pytest.mark.parametrize("fail", [False, True])
def test_demo_is_local_and_fail_fast(monkeypatch, cluster, fail):
    monkeypatch.setenv("DATABASE_URL", "unrelated")
    monkeypatch.setattr(pg, "start", Mock())
    pg.credential("app.pass")
    monkeypatch.setattr(sys, "argv", ["demo", "--check-spark-sql"])
    monkeypatch.setattr(demo, "sys", SimpleNamespace(platform="win32", executable=sys.executable))
    execute = Mock()
    monkeypatch.setattr(demo, "subprocess", SimpleNamespace(run=execute))
    if fail:
        execute.side_effect = [None, CalledProcessError(1, "seed")]
        with pytest.raises(CalledProcessError):
            demo.main()
        assert execute.call_count == 2
    else:
        demo.main()
        assert [call.args[0][2] for call in execute.call_args_list] == [
            "sql_source",
            "sql_source",
            "sql_source",
            "databricks_notebooks",
            "databricks_notebooks",
            "scripts.warehouse",
            "scripts.check_spark_sql",
            "scripts.report",
        ]
    for call in execute.call_args_list:
        assert call.kwargs["check"]
        assert f"@{pg.HOST}:{pg.PORT}/" in call.kwargs["env"]["DATABASE_URL"]


@pytest.mark.parametrize("invalid", ["duplicate", "weak", "malformed", "fernet", "same"])
def test_preparation_will_not_overwrite_broken_credentials(scratch, invalid):
    folder = scratch / "airflow" / "include"
    folder.mkdir(parents=True)
    (folder / "runtime.env.example").write_text("DATABRICKS_TOKEN=\n")
    prepare_airflow.prepare(scratch)
    settings = scratch / ".local" / "airflow.env"
    keys = settings.read_text().splitlines()
    if invalid == "duplicate":
        keys.append(keys[0])
    elif invalid == "weak":
        keys[0] = keys[0].split("=")[0] + "=short"
    elif invalid == "malformed":
        keys.append("invalid")
    elif invalid == "same":
        keys[1] = keys[1].split("=")[0] + "=" + keys[2].split("=")[1]
    else:
        keys[-1] = "AIRFLOW_FERNET_KEY=missing"
    data = "# keep me\n\n" + "\n".join(keys)
    settings.write_text(data)
    with pytest.raises(ValueError) as failure:
        prepare_airflow.prepare(scratch)
    assert settings.read_text() == data
    secrets = [key.partition("=")[2] for key in keys if len(key.partition("=")[2]) >= 32]
    assert secrets and all(secret not in str(failure.value) for secret in secrets)


@pytest.mark.parametrize(
    "fault",
    [
        TimeoutError(),
        URLError("redact-me"),
        HTTPError("https://example.invalid", 429, "redact-me", {}, None),
    ],
)
def test_spark_artifact_retry_is_bounded_and_verified(monkeypatch, scratch, capsys, fault):
    payload = b"verified bytes"
    monkeypatch.setattr(local_spark, "ROOT", scratch)
    monkeypatch.setattr(
        local_spark, "JARS", {"sample/demo.jar": hashlib.sha256(payload).hexdigest()}
    )
    sender = Mock(side_effect=[fault, io.BytesIO(payload)])
    wait = Mock()
    monkeypatch.setattr(local_spark, "urlopen", sender)
    monkeypatch.setattr(local_spark, "sleep", wait)
    (path,) = local_spark.jars()
    assert path.read_bytes() == payload
    assert local_spark.jars() == [path] and sender.call_count == 2
    assert [c.args[0] for c in sender.call_args_list] == [
        host + "/sample/demo.jar" for host in local_spark.REPOSITORIES
    ]
    wait.assert_called_once_with(2)
    logged = capsys.readouterr().err
    assert "redact-me" not in logged and '"status":"retry"' in logged
    if isinstance(fault, HTTPError):
        assert "HTTP_429" in logged


def test_spark_artifact_retry_never_caches_partial_or_unverified_data(monkeypatch, scratch, capsys):
    monkeypatch.setattr(local_spark, "ROOT", scratch)
    monkeypatch.setattr(
        local_spark, "JARS", {"sample/demo.jar": hashlib.sha256(b"good").hexdigest()}
    )
    sender = Mock(side_effect=URLError("redact-me"))
    wait = Mock()
    monkeypatch.setattr(local_spark, "urlopen", sender)
    monkeypatch.setattr(local_spark, "sleep", wait)
    with pytest.raises(RuntimeError, match="three attempts"):
        local_spark.jars()
    assert sender.call_count == 3
    assert [c.args[0] for c in wait.call_args_list] == [2, 4]
    logged = capsys.readouterr().err
    assert "redact-me" not in logged and '"status":"failed"' in logged
    sender.side_effect = [ConnectionError(), io.BytesIO(b"unverified")]
    with pytest.raises(ValueError, match="Checksum mismatch"):
        local_spark.jars()
    assert sender.call_count == 5
    assert not (scratch / ".tools" / "spark-jars" / "demo.jar").exists()
