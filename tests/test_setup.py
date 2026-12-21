"""Local checks for a fresh checkout. No service connections or credentials required."""

import shutil
import subprocess
import sys
from importlib import import_module
from importlib.metadata import version
from pathlib import Path

import pytest
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]


def test_python_environment():
    assert sys.prefix != sys.base_prefix
    assert sys.version_info[:2] == (3, 13)


@pytest.mark.parametrize("module", ["boto3", "databricks.sdk", "faker", "psycopg"])
def test_client_imports(module):
    import_module(module)


def test_dbt_databricks_adapter():
    from dbt.adapters.databricks import Plugin

    assert Plugin.adapter.type() == "databricks"
    assert version("dbt-core").startswith("1.")


def test_secret_placeholders_are_empty():
    template = dotenv_values(ROOT / ".env.example", interpolate=False)
    for key in ("DATABASE_URL", "DATABRICKS_TOKEN", "DATABRICKS_HOST", "S3_BUCKET"):
        assert template[key] == ""
    assert "AWS_SECRET_ACCESS_KEY" not in template


def test_local_files_are_ignored():
    if not (ROOT / ".git").exists():
        pytest.skip("Run in a Git checkout to verify ignore rules.")
    git = shutil.which("git")
    assert git
    private = {
        ".env",
        ".env.local",
        ".tools/bootstrap/pyvenv.cfg",
        ".local/postgres/admin.pass",
        ".local/postgres/data/PG_VERSION",
        ".venv/pyvenv.cfg",
        "dbt_walmart/profiles.yml",
        "dbt_walmart/target/manifest.json",
        "data/generated/customers.csv",
        "data/landing/orders.csv",
        "airflow/logs/example.log",
        "airflow/.env",
        "sample.pass",
        "local.env.testing",
        "data/private/real.csv",
        "examples/imported/customers.csv",
        "junit.xml",
    }
    public = {
        ".env.example",
        "data/lookups/states.csv",
        "uv.lock",
        "airflow/include/runtime.env.example",
        "examples/corner-market/csv/customers.csv",
    }
    result = subprocess.run(  # noqa: S603 - fixed command and test paths
        [git, "check-ignore", "--no-index", "--", *sorted(private | public)],
        text=True,
        capture_output=True,
        check=True,
        cwd=ROOT,
    )
    assert set(result.stdout.splitlines()) == private
