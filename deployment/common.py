"""Private work directories, source provenance and disposable loopback databases."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from uuid import uuid4

import psycopg
from psycopg import sql

from scripts import local_postgres as local

SOURCE = local.ROOT
ROOT = SOURCE / ".local" / "verification"
RESULTS = ROOT / "results"
FIXTURE = "v0.1.0"
BATCH_PATTERN = r"retail_010_[a-f0-9]{10}"
EXPECTED = {"snapshot": 2, "run": 13, "test": 125}


class Stop(RuntimeError):
    """A safe operator-facing error that never includes a credential or raw API response."""


def require(ok: object, message: str) -> None:
    if not ok:
        raise Stop(message)


def save(path: Path, data: dict[str, Any]) -> None:
    """Only expose complete state after a successful local write."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        json.dump(data, handle, indent=2, default=str)
        handle.write("\n")
    Path(handle.name).replace(path)


def load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text("utf-8"))


def git(*args: str) -> str:
    exe = shutil.which("git")
    if not exe:
        raise Stop("Run verification from a Git checkout with Git on PATH.")
    return subprocess.check_output(  # noqa: S603 - fixed subcommands, no shell
        [exe, *args], cwd=SOURCE, text=True
    ).strip()


def revision(*, clean: bool = False) -> str:
    """Record HEAD for local diagnostics. Refuse changed deployment inputs for live use."""
    if clean:
        require(
            not git(
                "status",
                "--porcelain",
                "--untracked-files=all",
                "--",
                "deployment",
                "scripts",
                "sql_source",
                "databricks_notebooks",
                "databricks.yml",
                "data/lookups",
                "dbt_walmart",
                "dashboard",
                "pyproject.toml",
                "uv.lock",
            ),
            "Review and commit all deployment inputs before any live run.",
        )
    return git("rev-parse", "HEAD")


@contextmanager
def isolated_database() -> Iterator[dict[str, Any]]:
    """Create and remove only our random database. Never read an application database URL."""
    name = f"retail_verify_{uuid4().hex}"
    if port := os.getenv("RETAIL_TEST_PG_PORT"):
        admin_role = app_role = "postgres"
        password = app_password = os.environ.get("RETAIL_TEST_PG_PASSWORD", "")
        if not password or not port.isdigit() or not 1 <= int(port) <= 65535:
            raise ValueError("Invalid isolated test service configuration")
    else:
        port = local.PORT
        admin_role, app_role = local.ADMIN, local.APP
        password = (local.RUNTIME / "admin.pass").read_text("ascii").strip()
        app_password = (local.RUNTIME / "app.pass").read_text("ascii").strip()
    params = {"host": local.HOST, "port": int(port), "connect_timeout": 5}
    with psycopg.connect(
        **params, user=admin_role, password=password, dbname="postgres", autocommit=True
    ) as admin:
        admin.execute(
            sql.SQL("CREATE DATABASE {} OWNER {}").format(
                sql.Identifier(name), sql.Identifier(app_role)
            )
        )
        try:
            yield dict(**params, user=app_role, dbname=name, password=app_password)
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))
