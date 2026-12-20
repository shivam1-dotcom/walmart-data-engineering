"""A fresh local database for each opted-in integration test module."""

from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from scripts import local_postgres as local


@pytest.fixture(scope="module")
def isolated_database():
    """Never read DATABASE_URL or connect to the user's retail database."""
    name = f"walmart_test_{uuid4().hex}"
    params = {"host": local.HOST, "port": local.PORT, "connect_timeout": 5}
    password = (local.RUNTIME / "admin.pass").read_text("ascii").strip()
    with psycopg.connect(
        **params, user=local.ADMIN, password=password, dbname="postgres", autocommit=True
    ) as admin:
        admin.execute(
            sql.SQL("CREATE DATABASE {} OWNER {}").format(
                sql.Identifier(name), sql.Identifier(local.APP)
            )
        )
        try:
            yield dict(
                **params,
                user=local.APP,
                dbname=name,
                password=(local.RUNTIME / "app.pass").read_text("ascii").strip(),
            )
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


@pytest.fixture
def scratch():
    root = local.ROOT / ".local"
    root.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix="test-", dir=root) as temp:
        yield Path(temp)
