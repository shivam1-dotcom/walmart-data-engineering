"""A fresh local database for each opted-in integration test module."""

import os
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
    # An explicit CI-only port always points at a disposable loopback service.
    if port := os.getenv("RETAIL_TEST_PG_PORT"):
        admin_role = app_role = "postgres"
        password = app_password = os.environ["RETAIL_TEST_PG_PASSWORD"]
        if not password or not 1 <= int(port) <= 65535:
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
            yield dict(
                **params,
                user=app_role,
                dbname=name,
                password=app_password,
            )
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


@pytest.fixture
def scratch():
    root = local.ROOT / ".local"
    root.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix="test-", dir=root) as temp:
        yield Path(temp)
