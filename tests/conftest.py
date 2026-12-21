"""A fresh local database for each opted-in integration test module."""

from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from deployment.common import isolated_database as create_database
from scripts import local_postgres as local


@pytest.fixture(scope="module")
def isolated_database():
    with create_database() as params:
        yield params


@pytest.fixture
def scratch():
    root = local.ROOT / ".local"
    root.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix="test-", dir=root) as temp:
        yield Path(temp)
