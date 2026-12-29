"""Shared fixtures: a real PostgreSQL and a local lake for the pipeline tests.

The environment variables are set before anything imports dlt, which reads them
when it is first imported: a private data directory (never the developer's
`~/.dlt`) and no telemetry.
"""

from __future__ import annotations

import atexit
import os
import shutil
import tempfile

os.environ["DLT_DATA_DIR"] = tempfile.mkdtemp(prefix="alice-ingest-dlt-")
atexit.register(shutil.rmtree, os.environ["DLT_DATA_DIR"], ignore_errors=True)
os.environ.setdefault("RUNTIME__DLTHUB_TELEMETRY", "false")

import pytest

import local_stack


@pytest.fixture(autouse=True)
def strict_numbers(monkeypatch):
    """A name of a number that is not in the list is an error here, and a line in production (runs.py)."""
    from alice_ingest import runs

    monkeypatch.setattr(runs, "STRICT", True)


@pytest.fixture(scope="session")
def postgres(tmp_path_factory):
    """One server for the whole test session. A missing PostgreSQL is an ERROR,
    never a skip: these are the tests that would have caught the bugs the
    mocked ones could not."""
    server = local_stack.PostgresServer(tmp_path_factory.mktemp("pg"))
    server.start()
    yield server
    server.stop()


@pytest.fixture
def landing(postgres):
    """A fresh, empty landing database with the collector's real tables."""
    with postgres.database() as db:
        yield db


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """The real pipeline pointed at files plus SQLite instead of S3 plus
    Lakekeeper. Everything between the two ends is production code."""
    stack = local_stack.LocalLake(tmp_path / "lake")
    stack.install(monkeypatch.setattr)
    stack.fresh_pod()
    return stack
