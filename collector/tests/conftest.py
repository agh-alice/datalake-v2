from __future__ import annotations

import os

import pytest
import rig


def pytest_configure(config):
    # Nothing here may ever reach CERN, whatever a test or the library tries.
    if not rig.out_of_reach():
        pytest.exit("these tests run only where there is no way out to the network: collector/tests/run.sh", returncode=2)
    if "COLLECTOR_ROOT" not in os.environ:
        pytest.exit("COLLECTOR_ROOT is not set: collector/tests/run.sh", returncode=2)


@pytest.fixture(scope="session")
def image(tmp_path_factory):
    return rig.Image(tmp_path_factory.mktemp("classes"))


@pytest.fixture(scope="session")
def key(tmp_path_factory):
    return rig.Key(tmp_path_factory.mktemp("key"))


@pytest.fixture()
def server(tmp_path):
    postgres = rig.PostgresServer(tmp_path)
    postgres.start()
    yield postgres
    postgres.stop()


@pytest.fixture()
def landing(server):
    """The collector's tables with our indexes."""
    with server.database() as db:
        rig.psql(db, rig.INDEXES)
        yield db
