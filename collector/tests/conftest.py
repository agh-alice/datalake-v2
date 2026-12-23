from __future__ import annotations

import os
import socket
import subprocess
import time
import types

import pytest
import rig
import world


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


def pytest_collection_modifyitems(items):
    items.sort(key=lambda item: "off_switch" in item.nodeid)  # stable: that one last, see below


@pytest.fixture(scope="session", autouse=True)
def two_collectors(request, image, key, tmp_path_factory):
    """The real collector, twice: as it is, and started by CollectorWithoutLoops. Its first loop begins after five minutes,
    so they start with the first test, and the test that looks at them (test_off_switch.py) comes last."""
    if not any("off_switch" in item.nodeid for item in request.session.items):
        yield None
        return
    work = tmp_path_factory.mktemp("collectors")
    postgres = rig.PostgresServer(work)
    postgres.start()
    jobs = world.make(50, time.time() - 7200, 1, (10, 20), troubles={})
    (work / "hosts").write_text(f"127.0.0.1 localhost {socket.gethostname()}\n")  # it wants to know its own address
    with postgres.database() as one, postgres.database() as other:
        both = types.SimpleNamespace(started=time.time(), jobs=len(jobs))
        for main, landing in (("SimpleClient", one), ("CollectorWithoutLoops", other)):
            landing.execute("INSERT INTO job_info (job_id, site, last_update) SELECT unnest(%s), 'Made-Up', now() - interval '20 min'", ([j.id for j in jobs],))
            stub = rig.Stub(image, key, jobs, work, main)
            config = work / f"{main}.properties"
            config.write_text(
                "lia.Monitor.LUSs = localhost\nlia.Monitor.group = alice\nlia.Monitor.JiniClient.Store.predicates=\nlia.Monitor.memory_store_only=false\n"
                f"lia.Monitor.jdbcDriverString = org.postgresql.Driver\nlia.Monitor.ServerName = 127.0.0.1\nlia.Monitor.DatabasePort = {postgres.port}\n"
                f"lia.Monitor.DatabaseName = {landing.name}\nlia.Monitor.UserName = mon_user\nlia.Monitor.Pass = unused\n"
            )
            options = [
                "-Xmx512m", f"-DapiService=127.0.0.1:{stub.port}", f"-Dlia.Monitor.ConfigURL=file:{config}", "-Dalien.jobs.Trace.url=", "-Dsites=*",
                f"-Djava.security.policy={image.app}/conf/policy.all", f"-Djdk.net.hosts.file={work / 'hosts'}", "-Djava.net.preferIPv4Stack=true", *key.options,
            ]  # fmt: skip
            log = work / f"{main}.out"
            with log.open("w") as out:
                process = image.java(main, options=options, env={**os.environ, **key.env}, stdin=subprocess.PIPE, stdout=out, stderr=out, text=True)
            process.stdin.write(rig.PASSPHRASE + "\n")
            process.stdin.close()
            setattr(both, main, types.SimpleNamespace(process=process, stub=stub, log=log))
        yield both
        for main in ("SimpleClient", "CollectorWithoutLoops"):
            getattr(both, main).process.kill()
            getattr(both, main).process.wait()
            getattr(both, main).stub.stop()
    postgres.stop()
