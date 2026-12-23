"""What must not happen when something is wrong from the start."""

from __future__ import annotations

import socket
import threading
import time

import pytest
import rig
import world


@pytest.fixture()
def some_jobs(landing):
    jobs = world.make(60, time.time() - 3600, 1, (10, 20), troubles={})
    landing.execute("INSERT INTO job_info (job_id, site, last_update) SELECT unnest(%s), 'Made-Up', now() - interval '20 min'", ([j.id for j in jobs],))
    return jobs


def complete(landing) -> int:
    return landing.rows("SELECT count(*) FROM job_info WHERE jdl_set AND trace_set AND status IS NOT NULL")[0][0]


def test_with_a_limit_of_0_it_only_looks(image, key, landing, some_jobs, tmp_path):
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    for name, rate, connections in (("no-rate", 0, 4), ("no-connections", 10, 0)):
        fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, name, rate, connections, 30)
        rig.wait_for(lambda: fetcher.log.exists() and "at most" in fetcher.log.read_text(), 20)
        time.sleep(3)
        metrics = fetcher.metrics()
        assert metrics['job_details_jobs_waiting{kind="jdl",backlog="true"}'] == 60
        assert metrics['job_details_jobs_waiting{kind="status",backlog="true"}'] == 60
        fetcher.kill()
    assert not stub.requests()


def test_the_stop_file_stops_it_at_once_and_it_goes_on_afterwards(image, key, landing, some_jobs, tmp_path):
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 20, 4, 30)
    rig.wait_for(lambda: len(stub.requests()) > 20, 30)
    (fetcher.state / "stop").touch()
    time.sleep(0.5)
    asked = len(stub.requests())
    time.sleep(3)
    assert len(stub.requests()) == asked
    assert fetcher.metrics()["job_details_allowed_requests_per_second"] == 0
    (fetcher.state / "stop").unlink()
    rig.wait_for(lambda: complete(landing) == 60, 60)
    fetcher.kill()


def test_a_server_that_takes_questions_and_never_answers(image, key, landing, some_jobs, tmp_path):
    """The library's own client would wait for 15 minutes; this gives up after one, and carries on when it is over."""
    faster = 60
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    stub.tell("hang yes")
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, faster)
    rig.wait_for(lambda: "Read timed out" in fetcher.log.read_text(), 30)
    time.sleep(8)
    asked = [r for r in stub.requests() if r.kind != "connect"]
    assert len(asked) <= 4 * 12, "each connection asks once per answer time at most"
    stub.tell("hang no")
    stub.tell("drop")
    rig.wait_for(lambda: complete(landing) == 60, 90)
    fetcher.kill()


def test_a_server_that_hangs_up_on_every_question(image, key, landing, some_jobs, tmp_path):
    """Opening a connection costs the server more than a request. If none of them is of any use, they get rare."""
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    stub.tell("breaks 1")
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 8, 10)
    rig.wait_for(stub.requests, 30)
    time.sleep(10)  # 100 seconds in fast motion: waits of 1, 2, 4, 8, 16, 32 seconds
    opened = [r for r in stub.requests() if r.kind == "connect"]
    assert 4 <= len(opened) <= 8 + 8, "eight connections at first, then hardly any"
    stub.tell("breaks 0")
    rig.wait_for(lambda: complete(landing) == 60, 120)
    fetcher.kill()


def test_nothing_is_asked_while_cern_does_not_say_who_we_are(image, landing, some_jobs, tmp_path):
    """The library looks up the user of an ordinary certificate in CERN's LDAP, again for every request until it knows."""
    ordinary = rig.Key(tmp_path / "ordinary", "/DC=example/CN=Nobody")
    lookups = []
    ldap = socket.create_server(("127.0.0.1", 0))

    def refuse():
        while True:
            connection, _ = ldap.accept()
            lookups.append(time.time())
            connection.close()

    threading.Thread(target=refuse, daemon=True).start()
    stub = rig.Stub(image, ordinary, some_jobs, tmp_path)
    options = [f"-Dldap_server=127.0.0.1:{ldap.getsockname()[1]}"]
    fetcher = rig.Fetcher(image, ordinary, stub.port, landing, tmp_path, "fetcher", 100, 8, 10, options)
    rig.wait_for(lambda: lookups, 30)
    time.sleep(10)  # 100 seconds in fast motion: waits of 1, 2, 4, 8, 16, 32 seconds, whichever connection tries
    fetcher.kill()
    assert not stub.requests()
    assert 4 <= len(lookups) <= 8, lookups


def test_the_guard_would_have_noticed(image, landing, some_jobs, tmp_path):
    """The check in test_rows.py that nobody else is contacted works: here the library is left to its own devices."""
    ordinary = rig.Key(tmp_path / "ordinary", "/DC=example/CN=Nobody")
    guard = tmp_path / "guard.log"
    fetcher = rig.Fetcher(image, ordinary, 1, landing, tmp_path, "fetcher", 100, 1, 10, ["-Djava.security.manager=Guard", f"-Dguard.log={guard}"])
    rig.wait_for(guard.exists, 30)
    assert "cern.ch" in guard.read_text()
    fetcher.kill()
