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


@pytest.mark.parametrize("rate, connections", [("500 ", 4), ("121", 4), ("1e2", 4), ("-1", 4), ("50d", 4), ("50", "20 "), ("50", 9), ("50", 2.5)])
def test_a_limit_above_what_cern_was_told_or_not_a_plain_number_stops_it(image, key, landing, some_jobs, tmp_path, rate, connections):
    """The chart checks, too, but reads some texts as 0 that Java reads as a number: "500 " passed it once."""
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", rate, connections, 30)
    assert fetcher.process.wait(20) != 0
    assert not stub.requests()


def test_with_a_limit_of_0_it_only_looks(image, key, landing, some_jobs, tmp_path):
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    for name, rate, connections in (("no-rate", 0, 4), ("no-connections", 10, 0)):
        fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, name, rate, connections, 30)
        rig.wait_for(lambda: "at most" in fetcher.log.read_text(), 20)
        metrics = rig.wait_for(lambda: (m := fetcher.metrics()).get('job_details_jobs_waiting{kind="jdl",backlog="true"}') and m, 20)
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
    rig.wait_for(lambda: "hung up" in fetcher.log.read_text(), 30)
    time.sleep(8)
    asked = [r for r in stub.requests() if r.kind != "connect"]
    assert len(asked) <= 4 * 12, "each connection asks once per answer time at most"
    time.sleep(4)
    assert fetcher.page("healthz") == "true", "after more than ten minutes; restarting it would not help"
    stub.tell("hang no")
    stub.tell("drop")
    rig.wait_for(lambda: complete(landing) == 60, 90)
    fetcher.kill()


def test_answers_that_come_a_byte_at_a_time(image, key, landing, some_jobs, tmp_path):
    """Java's timeout starts again with every byte. Such an answer would hold its connection for ever."""
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: len(stub.requests()) > 20, 30)
    stub.tell("drip yes")
    time.sleep(6)
    stub.tell("drip no")
    rig.wait_for(lambda: complete(landing) == 60, 60)
    fetcher.kill()


def test_a_handshake_that_comes_a_byte_at_a_time(image, key, landing, some_jobs, tmp_path):
    came, gone = [], []
    server = socket.create_server(("127.0.0.1", 0))

    def drip():
        while True:
            connection, _ = server.accept()
            came.append(time.time())
            try:
                connection.sendall(b"\x16\x03\x03\x40\x00")  # the beginning of 16 KB of handshake
                while True:
                    connection.sendall(b"\0")
                    time.sleep(0.1)
            except OSError:
                gone.append(time.time())

    threading.Thread(target=drip, daemon=True).start()
    fetcher = rig.Fetcher(image, key, server.getsockname()[1], landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: len(gone) >= 3, 40)
    assert all(2 <= g - c < 4 for c, g in zip(came, gone)), "20 seconds, ten times faster"
    fetcher.kill()


def test_when_most_answers_are_errors_it_slows_down_and_stays_slow(image, key, landing, some_jobs, tmp_path):
    """Also when they are about the same few jobs again and again."""
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    stub.tell("errors 0.9")
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: "slowing down" in fetcher.log.read_text(), 30)
    seen = []
    for _ in range(20):
        time.sleep(0.5)  # a window of the brake
        seen.append(fetcher.metrics()["job_details_allowed_requests_per_second"])
    assert max(seen) <= 25, "it began at a quarter of the limit, and nothing has been any better since"
    fetcher.kill()


@pytest.mark.parametrize("answer", ["nobody", "nolist"])
def test_a_list_of_jobs_with_none_of_ours_or_no_list(image, key, landing, some_jobs, tmp_path, answer):
    """Whether GetPS works for us only CERN can show. If it does not, that has to be seen, and jobs still get their trace."""
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    stub.tell(f"{answer} yes")
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: landing.rows("SELECT count(*) FROM trace")[0][0] == 60, 120)
    metrics = fetcher.metrics()
    fetcher.kill()
    assert sum(r.kind == "GetPS" for r in stub.requests()) <= 8, "five tries, and not in parts: no single job can be the reason"
    assert "CERN lists none of these jobs" in fetcher.log.read_text()
    assert metrics['job_details_requests_total{kind="status",result="in_vain"}'] > 0
    assert metrics['job_details_status_jobs_total{listed="true"}'] == 0 and metrics['job_details_status_jobs_total{listed="false"}'] >= 60


def test_a_job_nobody_has_asked_about_is_not_written(image, key, landing, some_jobs, tmp_path):
    landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (1, 'Made-Up', now() - interval '3 days')")
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    stub.tell("stranger 1")
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: complete(landing) == 60, 60)
    fetcher.kill()
    assert landing.rows("SELECT status FROM job_info WHERE job_id = 1") == [(None,)]


def test_a_submit_time_of_0_or_less_replaces_none(image, key, landing, some_jobs, tmp_path):
    known, unknown = [[j.id for j in some_jobs[at : at + 2]] for at in (0, 2)]  # each time 0 for one and -1 for the other
    landing.execute("UPDATE job_info SET job_submit_timestamp = 1234567890 WHERE job_id = ANY(%s)", (known,))
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    stub.tell("undated yes")
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: complete(landing) == 60, 60)
    fetcher.kill()
    times = dict(landing.rows("SELECT job_id, job_submit_timestamp FROM job_info"))
    assert {times[j] for j in known} == {1234567890}
    assert {times[j] for j in unknown} == {0}, "where there is none, like the collector"


def test_one_huge_trace_does_not_end_it(image, key, landing, some_jobs, tmp_path):
    """There is not enough memory for it. The job is given up, and everybody else gets their details."""
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    stub.tell(f"huge {some_jobs[30].id}")
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60, ["-Xmx60m"])
    rig.wait_for(lambda: complete(landing) == 59, 60)
    rig.wait_for(lambda: "OutOfMemoryError" in fetcher.log.read_text(), 20)
    assert fetcher.process.poll() is None
    fetcher.kill()


def test_a_memory_that_stays_full_ends_it(image, key, landing, some_jobs, tmp_path):
    """A new start helps, and is seen. To go on would look like many jobs without details."""
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    stub.tell("huge 0")
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60, ["-Xmx60m"])
    assert fetcher.process.wait(60) != 0
    assert "OutOfMemoryError" in fetcher.log.read_text()


def test_an_image_that_does_not_fit_ends_it(image, key, landing, some_jobs, tmp_path):
    """With another Trace than ours expects, every job would be given up, one after the other, by a program that looks well."""
    (tmp_path / "Trace.java").write_text("public class Trace { public Trace(long job) { } }")
    other = image.compile(tmp_path, tmp_path / "other", image.collector)
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60, first=other)
    assert fetcher.process.wait(60) != 0
    assert "NoSuchMethodError" in fetcher.log.read_text()


def test_a_look_that_always_fails_does_not_stop_the_others(image, key, landing, some_jobs, tmp_path):
    """The third one is made to run into the time limit for statements, by a policy that recognizes it."""
    landing.execute("""
        CREATE FUNCTION trip() RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN
          IF current_query() LIKE 'SELECT%trace_set IS TRUE%' THEN RAISE query_canceled USING MESSAGE = 'made up'; END IF;
          RETURN true;
        END $$;
        INSERT INTO job_info (job_id, site, jdl_set, trace_set, status, last_update) VALUES (1, 'x', true, true, 'ERROR_E', now() - interval '20 min');
        ALTER TABLE job_info ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
        CREATE POLICY slow ON job_info USING (trip());
    """)
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: complete(landing) == 61, 60)
    # It is to be read every half hour, but one that fails is tried again soon, so that the alert has something to count.
    rig.wait_for(lambda: fetcher.metrics()["job_details_looks_failed_total"] >= 6, 10)
    fetcher.kill()


def test_without_room_for_traces_it_ends_and_blames_nobody(image, key, landing, some_jobs, tmp_path):
    """The next start begins with an empty directory. To go on would look like CERN failing, and cost the jobs their tries."""
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: (fetcher.state / "traces/compact.sh").exists(), 20)
    (fetcher.state / "traces").chmod(0o500)
    assert fetcher.process.wait(60) != 0
    (fetcher.state / "traces").chmod(0o700)
    log = fetcher.log.read_text()
    assert "ending" in log and "slowing down" not in log and "trace of" not in log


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


def test_it_is_well_while_the_database_is_away(image, key, server, landing, some_jobs, tmp_path):
    stub = rig.Stub(image, key, some_jobs, tmp_path)
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 100, 4, 60)
    rig.wait_for(lambda: len(stub.requests()) > 20, 30)
    landing.close()
    server.stop()
    time.sleep(13)
    asked = len(stub.requests())
    assert fetcher.page("healthz") == "true", "after more than ten minutes; restarting it would not help"
    assert fetcher.metrics()["job_details_connections"] == 0, "it has hung up"
    server._serve()
    rig.wait_for(lambda: complete(landing) == 60, 60)
    fetcher.kill()
    assert stub.requests()[asked - 1].at < stub.requests()[asked].at - 8, "nothing was asked meanwhile"


def test_the_guard_would_have_noticed(image, landing, some_jobs, tmp_path):
    """The check in test_rows.py that nobody else is contacted works: here the library is left to its own devices."""
    ordinary = rig.Key(tmp_path / "ordinary", "/DC=example/CN=Nobody")
    guard = tmp_path / "guard.log"
    fetcher = rig.Fetcher(image, ordinary, 1, landing, tmp_path, "fetcher", 100, 1, 10, ["-Djava.security.manager=Guard", f"-Dguard.log={guard}"])
    rig.wait_for(lambda: guard.exists() and "cern.ch" in guard.read_text(), 30)  # it is there before anything is in it
    fetcher.kill()
