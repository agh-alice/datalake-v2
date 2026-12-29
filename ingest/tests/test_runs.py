"""The logbook (runs.py): one row in `pipeline_runs` for each step and try, also for one that was killed, and
never at the cost of the step it is about."""

from __future__ import annotations

import contextlib
import logging
import os
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal

import psycopg2
import pytest

from alice_ingest import pipeline, runs, views

WORKFLOW = "ingest-nightly-1798509600"


def env(landing, **more) -> dict:
    return {
        "PG_URL": landing.url,
        "HOSTNAME": "ingest-nightly-1798509600-run-nightly-42",
        "RUN_NAME": WORKFLOW,
        "IMAGE": "ghcr.io/agh-alice/datalake-v2-ingest@sha256:abc",
        **more,
    }


def entries(landing) -> list[dict]:
    return landing.dicts("SELECT * FROM pipeline_runs ORDER BY started_at")


def only(landing) -> dict:
    (entry,) = entries(landing)
    return entry


@pytest.fixture
def silent_server():
    """Takes a connection and never says a word, as a server that has stopped working does."""
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(16)
    yield f"postgresql://mon_user:unused@127.0.0.1:{server.getsockname()[1]}/nothing"
    server.close()


def test_a_good_step(landing):
    with runs.book("run-nightly", env(landing)) as book:
        entry = only(landing)  # there from the start
        assert (entry["ended_at"], entry["outcome"], entry["exit_code"], entry["numbers"]) == (None, None, None, {})
        book.code = 0
    entry = only(landing)
    assert (entry["pod"], entry["run"], entry["step"]) == ("ingest-nightly-1798509600-run-nightly-42", WORKFLOW, "run-nightly")
    assert (entry["outcome"], entry["exit_code"], entry["error"], entry["scheduled"]) == ("ok", 0, None, True)
    assert entry["image"] == "ghcr.io/agh-alice/datalake-v2-ingest@sha256:abc"
    assert entry["started_at"] <= entry["ended_at"] <= datetime.now(timezone.utc)


def test_a_step_that_ends_red(landing):
    with runs.book("check-freshness", env(landing)) as book:
        book.code = 3
    entry = only(landing)
    assert (entry["outcome"], entry["exit_code"], entry["error"]) == ("failed", 3, None)


def test_an_exception_passes_through_and_only_its_class_is_kept(landing):
    failure = ValueError("/alice/cern.ch/user/s/secret")
    with pytest.raises(ValueError) as raised:
        with runs.book("run-nightly", env(landing)):
            raise failure
    assert raised.value is failure
    entry = only(landing)
    assert (entry["outcome"], entry["exit_code"], entry["error"]) == ("failed", 1, "ValueError")
    assert "secret" not in str(entry)


@pytest.mark.parametrize(
    ("raised", "outcome", "code"),
    [
        (SystemExit("alice-ingest: another nightly or retention is running"), "failed", 1),
        (SystemExit(2), "failed", 2),
        (SystemExit(0), "ok", 0),
        (SystemExit(True), "failed", 1),
        (SystemExit(False), "ok", 0),
        (KeyboardInterrupt(), "failed", 1),
    ],
)
def test_what_is_no_exception_passes_through_too(landing, raised, outcome, code):
    with pytest.raises(type(raised)) as found:
        with runs.book("run-nightly", env(landing)):
            raise raised
    assert found.value is raised
    entry = only(landing)
    assert (entry["outcome"], entry["exit_code"]) == (outcome, code)
    assert entry["error"] == (None if outcome == "ok" else type(raised).__name__)


def test_a_killed_step_leaves_its_row_open(landing):
    script = (
        "import os, signal, sys\n"
        "from alice_ingest import runs\n"
        "with runs.book('run-nightly', {'PG_URL': sys.argv[1], 'HOSTNAME': 'gone'}):\n"
        "    os.kill(os.getpid(), signal.SIGKILL)\n"
    )
    done = subprocess.run([sys.executable, "-c", script, landing.url], capture_output=True, timeout=60)
    assert done.returncode == -9, done.stderr
    entry = only(landing)
    assert (entry["pod"], entry["run"], entry["ended_at"], entry["outcome"], entry["exit_code"]) == (
        "gone", "gone", None, None, None,
    )  # fmt: skip


def test_the_row_lost_between_opening_and_closing_is_whole_again(landing):
    """A failover can take the row, or the table with it."""
    with runs.book("run-nightly", env(landing)) as book:
        landing.execute("DROP TABLE pipeline_runs")
        book.code = 0
    entry = only(landing)
    assert (entry["run"], entry["step"], entry["scheduled"], entry["outcome"]) == (WORKFLOW, "run-nightly", True, "ok")
    assert entry["image"] and entry["started_at"] <= entry["ended_at"]


@pytest.mark.parametrize(
    ("run", "scheduled"),
    [
        ("ingest-nightly-1798509600", True),
        ("ingest-maintenance-1798972800", True),
        ("ingest-nightly-hand-jqpb8", False),
        ("try-ingest-120301", False),
        ("try-ingest-1798509600", False),
        ("manual-202612290200", False),
        ("ingest-sitesonar-1798509600", True),
        ("", False),  # not said: the pod's name stands for it
    ],
)
def test_whether_the_schedule_started_it(landing, run, scheduled):
    with runs.book("run-nightly", env(landing, RUN_NAME=run, HOSTNAME="some-pod")):
        pass
    entry = only(landing)
    assert (entry["run"], entry["scheduled"]) == (run or "some-pod", scheduled)


def test_every_try_has_a_row_of_its_own(landing):
    for pod in ("a", "a", "b"):
        with runs.book("run-nightly", env(landing, HOSTNAME=pod)):
            pass
    assert [entry["pod"] for entry in entries(landing)] == ["a", "a", "b"]


def test_no_connection_stays_while_the_step_runs(landing):
    """An open transaction would hold back the position of the load (pipeline.py, `oldest_running`)."""
    with runs.book("run-nightly", env(landing)):
        others = landing.rows(
            "SELECT state, query FROM pg_stat_activity WHERE datname = current_database() "
            "AND pid <> pg_backend_pid() AND backend_type = 'client backend'"
        )
        for _ in range(50):  # the server takes a moment to see a connection gone
            if not others:
                break
            time.sleep(0.1)
            others = landing.rows(
                "SELECT state, query FROM pg_stat_activity WHERE datname = current_database() "
                "AND pid <> pg_backend_pid() AND backend_type = 'client backend'"
            )
        assert others == []


def test_the_metrics_exporter_may_read_it(landing):
    """As CloudNativePG's exporter, which runs the queries of landing-metrics.yaml as a role of its own."""
    admin = landing.server.connect(landing.name, "postgres")
    with contextlib.closing(admin):
        admin.cursor().execute("CREATE ROLE cnpg_metrics_exporter LOGIN")
        try:
            with runs.book("run-nightly", env(landing)):
                pass
            exporter = landing.server.connect(landing.name, "cnpg_metrics_exporter")
            with contextlib.closing(exporter):
                cur = exporter.cursor()
                cur.execute("SELECT count(*) FROM pipeline_runs")
                assert cur.fetchone() == (1,)
            # also where the role appears after the table
            admin.cursor().execute("REVOKE SELECT ON pipeline_runs FROM cnpg_metrics_exporter")
            with runs.book("run-nightly", env(landing)):
                pass
            cur = admin.cursor()
            cur.execute("SELECT has_table_privilege('cnpg_metrics_exporter', 'pipeline_runs', 'SELECT')")
            assert cur.fetchone() == (True,)
        finally:
            admin.cursor().execute("DROP OWNED BY cnpg_metrics_exporter; DROP ROLE cnpg_metrics_exporter")


class TestNeverAtTheCostOfTheStep:
    """Whatever is wrong with the logbook, the step runs and ends as without it, at most 10 s later, and says so
    in one line."""

    def run(self, step_env, caplog, code=7) -> float:
        began = time.monotonic()
        with caplog.at_level(logging.WARNING, logger="alice_ingest.runs"):
            with runs.book("run-nightly", step_env) as book:
                runs.add("job_info", "rows", 1)
                book.code = code
        assert book.code == code
        return time.monotonic() - began

    def said(self, caplog) -> list[str]:
        return [record.getMessage() for record in caplog.records if record.name == "alice_ingest.runs"]

    def test_no_database(self, caplog):
        took = self.run({"PG_URL": "postgresql://mon_user:unused@127.0.0.1:1/none"}, caplog)
        assert took < 10
        (line,) = self.said(caplog)
        assert "LOGBOOK" in line and "OperationalError" in line and "unused" not in line

    def test_a_database_that_takes_the_connection_and_is_silent(self, silent_server, caplog):
        assert self.run({"PG_URL": silent_server}, caplog) < 10
        assert len(self.said(caplog)) == 1

    def test_a_table_that_somebody_holds_locked(self, landing, caplog):
        self.run(env(landing), caplog)
        holder = landing.connect()
        with contextlib.closing(holder):
            holder.autocommit = False
            holder.cursor().execute("LOCK TABLE pipeline_runs IN ACCESS EXCLUSIVE MODE")
            caplog.clear()
            assert self.run(env(landing), caplog) < 10
            assert len(self.said(caplog)) == 1
            holder.rollback()

    def test_no_right_to_make_the_table(self, landing, caplog):
        admin = landing.server.connect(landing.name, "postgres")
        with contextlib.closing(admin):
            admin.cursor().execute("CREATE ROLE onlooker LOGIN")
            try:
                url = landing.url.replace("mon_user", "onlooker")
                assert self.run({"PG_URL": url}, caplog) < 10
                (line,) = self.said(caplog)
                assert "InsufficientPrivilege" in line
            finally:
                admin.cursor().execute("DROP ROLE onlooker")

    def test_when_the_time_is_used_up_nothing_is_tried(self, monkeypatch, caplog):
        monkeypatch.setattr(runs, "BUDGET_SECONDS", 1.0)
        monkeypatch.setattr(runs, "OPEN_SECONDS", 1.0)
        connections = []
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(16)

        def take():
            with contextlib.suppress(OSError):
                while True:
                    connections.append(server.accept()[0])

        threading.Thread(target=take, daemon=True).start()
        try:
            self.run({"PG_URL": f"postgresql://mon_user:unused@127.0.0.1:{server.getsockname()[1]}/x"}, caplog)
            time.sleep(0.5)
            assert len(connections) == 1  # the opening's, and none for the closing
        finally:
            server.close()

    def test_a_write_that_is_left_behind_ends_soon(self, landing, monkeypatch):
        """The opening's thread goes on after its time is up, and the step begins: the connection must give up."""
        asked, real = [], psycopg2.connect

        def connect(*args, **kwargs):
            asked.append(kwargs)
            return real(*args, **kwargs)

        monkeypatch.setattr(psycopg2, "connect", connect)
        with runs.book("run-nightly", env(landing)):
            pass
        assert len(asked) == 2
        for kwargs in asked:
            assert kwargs == {
                "connect_timeout": 3, "options": "-c statement_timeout=3000",
                "keepalives": 1, "keepalives_idle": 30, "keepalives_interval": 10,
            }  # fmt: skip

    def test_no_address_of_a_database(self, caplog):
        assert self.run({}, caplog) < 1
        assert self.said(caplog) == []  # the step itself says that PG_URL is missing

    def test_an_exception_is_not_swallowed_when_the_logbook_cannot_be_written(self, silent_server):
        failure = RuntimeError("the load's own")
        began = time.monotonic()
        with pytest.raises(RuntimeError) as raised:
            with runs.book("run-nightly", {"PG_URL": silent_server}):
                raise failure
        assert raised.value is failure and time.monotonic() - began < 10


class TestNumbers:
    def numbers(self, landing):
        return only(landing)["numbers"]

    def test_they_add_up_and_the_last_one_counts(self, landing):
        with runs.book("run-nightly", env(landing)):
            runs.add("job_info", "rows", 2)
            runs.add("job_info", "rows", 3)
            runs.put("job_info", "lake_rows", 10)
            runs.put("job_info", "lake_rows", 4)
            runs.put("", "held_back", 0)
            runs.put("trace", "newest_row_age_seconds", 1.5)
            runs.put("trace", "lake_rows", Decimal(7))  # as psycopg2 gives a sum
        assert self.numbers(landing) == {
            "job_info": {"rows": 5, "lake_rows": 4},
            "": {"held_back": 0},
            "trace": {"newest_row_age_seconds": 1.5, "lake_rows": 7},
        }

    def test_from_several_threads_at_once(self, landing):
        """dlt loads in threads of its own."""
        with runs.book("run-nightly", env(landing)):
            threads = [
                threading.Thread(target=lambda: [runs.add("job_info", "rows", 1) for _ in range(1000)])
                for _ in range(8)
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        assert self.numbers(landing) == {"job_info": {"rows": 8000}}

    def test_without_a_book_nothing_happens(self):
        runs.add("job_info", "rows", 1)
        runs.put("job_info", "lake_rows", 1)

    def test_a_step_that_fails_keeps_what_it_had_counted(self, landing):
        with pytest.raises(ZeroDivisionError):
            with runs.book("run-nightly", env(landing)):
                runs.add("job_info", "rows", 1)
                1 / 0
        assert self.numbers(landing) == {"job_info": {"rows": 1}}

    def test_a_name_that_is_not_in_the_list(self, landing):
        with pytest.raises(ValueError, match="no number of the logbook"):
            runs.add("job_info", "user", 1)
        with pytest.raises(ValueError, match="no number of the logbook"):
            runs.put("job_info", "/alice/cern.ch/user", 1)

    def test_in_production_it_is_left_out_with_one_line(self, landing, monkeypatch, caplog):
        monkeypatch.setattr(runs, "STRICT", False)
        with caplog.at_level(logging.WARNING, logger="alice_ingest.runs"):
            with runs.book("run-nightly", env(landing)):
                runs.add("job_info", "user", 1)
                runs.add("job_info", "user", 1)
                runs.add("job_info", "rows", 1)
        assert self.numbers(landing) == {"job_info": {"rows": 1}}
        assert len([r for r in caplog.records if r.name == "alice_ingest.runs"]) == 1

    def test_a_number_that_is_worked_out_where_it_cannot_stop_anything(self, landing, monkeypatch, caplog):
        """What is only counted must not stop what is done."""

        def broken():
            raise TypeError("a column of another type")

        runs.add("job_info", "rows", broken)  # without a book it is not even asked
        with runs.book("run-nightly", env(landing)):
            runs.put("job_info", "lake_rows", lambda: 3)
            with pytest.raises(TypeError):  # in the tests it is seen
                runs.add("job_info", "rows", broken)
            monkeypatch.setattr(runs, "STRICT", False)
            with caplog.at_level(logging.WARNING, logger="alice_ingest.runs"):
                runs.add("job_info", "bytes_written", broken)
                runs.add(["no", "name"], "rows", 1)
            runs.add("job_info", "rows", 2)
        assert self.numbers(landing) == {"job_info": {"lake_rows": 3, "rows": 2}}
        assert [r.getMessage() for r in caplog.records if r.name == "alice_ingest.runs"] == [
            "LOGBOOK: the number 'bytes_written' is left out: TypeError",
            "LOGBOOK: the number 'rows' is left out: TypeError",
        ]

    @pytest.mark.parametrize(
        "value",
        [Decimal("NaN"), Decimal("sNaN"), Decimal("-Infinity"), Decimal("1e400"), 10**400, True],
        ids=repr,
    )
    def test_no_value_raises_in_production(self, landing, monkeypatch, value):
        monkeypatch.setattr(runs, "STRICT", False)
        with runs.book("run-nightly", env(landing)):
            runs.put("trace", "lake_rows", value)
            runs.add("trace", "rows", value)
            runs.add("trace", "slices", 1)
        assert self.numbers(landing) == {"trace": {"slices": 1}}

    def test_a_large_numeric_and_a_sum_that_becomes_infinite(self, landing, monkeypatch):
        monkeypatch.setattr(runs, "STRICT", False)
        with runs.book("run-nightly", env(landing)):
            runs.put("trace", "lake_rows", Decimal("1e28"))  # beyond the digits of the context
            runs.add("trace", "bytes_written", 1.5e308)
            runs.add("trace", "bytes_written", 1.5e308)
            for table in (None, 7, ("a",)):
                runs.add(table, "rows", 1)
        found = self.numbers(landing)["trace"]  # jsonb keeps them as numeric, so the large one comes back whole
        assert (found["lake_rows"], float(found["bytes_written"]), set(found)) == (10**28, 1.5e308, {"lake_rows", "bytes_written"})

    def test_a_sum_is_added_and_a_state_is_set(self, landing, monkeypatch):
        """Which is which decides how the tries of a run are put together (pipeline-metrics.yaml)."""
        assert runs.SUMS.isdisjoint(runs.STATES) and runs.NAMES == runs.SUMS | runs.STATES
        with pytest.raises(ValueError, match="is added up"):
            runs.put("job_info", "rows", 1)
        with pytest.raises(ValueError, match="is a state"):
            runs.add("job_info", "lake_rows", 1)

    @pytest.mark.parametrize("value", [float("nan"), float("inf"), None, "many"])
    def test_what_is_no_number_does_not_cost_the_others(self, landing, monkeypatch, value):
        monkeypatch.setattr(runs, "STRICT", False)
        with runs.book("run-nightly", env(landing)):
            runs.put("trace", "newest_row_age_seconds", value)
            runs.add("trace", "rows", 1)
        assert self.numbers(landing) == {"trace": {"rows": 1}}


class TestMain:
    """Every command leaves its row."""

    @pytest.fixture
    def pod(self, landing, monkeypatch):
        for name, value in env(landing).items():
            monkeypatch.setenv(name, value)

    @pytest.mark.parametrize(
        ("argv", "function"),
        [
            (["run-nightly"], "run-nightly"),
            (["run-sitesonar", "--limit", "1"], "run_sitesonar"),
            (["apply-views", "--strict"], "run_apply_views"),
        ],
    )
    def test_each_way_through_main(self, landing, pod, monkeypatch, argv, function):
        if function in pipeline._COMMANDS:
            monkeypatch.setitem(pipeline._COMMANDS, function, lambda env=None: 2)
        else:
            monkeypatch.setattr(pipeline, function, lambda env=None, **kwargs: 2)
        assert pipeline.main(argv) == 2
        entry = only(landing)
        assert (entry["step"], entry["exit_code"], entry["outcome"]) == (argv[0], 2, "failed")

    def test_a_command_that_refuses(self, landing, pod, monkeypatch):
        monkeypatch.delenv("S3_ENDPOINT", raising=False)
        with pytest.raises(SystemExit, match="missing required env var"):
            pipeline.main(["run-nightly"])
        entry = only(landing)
        assert (entry["outcome"], entry["error"]) == ("failed", "SystemExit")


def test_the_time_the_two_writes_may_take_together():
    """The plan's bound: a step is held up by no more than 10 s in all."""
    assert runs.OPEN_SECONDS < runs.BUDGET_SECONDS <= 9.5
    assert runs.BUDGET_SECONDS - runs.OPEN_SECONDS >= 4  # the closing carries the numbers


def test_the_row_is_of_the_process_that_wrote_it():
    """Without HOSTNAME, the machine's name: a run by hand outside a pod."""
    with runs.book("run-nightly", {}) as book:
        assert book.pod == os.uname().nodename == book.run


class TestTrinoIsToldWhoAsks:
    """Trino's list of queries names the step and the run, or the check cannot be told from the views."""

    @pytest.fixture
    def sent(self, monkeypatch):
        sent: list[dict] = []

        class Answer:
            def raise_for_status(self):
                pass

            def json(self):
                return {"data": [[1]]}

        def post(url, data, headers: dict, timeout):
            sent.append(dict(headers))
            return Answer()

        monkeypatch.setattr(views.requests, "post", post)
        return sent

    def test_during_a_step(self, sent):
        with runs.book("check-freshness", {"RUN_NAME": WORKFLOW}):
            assert views.TrinoClient("http://trino:8080").run("SELECT 1") == [[1]]
        (headers,) = sent
        assert headers["X-Trino-User"] == "alice-ingest"
        assert headers["X-Trino-Source"] == "alice-ingest/check-freshness"
        assert headers["X-Trino-Client-Tags"] == f"run={WORKFLOW}"

    def test_outside_a_step(self, sent):
        views.TrinoClient("http://trino:8080").run("SELECT 1")
        (headers,) = sent
        assert headers == {"X-Trino-User": "alice-ingest", "Content-Type": "text/plain"}
