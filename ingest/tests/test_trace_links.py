"""Who else is told the trace of a step, so that what they write can be found from it and the other way round: every
line of the program, the catalogue (`x-request-id`) and the database (`application_name`)."""

from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import re
import subprocess
import sys
import threading
import time
import types
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import sqlalchemy as sa
from psycopg2.extensions import parse_dsn
from test_events import change, day, history  # noqa: F401  (history: a fixture)
from test_ingest import add_job, clock  # noqa: F401  (clock: autouse)
from test_trace_text import add_text, text_table  # noqa: F401  (text_table: a fixture)
from test_tracing import ON, exported, one, traced  # noqa: F401  (exported: a fixture)

from alice_ingest import pipeline, retention, runs, tracing

CLOSED = "http://127.0.0.1:9/v1/traces"  # a collector that is not there
IDS = re.compile(r" trace_id=([0-9a-f]{32}) span_id=([0-9a-f]{16})$")


def ids(span) -> str:
    return f" trace_id={span.context.trace_id:032x} span_id={span.context.span_id:016x}"


def alone(script: str, *args, limit: int = 120, **env) -> subprocess.CompletedProcess:
    """A process of its own: its streams, its logging and dlt's logger are as in a step's pod."""
    given = {k: v for k, v in os.environ.items() if not k.startswith("OTEL_") and k not in ("PG_URL", "TRACEPARENT")}
    given.pop("TRACES_URL", None)
    return subprocess.run(
        [sys.executable, "-c", script, *args], env={**given, **env}, capture_output=True, text=True, timeout=limit
    )


def line_with(text: str, word: str) -> str:
    (line,) = [line for line in text.splitlines() if word in line]
    return line


class TestTheLines:
    def test_each_ends_with_the_ids_of_the_span_it_was_written_in(self, exported, capsys):
        def work():
            print("EVENTS table=job_counts rows=2")
            with tracing.span("job_info", table="job_info"):
                print("LOAD", "table=job_info", "rows=3")
                print("to stderr", file=sys.stderr)
                handler = logging.StreamHandler()  # as dlt's: it keeps the stderr it sees now
                handler.emit(logging.makeLogRecord({"msg": "from a handler"}))

        _, spans = traced(exported, "run-nightly", work)
        root, table = one(spans, "run-nightly"), one(spans, "job_info")
        said = capsys.readouterr()
        assert said.out.splitlines() == [
            f"EVENTS table=job_counts rows=2{ids(root)}", f"LOAD table=job_info rows=3{ids(table)}",
        ]  # fmt: skip
        assert said.err.splitlines() == [f"to stderr{ids(table)}", f"from a handler{ids(table)}"]

    def test_a_thread_without_a_span_of_its_own_gets_the_one_under_way(self, exported, capsys):
        """dlt's threads: the slice's span, as `tracing.span` finds it."""

        def work():
            with tracing.span("slice", table="job_info"):
                thread = threading.Thread(target=print, args=("from a thread",))
                thread.start()
                thread.join()

        _, spans = traced(exported, "run-nightly", work)
        assert capsys.readouterr().out == f"from a thread{ids(one(spans, 'slice'))}\n"

    def test_dlt_s_lines_and_logging_s_in_a_process_of_their_own(self, tmp_path):
        done = alone(
            """
import logging, sys
from alice_ingest import tracing
tracing.begin("run-events", {"TRACES_URL": sys.argv[1]})
import dlt
dlt.pipeline("probe", pipelines_dir=sys.argv[2])  # as a load does: dlt makes its logger here
from dlt.common import logger
with tracing.span("slice", table="job_info"):
    logger.warning("from-dlt")
    logging.getLogger("alice_ingest.x").warning("from-ours")
tracing.end(0, None)
logger.warning("after-the-end")
""",
            CLOSED, str(tmp_path),
        )  # fmt: skip
        assert done.returncode == 0, done.stderr
        theirs, ours = (IDS.search(line_with(done.stderr, word)) for word in ("from-dlt", "from-ours"))
        assert theirs and ours and theirs.groups() == ours.groups()
        assert "trace_id=" not in line_with(done.stderr, "after-the-end")

    FAILS = """
import sys
from alice_ingest import pipeline
def fails(env=None):
    print("inside")
    raise RuntimeError("zz")
pipeline._COMMANDS["run-events"] = fails
sys.exit(pipeline.main(["run-events"]))
"""

    def test_the_failure_of_a_step_is_said_while_the_trace_is_on(self):
        """Python prints the traceback after the trace has ended: the line before it carries the ids."""
        done = alone(self.FAILS, TRACES_URL=CLOSED)
        assert done.returncode == 1
        inside, failed = IDS.search(line_with(done.stdout, "inside")), IDS.search(line_with(done.stderr, "step failed"))
        assert inside and failed and inside.groups() == failed.groups()
        assert line_with(done.stderr, "step failed").startswith("TRACE step failed: RuntimeError trace_id=")
        assert done.stderr.index("step failed") < done.stderr.index("Traceback")

    def test_a_line_from_a_signal_beside_a_thread_that_logs(self):
        """A thread that logs holds its handler's lock and asks under which span it is; the main thread is inside the
        trace when SIGTERM comes, and the signal's handler logs on the same one. Neither may wait for the other."""
        done = alone(
            """
import logging, signal, sys, threading, time
from alice_ingest import tracing
tracing.begin("run-nightly", {"TRACES_URL": sys.argv[1]})
handler = logging.StreamHandler()  # as dlt's: on the stderr there is while the trace is
log = logging.getLogger("theirs")
log.addHandler(handler)
log.propagate = False
signal.signal(signal.SIGUSR1, lambda *_: log.warning("from-the-signal"))
holds = threading.Event()

def logs():
    with handler.lock:  # as a thread that is logging holds it
        holds.set()
        time.sleep(0.2)
        log.warning("from-the-thread")  # writes, and so asks for the span under way

with tracing.span("job_info", table="job_info"):
    thread = threading.Thread(target=logs, daemon=True)
    with tracing.trace_of().lock:  # somewhere inside the trace
        thread.start()
        holds.wait()
        time.sleep(1)  # the thread is at its line by now
        signal.raise_signal(signal.SIGUSR1)
    thread.join()
tracing.end(0, None)
""",
            CLOSED, limit=30,
        )  # fmt: skip
        assert done.returncode == 0, done.stderr
        assert IDS.search(line_with(done.stderr, "from-the-thread")) and IDS.search(line_with(done.stderr, "from-the-signal"))

    def test_without_a_trace_the_lines_are_as_they_were(self):
        done = alone(self.FAILS)
        assert (done.returncode, done.stdout) == (1, "inside\n")
        assert done.stderr.startswith("Traceback") and "trace_id" not in done.stderr and "TRACE" not in done.stderr

    @pytest.mark.parametrize(
        "ending, said", [(SystemExit("another is going on"), True), (SystemExit(0), False), (3, False)]
    )
    def test_the_line_is_for_a_step_that_raised_and_failed(self, exported, monkeypatch, caplog, ending, said):
        def step(env=None):
            if isinstance(ending, BaseException):
                raise ending
            return ending

        monkeypatch.delenv("PG_URL", raising=False)
        monkeypatch.setenv("TRACES_URL", ON["TRACES_URL"])
        monkeypatch.setitem(pipeline._COMMANDS, "run-events", step)
        with caplog.at_level(logging.WARNING), contextlib.suppress(SystemExit):
            pipeline.main(["run-events"])
        messages = [record.getMessage() for record in caplog.records]
        assert messages == (["TRACE step failed: SystemExit"] if said else [])


class TestTheWrapper:
    """Whatever goes wrong in it, the line itself is written as it came, once and whole."""

    @pytest.fixture
    def marked(self, monkeypatch):
        monkeypatch.setattr(tracing, "_ids", lambda: " ID")
        out = io.StringIO()
        return tracing._Lines(out), out

    @pytest.mark.parametrize(
        "writes, expected",
        [
            (["a line\n"], "a line ID\n"),
            (["a line", "\n"], "a line ID\n"),  # print
            (["a", " ", "b", "\n"], "a b ID\n"),
            (["without an end"], "without an end"),
            (["first\nsecond\nthird\n"], "first ID\nsecond ID\nthird ID\n"),  # a traceback, or several lines at once
            (["a\nb\nc", "\n"], "a ID\nb ID\nc ID\n"),  # and the same through print
            (["a\n\nb\n"], "a ID\n\nb ID\n"),
            (["a\r\nb\r\n"], "a ID\r\nb ID\r\n"),
            (["a", "\r\n"], "a ID\r\n"),
            (["\r\n"], "\r\n"),
            (["\n"], "\n"),  # an empty line
            (["\n\nx\n"], "\n\nx ID\n"),
            (["begun", "\nmore"], "begun ID\nmore"),
            ([""], ""),
        ],
    )
    def test_what_is_written(self, marked, writes, expected):
        stream, out = marked
        for text in writes:
            assert stream.write(text) == len(text)
        assert out.getvalue() == expected  # at once: nothing is held back

    def test_each_thread_s_line_is_its_own(self, marked):
        """`print` writes a line's text and its end by itself: another thread's line in between is not this one's."""
        stream, out = marked

        def between(text):
            thread = threading.Thread(target=stream.write, args=(text,))
            thread.start()
            thread.join()

        stream.write("a")
        between("b\n")
        stream.write("\n")
        stream.write("c")
        between("\n")  # that thread has written nothing: an empty line of its own
        stream.write("\n")
        assert out.getvalue() == "ab ID\n ID\nc\n ID\n"

    def test_a_line_written_while_the_ids_are_looked_up_goes_as_it_came(self, monkeypatch):
        out = io.StringIO()
        stream = tracing._Lines(out)

        def says_something():
            stream.write("about to look\n")
            return " ID"

        monkeypatch.setattr(tracing, "_ids", says_something)
        stream.write("a line\n")
        assert out.getvalue() == "about to look\na line ID\n"

    def test_what_goes_wrong_in_it_costs_the_ids_and_nothing_else(self, monkeypatch):
        def broken():
            raise RuntimeError("in the trace")

        monkeypatch.setattr(tracing, "_ids", broken)
        out = io.StringIO()
        stream = tracing._Lines(out)
        print("a line", file=stream)
        stream.write("x\ny\n")
        assert out.getvalue() == "a line\nx\ny\n"
        with pytest.raises(TypeError):  # as the stream itself says it
            stream.write(b"bytes")

    def test_the_rest_of_the_stream_is_the_stream_s_own(self, monkeypatch, tmp_path):
        monkeypatch.setattr(tracing, "_ids", lambda: " ID")
        with open(tmp_path / "out", "w") as file:
            stream = tracing._Lines(file)
            assert (stream.fileno(), stream.isatty(), stream.encoding) == (file.fileno(), False, file.encoding)
            stream.buffer.write(b"raw\n")  # past the text, as it is
            stream.writelines(["one\n", "two\n"])
            stream.flush()
            assert (tmp_path / "out").read_bytes() == b"raw\none ID\ntwo ID\n"

    def test_threads_at_once(self, marked):
        stream, out = marked

        def write(n):
            for i in range(500):
                stream.write(f"<{n}-{i}>\n")
                print(f"[{n}-{i}]", file=stream)  # two writes, which may come apart as they always could

        threads = [threading.Thread(target=write, args=(n,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        every = sorted(f"{n}-{i}" for n in range(8) for i in range(500))
        for pattern in (r"<(\d-\d+)>", r"\[(\d-\d+)\]"):
            assert sorted(re.findall(pattern, out.getvalue())) == every


class TestTheOldStreams:
    """At the end of the trace they stand there again, whatever became of the step or of the trace."""

    def streams(self):
        return sys.stdout, sys.stderr

    def test_after_a_step_and_after_one_that_raised(self, exported):
        before = self.streams()
        tracing.begin("run-events", ON)
        assert all(isinstance(stream, tracing._Lines) for stream in self.streams())
        tracing.end(0, None)
        assert self.streams() == before

        def fails():
            raise RuntimeError("the step's own")

        with pytest.raises(RuntimeError):
            traced(exported, "run-events", fails)
        assert self.streams() == before

    def test_after_an_end_or_a_start_that_failed(self, exported, monkeypatch):
        def broken(*args, **kwargs):
            raise RuntimeError("in the trace")

        before = self.streams()
        with monkeypatch.context() as patch:
            patch.setattr(tracing._Trace, "finish", broken)
            tracing.begin("run-events", ON)
            tracing.end(0, None)
        assert self.streams() == before
        monkeypatch.setattr(tracing, "_exporter_for", broken)
        tracing.begin("run-events", ON)
        assert self.streams() == before

    def test_begun_twice(self, exported, capsys):
        before = self.streams()
        tracing.begin("run-events", ON)
        first = tracing.trace_of()
        tracing.begin("run-events", ON)
        assert tracing.trace_of() is first
        print("once")
        tracing.end(0, None)
        assert self.streams() == before and capsys.readouterr().out.count("trace_id=") == 1

    @pytest.mark.parametrize("where", ["naming the connections", "opening the logbook's row"])
    def test_after_something_raised_before_the_step_began(self, exported, monkeypatch, where):
        def interrupted(*args, **kwargs):
            raise KeyboardInterrupt

        monkeypatch.setenv("TRACES_URL", ON["TRACES_URL"])
        monkeypatch.delenv("PG_URL", raising=False)
        target = (pipeline, "name_connections") if where == "naming the connections" else (runs, "book")
        monkeypatch.setattr(*target, interrupted)
        before = self.streams()
        with pytest.raises(KeyboardInterrupt):
            pipeline.main(["run-events"])
        assert self.streams() == before and tracing.trace_of() is None
        root = one(exported.get_finished_spans(), "run-events")
        assert root.status.status_code.name == "ERROR"

    def test_without_a_trace_they_are_never_touched(self):
        before = self.streams()
        tracing.begin("run-events", {})
        assert self.streams() == before
        tracing.end(0, None)


class TestTheCatalogue:
    """Lakekeeper keeps the caller's `x-request-id` on every line about a request
    (https://docs.lakekeeper.io/docs/nightly/logging/), of any form (v0.15.3, request_metadata.rs)."""

    @pytest.fixture
    def asked(self):
        headers: list[dict] = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                headers.append({name.lower(): value for name, value in self.headers.items()})
                body = json.dumps({"defaults": {}, "overrides": {}}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        env = {
            "LAKEKEEPER_URI": f"http://127.0.0.1:{server.server_port}", "LAKEKEEPER_WAREHOUSE": "default",
            "S3_BUCKET": "bucket", "S3_ENDPOINT": "http://127.0.0.1:9", "S3_ACCESS_KEY": "a", "S3_SECRET_KEY": "b",
        }  # fmt: skip
        yield env, headers
        server.shutdown()
        server.server_close()

    def open_both(self, env, monkeypatch) -> None:
        """Our own catalogue, and the one dlt opens with what `configure_dlt` told it."""
        from dlt.common.libs.pyiceberg import get_catalog

        told = types.SimpleNamespace(secrets={}, config={})
        monkeypatch.setattr(pipeline, "dlt", told)
        pipeline.configure_dlt(env)
        retention.load_iceberg_catalog(env)
        get_catalog(
            iceberg_catalog_name="default", iceberg_catalog_type="rest",
            iceberg_catalog_config=told.secrets["iceberg_catalog.iceberg_catalog_config"],
        )  # fmt: skip

    def test_both_send_the_trace_s_id(self, asked, exported, monkeypatch):
        env, headers = asked
        _, spans = traced(exported, "run-nightly", lambda: self.open_both(env, monkeypatch))
        wanted = f"{one(spans, 'run-nightly').context.trace_id:032x}"
        assert [found.get("x-request-id") for found in headers] == [wanted, wanted]

    def test_without_a_trace_no_id_is_sent(self, asked, monkeypatch):
        env, headers = asked
        self.open_both(env, monkeypatch)
        assert len(headers) == 2 and not any("x-request-id" in found for found in headers)


class TestTheDatabase:
    """`application_name`: what pg_stat_activity and the server's log say of a connection."""

    TRACE = "0af7651916cd43dd8448eb211c80319c"

    def named(self, step: str, trace: str | None, url: str = "postgresql://u:secret@host:5432/db?sslmode=require"):
        env = {"PG_URL": url}
        pipeline.name_connections(env, step, trace)
        return sa.make_url(env["PG_URL"])

    @pytest.mark.parametrize("step", sorted(pipeline._COMMANDS))
    def test_the_id_is_whole_within_63_bytes(self, step):
        address = self.named(step, self.TRACE)
        name = address.query["application_name"]
        assert len(name.encode()) <= 63 and name.startswith("alice-ingest/") and name.endswith(f":{self.TRACE}")
        cut = name.removeprefix("alice-ingest/").removesuffix(f":{self.TRACE}")
        assert step.startswith(cut) and len(cut) >= min(len(step), 17)  # cut no further than it has to be
        assert (address.password, address.query["sslmode"]) == ("secret", "require")  # the rest as it was

    OURS = f"application_name=alice-ingest%2Frun-events%3A{TRACE}"

    @pytest.mark.parametrize(
        ("url", "wanted"),
        [
            ("postgresql://u:a%20b+c%40d@landing-rw:5432/mon_data", "postgresql://u:a%20b+c%40d@landing-rw:5432/mon_data?{}"),
            (
                "postgresql://u:pa?ss@landing-rw/mon_data?sslmode=require",
                "postgresql://u:pa?ss@landing-rw/mon_data?sslmode=require&{}",
            ),
            (
                "postgresql://u:p@h1:5432,h2:5432/mon_data?target_session_attrs=read-write",
                "postgresql://u:p@h1:5432,h2:5432/mon_data?target_session_attrs=read-write&{}",
            ),
            ("postgresql://landing:5432/mon_data?options=-c%20app.x%3Da@other", "postgresql://landing:5432/mon_data?options=-c%20app.x%3Da@other&{}"),
            (
                "postgres://u@landing/mon_data?options=-c%20work_mem%3D1GB&application_name=theirs&sslmode=disable",
                "postgres://u@landing/mon_data?options=-c%20work_mem%3D1GB&sslmode=disable&{}",
            ),
            ("postgresql://u:p@landing", "postgresql://u:p@landing?{}"),
            ("postgresql://u:p@landing/mon_data?", "postgresql://u:p@landing/mon_data?{}"),
        ],
    )  # fmt: skip
    def test_only_the_query_is_touched(self, url, wanted):
        env = {"PG_URL": url}
        pipeline.name_connections(env, "run-events", self.TRACE)
        assert env["PG_URL"] == wanted.format(self.OURS)
        # and libpq reads the same from it, the name apart
        before, after = parse_dsn(url), parse_dsn(env["PG_URL"])
        assert after.pop("application_name") == f"alice-ingest/run-events:{self.TRACE}"
        before.pop("application_name", None)
        assert after == before

    def test_without_a_trace_the_address_is_not_touched(self):
        url = "postgresql://u:p@landing/mon_data?options=-c%20work_mem%3D1GB&application_name=theirs"
        env = {"PG_URL": url}
        pipeline.name_connections(env, "run-trino-maintenance", None)
        assert env == {"PG_URL": url}

    @pytest.mark.parametrize("url", ["host=landing password=hunter2", "postgresql+psycopg2://u:p@landing/mon_data", ""])
    def test_what_is_no_postgresql_address_stays_as_it_is(self, url, caplog):
        env = {"PG_URL": url}
        pipeline.name_connections(env, "run-events", self.TRACE)
        assert env == {"PG_URL": url} and not caplog.records
        pipeline.name_connections({}, "run-events", self.TRACE)  # and no address is no business of this

    @pytest.fixture
    def seen(self, postgres, landing):
        """The names the server logged for the connections to this database from here on (None: none)."""
        admin = postgres.connect("postgres", "postgres")
        log, mark = postgres.root / "log", "connection authorized: user=mon_user database="

        def logged() -> list[str | None]:
            found = []
            for line in log.read_bytes()[start:].decode(errors="replace").splitlines():
                if f"{mark}{landing.name}" in line:
                    _, has, name = line.partition(" application_name=")
                    found.append(name.strip() if has else None)
            return found

        with contextlib.closing(admin):
            cursor = admin.cursor()
            start = log.stat().st_size
            cursor.execute("ALTER SYSTEM SET log_connections = on")
            cursor.execute("SELECT pg_reload_conf()")
            until = time.monotonic() + 10
            while not logged():  # the server takes its new setting a moment later
                assert time.monotonic() < until, "the server logs no connection"
                landing.connect().close()
                time.sleep(0.05)
            start = log.stat().st_size
            yield logged
            cursor.execute("ALTER SYSTEM RESET log_connections")
            cursor.execute("SELECT pg_reload_conf()")

    @pytest.mark.parametrize("traced_", [True, False], ids=["traced", "not traced"])
    @pytest.mark.parametrize("step", ["run-nightly", "run-events", "run-texts"])
    def test_every_connection_of_a_step_has_the_name(
        self, request, landing, lake, exported, monkeypatch, seen, step, traced_
    ):
        """psycopg2 (the lock, the logbook), SQLAlchemy and connectorx, dlt's included: as the server saw them."""
        if step == "run-nightly":
            add_job(landing, 1)
        elif step == "run-events":
            request.getfixturevalue("history")
            change(landing, 1, day(0))
        else:
            request.getfixturevalue("text_table")
            add_text(landing, 1)
        for name, value in landing.env.items():
            monkeypatch.setenv(name, value)
        monkeypatch.delenv("TRACES_URL", raising=False)
        if traced_:
            monkeypatch.setenv("TRACES_URL", ON["TRACES_URL"])
        seen_before = len(seen())
        assert pipeline.main([step]) == 0
        names = seen()[seen_before:]
        wanted = None  # without a trace no name of ours: the switch switches all of it off
        if traced_:
            wanted = f"alice-ingest/{step}:{one(exported.get_finished_spans(), step).context.trace_id:032x}"
        assert len(names) >= 3 and set(names) == {wanted}
        table = {"run-nightly": "job_info", "run-events": "job_status_changes", "run-texts": "trace_text"}[step]
        assert lake.rows(table), "nothing was read, so not every kind of connection was opened"
