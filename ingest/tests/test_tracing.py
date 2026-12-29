"""The trace of a step (tracing.py): step > table > slice > what takes the time, under Argo's span where there is
one, sent by OTLP over HTTP, and never at the cost of the step."""

from __future__ import annotations

import contextlib
import json
import logging
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from test_completeness import Trino, check, job
from test_events import change, day, history  # noqa: F401  (history: a fixture)
from test_ingest import JDL, NOW, add_jdl, add_job, clock, nightly  # noqa: F401  (clock: autouse)
from test_trace_text import add_text, old_jobs, text_table  # noqa: F401  (text_table: a fixture)
from test_trace_usage import add_usage, usage_table  # noqa: F401  (usage_table: a fixture)

from alice_ingest import pipeline, retention, runs, tracing, views

PARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
ON = {"TRACES_URL": "http://unused:4318/v1/traces"}
SECRET = "zzsecretuser"


class Kept(InMemorySpanExporter):
    def shutdown(self):
        pass  # it takes the next step's spans, too


@pytest.fixture
def exported(monkeypatch) -> InMemorySpanExporter:
    """The spans, kept here instead of sent."""
    memory = Kept()
    monkeypatch.setattr(tracing, "_exporter_for", lambda url: memory)
    return memory


def traced(memory, step: str, call, env=ON):
    """One step, traced as `main` traces it: (what `call` returned, the finished spans)."""
    memory.clear()
    tracing.begin(step, env)
    try:
        result = call()
    except BaseException as exc:
        tracing.end(None, type(exc).__name__)
        raise
    tracing.end(0, None)
    return result, list(memory.get_finished_spans())


def named(spans, name: str) -> list:
    return [span for span in spans if span.name == name]


def one(spans, name: str):
    (span,) = named(spans, name)
    return span


def path_of(spans, span) -> tuple[str, ...]:
    """The names from the root down to this span."""
    by_id = {each.context.span_id: each for each in spans}
    names = []
    while span is not None:
        names.append(span.name)
        span = by_id.get(span.parent.span_id) if span.parent else None
    return tuple(reversed(names))


def seconds(span) -> float:
    return (span.end_time - span.start_time) / 1e9


def everything_in(spans) -> str:
    """All that a span carries away with it."""
    return json.dumps(
        [
            [
                span.name, dict(span.attributes), span.status.description,
                [[event.name, dict(event.attributes)] for event in span.events],
                dict(span.resource.attributes),
            ]
            for span in spans
        ],
        default=str,
    )  # fmt: skip


def attributes_are_of_the_list(spans) -> None:
    for span in spans:
        assert set(span.attributes) <= tracing.ATTRIBUTES, (span.name, set(span.attributes) - tracing.ATTRIBUTES)
        assert not span.events, span.name  # where OpenTelemetry would put an exception's text and stack


class TestOff:
    def test_without_an_address_nothing_happens(self):
        tracing.begin("run-nightly", {"TRACEPARENT": PARENT, "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://x:4317"})
        assert tracing.trace_id() is None and tracing.headers() == {} and tracing.dlt_hooks() == {}
        with tracing.span("anything", rows=1):
            tracing.wrote(rows=1)
        same = len
        assert tracing.timing("parse", same) is same  # the data's way is not touched
        tracing.past("anything", datetime.now(timezone.utc), datetime.now(timezone.utc))
        tracing.end(0, None)

    def test_and_nothing_of_opentelemetry_is_loaded(self):
        script = (
            "import sys\n"
            "from alice_ingest import pipeline, tracing\n"
            "tracing.begin('run-nightly', {})\n"
            "tracing.end(0, None)\n"
            "print(sorted(m for m in sys.modules if m.startswith('opentelemetry.sdk')))\n"
        )
        done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=120)
        assert done.stdout.strip() == "[]", done.stderr


class TestTheRoot:
    def test_under_the_span_of_argo(self, exported):
        _, spans = traced(exported, "run-events", lambda: None, {**ON, "TRACEPARENT": PARENT, "RUN_NAME": "night-1"})
        root = one(spans, "run-events")
        assert format(root.context.trace_id, "032x") == "0af7651916cd43dd8448eb211c80319c"
        assert format(root.parent.span_id, "016x") == "b7ad6b7169203331"
        assert dict(root.attributes) == {"step": "run-events", "run": "night-1", "exit_code": 0}
        assert root.resource.attributes["service.name"] == "alice-ingest"

    def test_a_root_of_its_own_without_one(self, exported):
        tracing.begin("run-events", {**ON, "OTEL_SERVICE_NAME": "alice-ingest"})
        trace_id = tracing.trace_id()
        tracing.end(0, None)
        root = one(exported.get_finished_spans(), "run-events")
        assert root.parent is None and format(root.context.trace_id, "032x") == trace_id

    def test_a_step_that_fails_says_so_by_its_class(self, exported):
        def fails():
            with tracing.span("table", table="job_info"):
                raise ValueError(f"/alice/cern.ch/user/{SECRET}")

        with pytest.raises(ValueError):
            traced(exported, "run-nightly", fails)
        spans = exported.get_finished_spans()
        for name in ("run-nightly", "table"):
            span = one(spans, name)
            assert span.attributes["error"] == "ValueError" and not span.status.is_ok
        assert SECRET not in everything_in(spans)
        attributes_are_of_the_list(spans)

    def test_an_attribute_that_is_not_in_the_list(self, exported):
        with pytest.raises(ValueError, match="no attribute of the trace"):
            traced(exported, "run-nightly", lambda: tracing.span("x", user="me").__enter__())
        tracing.end(None, None)

    def test_past(self, exported):
        start = datetime(2026, 12, 29, 2, 0, tzinfo=timezone.utc)
        _, spans = traced(exported, "s", lambda: tracing.past("then", start, start + timedelta(seconds=3), rows=2))
        then = one(spans, "then")
        assert (seconds(then), then.start_time, dict(then.attributes)) == (3.0, int(start.timestamp() * 1e9), {"rows": 2})
        assert path_of(spans, then) == ("s", "then")

    def test_the_logbook_has_the_trace_of_its_row(self, landing, exported, monkeypatch):
        """From the opening on: a step that is killed has sent what it had, and its row says where to look."""
        for name, value in {"PG_URL": landing.url, **ON, "TRACEPARENT": PARENT}.items():
            monkeypatch.setenv(name, value)
        seen = []

        def step(env=None):
            seen.extend(landing.rows("SELECT trace_id FROM pipeline_runs"))
            return 0

        monkeypatch.setitem(pipeline._COMMANDS, "run-events", step)
        assert pipeline.main(["run-events"]) == 0
        ((trace_id, counted),) = landing.rows("SELECT trace_id, numbers FROM pipeline_runs")
        assert seen == [(trace_id,)] and trace_id == "0af7651916cd43dd8448eb211c80319c"
        assert counted[""] == {"spans": 1, "spans_not_sent": 0}


class TestALoad:
    def load(self, landing, lake, exported, **env):
        _, spans = traced(exported, "run-nightly", lambda: nightly(landing, lake, **env))
        attributes_are_of_the_list(spans)
        return spans

    def test_the_shape(self, landing, lake, exported):
        for job_id in (3, 7, 9):
            add_job(landing, job_id)
        spans = self.load(landing, lake, exported)
        for table in ("job_info", "trace", "mon_jdls_parsed"):
            (slice_,) = [s for s in named(spans, "slice") if s.attributes["table"] == table]
            assert path_of(spans, slice_) == ("run-nightly", table, "slice")
            found = dict(slice_.attributes)
            assert (found["rows"], found["there_already"], found["first_job"], found["last_job"]) == (3, 0, 3, 9)
            assert found["bytes"] > 0
            parts = {s.name: s for s in spans if s.parent and s.parent.span_id == slice_.context.span_id}
            assert set(parts) == {"build", "restore", "extract", "normalize", "load"}, table
            # The parts of a slice add up to its duration.
            whole, together = seconds(slice_), sum(seconds(part) for part in parts.values())
            assert whole * 0.95 - 0.1 <= together <= whole * 1.001, (table, whole, together)
            extract = parts["extract"].attributes
            assert extract["find_seconds"] > 0 and extract["rest_seconds"] > 0
            assert extract["find_seconds"] + extract.get("parse_seconds", 0) + extract["rest_seconds"] == pytest.approx(
                seconds(parts["extract"]), rel=0.05
            )
            assert ("parse_seconds" in extract) == (table == "mon_jdls_parsed")
            # dlt loads in a thread of its own: what happens there hangs under the load all the same.
            in_load = [s for s in spans if s.parent and s.parent.span_id == parts["load"].context.span_id]
            assert sorted(s.name for s in in_load) == ["commit", "read old files", "write files"], table

    def test_never_one_span_a_job(self, landing, lake, exported):
        add_job(landing, 1)
        few = len(self.load(landing, lake, exported))
        for job_id in range(2, 60):
            add_job(landing, job_id)
        many = len(self.load(landing, lake, exported, INGEST_REREAD_SINCE=str(NOW - timedelta(days=2))))
        assert many == few  # one slice a table either way

    def test_a_slice_has_its_own_numbers(self, landing, lake, exported, monkeypatch):
        monkeypatch.setattr(pipeline, "SLICE_ROWS", dict.fromkeys(pipeline.SLICE_ROWS, 2))
        for job_id in range(1, 6):
            add_job(landing, job_id)
        spans = self.load(landing, lake, exported)
        slices = [s for s in named(spans, "slice") if s.attributes["table"] == "job_info"]
        found = [(s.attributes["rows"], s.attributes["first_job"], s.attributes["last_job"]) for s in slices]
        assert found == [(2, 1, 2), (2, 3, 4), (1, 5, 5)]


def plant(landing):
    """A name of a user in every text field that the pipeline reads."""
    jdl = json.dumps({"User": SECRET, "Executable": f"/alice/cern.ch/user/{SECRET}", SECRET: SECRET})
    for job_id in (1, 2):
        add_job(landing, job_id)
        landing.execute("UPDATE job_info SET status = %s, site = %s WHERE job_id = %s", (SECRET, SECRET, job_id))
        landing.execute(
            "UPDATE trace SET host = %s, site = %s, cpuefficiency = %s WHERE job_id = %s", (SECRET,) * 3 + (job_id,)
        )
        landing.execute("UPDATE mon_jdls SET full_jdl = %s, lpmjobtypeid = %s WHERE job_id = %s", (jdl, SECRET, job_id))
        add_usage(landing, job_id)
        add_text(landing, job_id, f"Job of {SECRET} started")
    change(landing, 1, day(1), SECRET, host=SECRET)


def test_no_contents_in_any_span_or_row(
    history, usage_table, text_table, landing, lake, exported, monkeypatch, capsys
):  # fmt: skip
    plant(landing)
    old_jobs(landing, 30)
    landing.execute("UPDATE job_info SET status = %s WHERE job_id = 30", (SECRET,))
    trino = Trino(landing, lake)
    spans = []

    def step(name, call):
        with runs.book(name, landing.env) as book:
            _, found = traced(exported, name, call)
            book.code = 0
        spans.extend(found)

    step("run-nightly", lambda: nightly(landing, lake))
    step("run-events", lambda: pipeline.run_events(landing.env))
    step("run-texts", lambda: (lake.fresh_pod(), pipeline.run_texts(landing.env)))
    step("run-retention", lambda: pipeline.run_retention(landing.env))
    step("check-freshness", lambda: check(trino, monkeypatch))

    attributes_are_of_the_list(spans)
    assert len({span.name for span in spans}) > 15  # the steps did run
    assert SECRET not in everything_in(spans)
    assert SECRET not in str(landing.dicts("SELECT * FROM pipeline_runs"))


class TestTheOtherSteps:
    def test_retention_one_span_a_phase_however_many_batches(self, landing, lake, exported, monkeypatch):
        monkeypatch.setattr(retention, "BATCH_SIZE", 1)
        old_jobs(landing, 1, 2, 3)
        nightly(landing, lake)
        _, spans = traced(exported, "run-retention", lambda: pipeline.run_retention(landing.env))
        attributes_are_of_the_list(spans)
        phases = ["select", "read landing", "read lake", "compare", "delete"]
        for name in phases:
            assert path_of(spans, one(spans, name)) == ("run-retention", name)
            assert one(spans, name).attributes["added_up"] is True
        assert len(spans) == 1 + len(phases)

    def test_the_history_by_table_and_day(self, history, landing, lake, exported):
        change(landing, 1, day(1))
        change(landing, 1, day(0))
        _, spans = traced(exported, "run-events", lambda: pipeline.run_events(landing.env))
        attributes_are_of_the_list(spans)
        days = named(spans, "day")
        assert [(d.attributes["day"], d.attributes["rows"]) for d in days] == [
            (str(day(1).date()), 1), (str(day(0).date()), 1),
        ]  # fmt: skip
        for found in days:
            assert path_of(spans, found) == ("run-events", "job_status_changes", "day")
            inside = {s.name for s in spans if s.parent and s.parent.span_id == found.context.span_id}
            assert inside == {"read landing", "write files", "commit"}

    def test_the_texts(self, text_table, landing, lake, exported):
        add_job(landing, 1)
        add_text(landing, 1)
        nightly(landing, lake)
        lake.fresh_pod()
        _, spans = traced(exported, "run-texts", lambda: pipeline.run_texts(landing.env))
        attributes_are_of_the_list(spans)
        extract = one(spans, "extract")
        assert path_of(spans, extract) == ("run-texts", "trace_text", "slice", "extract")
        assert extract.attributes["unpack_seconds"] > 0 and extract.attributes["read_seconds"] > 0

    def test_the_check_by_what_it_asks(self, landing, lake, exported, monkeypatch):
        job(landing, 1)
        nightly(landing, lake)
        trino = Trino(landing, lake)
        _, spans = traced(exported, "check-freshness", lambda: check(trino, monkeypatch))
        attributes_are_of_the_list(spans)
        for name in ("freshness", "completeness", "descriptions", "texts", "history", "cern", "sizes"):
            assert path_of(spans, one(spans, name)) == ("check-freshness", name)


class TestTrinoJoinsTheTrace:
    @pytest.fixture
    def sent(self, monkeypatch):
        headers: list[dict] = []

        class Answer:
            def raise_for_status(self):
                pass

            def json(self):
                return {"data": []}

        def post(url, data, headers, timeout):
            sent.append(dict(headers))
            return Answer()

        sent = headers
        monkeypatch.setattr(views.requests, "post", post)
        return headers

    def test_a_question_carries_the_span_it_is_asked_in(self, sent, exported):
        def ask():
            with tracing.span("completeness"):
                views.TrinoClient("http://trino:8080").run("SELECT 1")

        _, spans = traced(exported, "check-freshness", ask)
        asking = one(spans, "completeness").context
        # the last byte is the flags: sampled, and in this SDK also "the trace id is random"
        assert sent[0]["traceparent"].rsplit("-", 1)[0] == f"00-{asking.trace_id:032x}-{asking.span_id:016x}"

    def test_none_without_a_trace(self, sent):
        views.TrinoClient("http://trino:8080").run("SELECT 1")
        assert "traceparent" not in sent[0]


class Collector:
    """What stands where the cluster's collector would: keeps what is posted, answers `status`; None: takes the
    request and never answers."""

    def __init__(self, status: int | None = 200):
        collector = self
        self.status, self.posted, self.let_go = status, [], threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                collector.posted.append((self.path, body))
                if collector.status is None:
                    collector.let_go.wait(60)
                    return
                self.send_response(collector.status)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_port}/v1/traces"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.let_go.set()
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def collector():
    made: list[Collector] = []

    def make(status: int | None = 200) -> Collector:
        made.append(Collector(status))
        return made[-1]

    yield make
    for each in made:
        each.close()


def closed_port() -> str:
    with contextlib.closing(socket.socket()) as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    return f"http://127.0.0.1:{port}/v1/traces"


def some_work(env=None):
    for table in ("job_info", "trace"):
        with tracing.span(table, table=table):
            with tracing.span("slice", table=table):
                pass
    return 5


class TestSending:
    def main(self, monkeypatch, url: str) -> float:
        monkeypatch.delenv("PG_URL", raising=False)
        monkeypatch.setenv("TRACES_URL", url)
        monkeypatch.setitem(pipeline._COMMANDS, "run-events", some_work)
        began = time.monotonic()
        assert pipeline.main(["run-events"]) == 5
        return time.monotonic() - began

    def test_to_the_collector_over_http_whatever_argo_says_of_grpc(self, collector, monkeypatch):
        """Argo's controller puts its own address into every step, for gRPC."""
        ours, grpc = collector(), collector()
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", grpc.url.replace("/v1/traces", ""))
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", grpc.url.replace("/v1/traces", ""))
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "grpc")
        monkeypatch.setenv("OTEL_TRACES_SAMPLER", "always_off")
        self.main(monkeypatch, ours.url)
        assert [path for path, _ in ours.posted] == ["/v1/traces"] and grpc.posted == []
        assert b"run-events" in ours.posted[0][1] and b"job_info" in ours.posted[0][1]

    @pytest.mark.parametrize("how", ["away", "silent", "500", "503", "not a name", "not an address"])
    def test_a_collector_that_does_not_take_them(self, collector, monkeypatch, caplog, capfd, how):
        url = {
            "away": closed_port,
            "silent": lambda: collector(None).url,
            "500": lambda: collector(500).url,
            "503": lambda: collector(503).url,
            "not a name": lambda: "http://no.such.host.invalid:4318/v1/traces",
            "not an address": lambda: "nonsense",
        }[how]()
        with caplog.at_level(logging.DEBUG):
            took = self.main(monkeypatch, url)
        assert took < 10
        out = capfd.readouterr()
        said = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
        assert "Traceback" not in out.out + out.err + caplog.text
        assert len(said) == 1 and said[0].startswith("TRACE "), said
        assert not [r for r in caplog.records if r.name.startswith("opentelemetry")]

    def test_a_step_that_fails_is_not_held_up_or_changed(self, collector, monkeypatch):
        failure = RuntimeError("the step's own")

        def fails(env=None):
            raise failure

        monkeypatch.delenv("PG_URL", raising=False)
        monkeypatch.setenv("TRACES_URL", collector(None).url)
        monkeypatch.setitem(pipeline._COMMANDS, "run-events", fails)
        began = time.monotonic()
        with pytest.raises(RuntimeError) as raised:
            pipeline.main(["run-events"])
        assert raised.value is failure and time.monotonic() - began < 10
