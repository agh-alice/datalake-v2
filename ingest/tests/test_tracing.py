"""The trace of a step (tracing.py): step > table > slice > what takes the time, under Argo's span where there is
one, sent by OTLP over HTTP, and never at the cost of the step."""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
import socket
import subprocess
import sys
import threading
import time
import weakref
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import requests
import sqlalchemy as sa
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from test_completeness import Trino, check, job
from test_events import SITES_DDL, change, day, history  # noqa: F401  (history: a fixture)
from test_ingest import JDL, NOW, add_jdl, add_job, clock, nightly  # noqa: F401  (clock: autouse)
from test_trace_text import add_text, old_jobs, text_table  # noqa: F401  (text_table: a fixture)
from test_trace_usage import add_usage, usage_table  # noqa: F401  (usage_table: a fixture)

from alice_ingest import lake as lake_tables
from alice_ingest import completeness, events, fill, maintenance, pipeline, retention, runs, texts, tracing, views
from alice_ingest.maintenance import run_trino_table_maintenance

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


PEERS = {"landing", "lakekeeper", "trino", "cyfronet-s3"}


def attributes_are_of_the_list(spans) -> None:
    for span in spans:
        assert set(span.attributes) <= tracing.ATTRIBUTES, (span.name, set(span.attributes) - tracing.ATTRIBUTES)
        # a span that talks to another is a CLIENT and names it; only `landing` is called a database
        peer = span.attributes.get("peer.service")
        assert (span.kind.name == "CLIENT") == (peer is not None), (span.name, span.kind)
        assert span.attributes.get("server.service.name") == peer, span.name  # its successor, beside it
        assert peer in {None, *PEERS}, (span.name, peer)
        assert ("db.system.name" in span.attributes) == (peer == "landing"), span.name
        assert not span.events, span.name  # where OpenTelemetry would put an exception's text and stack


class TestOff:
    def test_without_an_address_nothing_happens(self):
        tracing.begin("run-nightly", {"TRACEPARENT": PARENT, "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://x:4317"})
        assert tracing.trace_id() is None and tracing.dlt_hooks() == {}
        with tracing.span("anything", rows=1):
            tracing.wrote(rows=1)
        same = len
        assert tracing.timing("parse", same) is same  # the data's way is not touched
        tracing.past("anything", datetime.now(timezone.utc), datetime.now(timezone.utc))
        tracing.end(0, None)

    @pytest.mark.parametrize("parent", [None, PARENT], ids=["alone", "under Argo's"])
    def test_the_sdks_own_switch(self, monkeypatch, caplog, exported, parent):
        """OTEL_SDK_DISABLED=true: the SDK would record nothing, and a step would keep the id of a trace that is
        not there."""
        monkeypatch.setenv("OTEL_SDK_DISABLED", " True ")  # as the SDK reads it
        with caplog.at_level(logging.WARNING):
            tracing.begin("run-events", {**ON, **({"TRACEPARENT": parent} if parent else {})})
            assert tracing.trace_id() is None and tracing.dlt_hooks() == {}
            with tracing.span("job_status_changes", table="job_status_changes"):
                pass
            tracing.end(0, None)
        assert [r.getMessage() for r in caplog.records] == ["TRACE off: OTEL_SDK_DISABLED is set"]
        assert not exported.get_finished_spans()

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


class TestWhoSendsThem:
    """The resource, by OpenTelemetry's conventions (https://opentelemetry.io/docs/specs/semconv/resource/service/):
    what Grafana and Jaeger group and filter by."""

    IMAGE = "ghcr.io/agh-alice/datalake-v2-ingest@sha256:" + "0123456789abcdef" * 4
    OURS = {"service.name": "alice-ingest", "service.namespace": "alice-datalake"}

    def resource(self, exported, **env) -> dict:
        _, spans = traced(exported, "run-events", lambda: None, {**ON, **env})
        return dict(one(spans, "run-events").resource.attributes)

    def test_the_service_the_pod_the_image_and_the_environment(self, exported):
        found = self.resource(
            exported, IMAGE=self.IMAGE, HOSTNAME="ingest-nightly-1-run-events-2", POD_NAMESPACE="datalake-orchestration",
            DEPLOYMENT_ENVIRONMENT="development",
        )  # fmt: skip
        assert found == {
            **self.OURS, "service.version": "0123456789ab",
            "service.instance.id": "datalake-orchestration.ingest-nightly-1-run-events-2.main",
            "deployment.environment.name": "development",
        }  # fmt: skip

    def test_a_trial_runs_other_code_than_its_image_has(self, exported):
        found = self.resource(exported, IMAGE=f"{self.IMAGE} with the source of abc1234 with changes")
        assert found["service.version"] == "0123456789ab+abc1234"

    def test_what_is_not_known_is_not_said(self, exported):
        assert self.resource(exported, IMAGE="alice-ingest:dev", HOSTNAME="a-laptop") == self.OURS


# Every name a span may carry: OpenTelemetry's where a convention has one, else ours under `alice.load.`
# (alice-k8s-agent, research/linked-signals-2026-12-30/jaeger-and-names.md: one list for all of ours).
THEIRS = {
    "aws.s3.bucket", "cicd.pipeline.name", "cicd.pipeline.run.id", "cicd.pipeline.task.name",
    "cicd.pipeline.task.run.result", "db.collection.name", "db.namespace", "db.operation.name",
    "db.response.returned_rows", "db.response.status_code", "db.system.name", "error.type", "peer.service",
    "process.exit.code", "server.address", "server.port", "server.service.name",
}  # fmt: skip
OURS = {
    f"alice.load.{name}"
    for name in (
        "day", "added_up", "rows", "replaced", "bytes", "first_job_id", "last_job_id",
        "find_seconds", "parse_seconds", "read_seconds", "unpack_seconds", "lake_seconds", "rest_seconds",
    )
}  # fmt: skip


def test_the_names_are_the_conventions_or_ours():
    assert tracing.ATTRIBUTES == THEIRS | OURS | {"trino.query_id"}  # Trino's own, as its spans have it


def test_every_span_that_talks_to_landing_says_what_it_does():
    assert {name for name, peer in tracing.PEERS.items() if peer == tracing.LANDING} == set(tracing.OPERATIONS)


class TestTheRoot:
    def test_under_the_span_of_argo(self, exported):
        _, spans = traced(exported, "run-events", lambda: None, {**ON, "TRACEPARENT": PARENT, "RUN_NAME": "night-1"})
        root = one(spans, "run-events")
        assert format(root.context.trace_id, "032x") == "0af7651916cd43dd8448eb211c80319c"
        assert format(root.parent.span_id, "016x") == "b7ad6b7169203331"
        assert dict(root.attributes) == {
            "cicd.pipeline.task.name": "run-events", "cicd.pipeline.run.id": "night-1",
            "cicd.pipeline.task.run.result": "success", "process.exit.code": 0,
        }  # fmt: skip
        assert root.resource.attributes["service.name"] == "alice-ingest"

    @pytest.mark.parametrize(
        ("run", "cronworkflow"),
        [
            ("ingest-nightly-1798601400", "ingest-nightly"), ("ingest-maintenance-x7k2q", "ingest-maintenance"),
            ("ingest-sitesonar-1798601400", "ingest-sitesonar"), ("ingest-manual-x7k2q", None), ("try-ingest-101500", None),
        ],
    )  # fmt: skip
    def test_the_cronworkflow_of_the_run(self, exported, run, cronworkflow):
        _, spans = traced(exported, "run-events", lambda: None, {**ON, "RUN_NAME": run})
        assert one(spans, "run-events").attributes.get("cicd.pipeline.name") == cronworkflow

    def test_the_cronworkflows_are_the_chart_s(self):
        chart = Path(__file__).parents[2] / "envs/prod/orchestration/templates/ingest-cronworkflows.yaml"
        assert set(re.findall(r"^  name: (ingest-[a-z]+)$", chart.read_text(), re.M)) == set(tracing.CRONWORKFLOWS)

    def test_a_root_of_its_own_without_one(self, exported):
        tracing.begin("run-events", {**ON, "OTEL_SERVICE_NAME": "another"})
        trace_id = tracing.trace_id()
        tracing.end(0, None)
        root = one(exported.get_finished_spans(), "run-events")
        assert root.parent is None and format(root.context.trace_id, "032x") == trace_id
        assert root.resource.attributes["service.name"] == "alice-ingest"  # said by the program, by no variable

    def test_a_step_that_fails_says_so_by_its_class(self, exported):
        def fails():
            with tracing.span("table", table="job_info"):
                raise ValueError(f"/alice/cern.ch/user/{SECRET}")

        with pytest.raises(ValueError):
            traced(exported, "run-nightly", fails)
        spans = exported.get_finished_spans()
        for name in ("run-nightly", "table"):
            span = one(spans, name)
            assert span.attributes["error.type"] == "ValueError" and not span.status.is_ok
            assert span.status.description is None  # not said twice, as the conventions have it
        assert SECRET not in everything_in(spans)
        attributes_are_of_the_list(spans)

    def test_an_attribute_that_is_not_in_the_list(self, exported):
        with pytest.raises(ValueError, match="no attribute of the trace"):
            traced(exported, "run-nightly", lambda: tracing.span("x", user="me").__enter__())

    def test_past(self, exported):
        start = datetime(2026, 12, 29, 2, 0, tzinfo=timezone.utc)
        _, spans = traced(exported, "s", lambda: tracing.past("then", start, start + timedelta(seconds=3), rows=2))
        then = one(spans, "then")
        assert (seconds(then), then.start_time, dict(then.attributes)) == (3.0, int(start.timestamp() * 1e9), {"alice.load.rows": 2})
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
            (slice_,) = [s for s in named(spans, "slice") if s.attributes["db.collection.name"] == table]
            assert path_of(spans, slice_) == ("run-nightly", table, "slice")
            found = dict(slice_.attributes)
            names = ("alice.load.rows", "alice.load.replaced", "alice.load.first_job_id", "alice.load.last_job_id")
            assert [found[name] for name in names] == [3, 0, 3, 9]
            assert {type(found[name]) for name in names} == {int}
            assert found["alice.load.bytes"] > 0
            parts = {s.name: s for s in spans if s.parent and s.parent.span_id == slice_.context.span_id}
            assert set(parts) == {"build", "prepare", "extract", "normalize", "load"}, table
            # The parts of a slice add up to its duration.
            whole, together = seconds(slice_), sum(seconds(part) for part in parts.values())
            assert whole * 0.95 - 0.1 <= together <= whole * 1.001, (table, whole, together)
            extract = parts["extract"].attributes
            assert extract["alice.load.find_seconds"] > 0 and extract["alice.load.rest_seconds"] > 0
            assert sum(v for k, v in extract.items() if k.endswith("_seconds")) == pytest.approx(
                seconds(parts["extract"]), rel=0.05
            )
            assert ("alice.load.parse_seconds" in extract) == (table == "mon_jdls_parsed")
            # the reading is measured where it is by itself, and `rest` then means the same for each of them
            assert ("alice.load.read_seconds" in extract) == (table != "mon_jdls_parsed")
            # dlt loads in a thread of its own: what happens there hangs under the load all the same.
            in_load = [s for s in spans if s.parent and s.parent.span_id == parts["load"].context.span_id]
            assert sorted(s.name for s in in_load) == ["commit", "read old files", "write files"], table

    def test_the_reading_where_it_can_be_measured_alone(self, landing, lake, exported, monkeypatch):
        """connectorx brings a slice in one piece: its own span, from the question to the rows. Descriptions come in
        pieces between being parsed: no span of their reading, which is what `rest` of the extract says."""
        monkeypatch.setattr(pipeline, "SLICE_ROWS", dict.fromkeys(pipeline.SLICE_ROWS, 2))
        for job_id in (1, 2, 3):
            add_job(landing, job_id)
        spans = self.load(landing, lake, exported)
        reads = [s for s in spans if s.name in ("SELECT job_info", "SELECT trace", "SELECT mon_jdls")]
        found = [(s.attributes["db.collection.name"], s.attributes["db.response.returned_rows"]) for s in reads]
        assert found == [("job_info", 2), ("job_info", 1), ("trace", 2), ("trace", 1)]
        for read in reads:
            (extract,) = [s for s in named(spans, "extract") if s.context.span_id == read.parent.span_id]
            assert extract.attributes["alice.load.read_seconds"] == pytest.approx(seconds(read), abs=0.01)
            finds = [s for s in named(spans, "find") if s.parent.span_id == extract.context.span_id]
            assert max(s.end_time for s in finds) <= read.start_time < read.end_time <= extract.end_time

    def test_never_one_span_a_job(self, landing, lake, exported):
        add_job(landing, 1)
        self.load(landing, lake, exported)  # from here on the lake has tables to ask
        add_job(landing, 2)
        few = len(self.load(landing, lake, exported, INGEST_REREAD_SINCE=str(NOW - timedelta(days=2))))
        for job_id in range(3, 60):
            add_job(landing, job_id)
        many = len(self.load(landing, lake, exported, INGEST_REREAD_SINCE=str(NOW - timedelta(days=2))))
        assert many == few  # one slice a table either way

    def test_a_slice_has_its_own_numbers(self, landing, lake, exported, monkeypatch):
        monkeypatch.setattr(pipeline, "SLICE_ROWS", dict.fromkeys(pipeline.SLICE_ROWS, 2))
        for job_id in range(1, 6):
            add_job(landing, job_id)
        spans = self.load(landing, lake, exported)
        slices = [s for s in named(spans, "slice") if s.attributes["db.collection.name"] == "job_info"]
        names = ("alice.load.rows", "alice.load.first_job_id", "alice.load.last_job_id")
        found = [tuple(s.attributes[name] for name in names) for s in slices]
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
    def test_retention_one_span_a_phase_and_table_however_many_batches(self, landing, lake, exported, monkeypatch):
        monkeypatch.setattr(retention, "BATCH_SIZE", 1)
        old_jobs(landing, 1, 2, 3)
        nightly(landing, lake)
        _, spans = traced(exported, "run-retention", lambda: pipeline.run_retention(landing.env))
        attributes_are_of_the_list(spans)
        root = one(spans, "run-retention")
        assert all(span.parent.span_id == root.context.span_id for span in spans if span is not root)
        phases = [(span.name, span.attributes.get("db.collection.name")) for span in spans if span is not root]
        in_landing = ("job_info", "trace", "mon_jdls")
        in_the_lake = ("job_info", "trace", "mon_jdls_parsed")
        assert sorted(phases, key=str) == sorted(
            [
                ("find old jobs", None), ("delete", None),  # one question, and one transaction, over all tables
                *((f"SELECT {table}", table) for table in in_landing), *(("compare", table) for table in in_landing),
                *(("read lake", table) for table in in_the_lake),
            ],
            key=str,
        )  # fmt: skip
        assert all(span.attributes["alice.load.added_up"] for span in spans if span is not root)

    def test_the_history_by_table_and_day(self, history, landing, lake, exported):
        change(landing, 1, day(1))
        change(landing, 1, day(0))
        _, spans = traced(exported, "run-events", lambda: pipeline.run_events(landing.env))
        attributes_are_of_the_list(spans)
        days = named(spans, "day")
        assert [(d.attributes["alice.load.day"], d.attributes["alice.load.rows"]) for d in days] == [
            (str(day(1).date()), 1), (str(day(0).date()), 1),
        ]  # fmt: skip
        for found in days:
            assert path_of(spans, found) == ("run-events", "job_status_changes", "day")
            inside = {s.name for s in spans if s.parent and s.parent.span_id == found.context.span_id}
            assert inside == {"SELECT job_status_changes", "write files", "commit"}

    def test_the_texts(self, text_table, landing, lake, exported):
        add_job(landing, 1)
        add_text(landing, 1)
        nightly(landing, lake)
        lake.fresh_pod()
        _, spans = traced(exported, "run-texts", lambda: pipeline.run_texts(landing.env))
        attributes_are_of_the_list(spans)
        extract = one(spans, "extract")
        assert path_of(spans, extract) == ("run-texts", "trace_text", "slice", "extract")
        build = one(spans, "build")  # the texts' resource asks `landing` nothing when it is made
        assert (build.kind.name, "peer.service" in build.attributes) == ("INTERNAL", False)
        read = one(spans, "SELECT trace_text")
        assert read.parent.span_id == extract.context.span_id
        assert (read.attributes["db.collection.name"], read.attributes["db.response.returned_rows"]) == ("trace_text", 1)
        assert extract.attributes["alice.load.unpack_seconds"] > 0 and extract.attributes["alice.load.read_seconds"] > 0

    def test_a_reading_of_the_texts_that_fails(self, text_table, landing, lake, exported, monkeypatch):
        def fails(url, wanted, most):
            raise RuntimeError(f"no reading for {SECRET}")

        monkeypatch.setattr(texts, "_read", fails)
        add_job(landing, 1)
        add_text(landing, 1)
        nightly(landing, lake)
        lake.fresh_pod()
        with pytest.raises(Exception):
            traced(exported, "run-texts", lambda: pipeline.run_texts(landing.env))
        spans = exported.get_finished_spans()
        assert one(spans, "SELECT trace_text").attributes["error.type"] == "RuntimeError"
        assert SECRET not in everything_in(spans)

    def test_the_check_by_what_it_asks(self, landing, lake, exported, monkeypatch):
        job(landing, 1)
        nightly(landing, lake)
        trino = Trino(landing, lake)
        _, spans = traced(exported, "check-freshness", lambda: check(trino, monkeypatch))
        attributes_are_of_the_list(spans)
        sections = ("freshness", "completeness", "descriptions", "texts", "history", "cern", "companions", "columns", "sizes")
        for name in sections:
            assert path_of(spans, one(spans, name)) == ("check-freshness", name)


class TestWhomASpanTalksTo:
    """Kind CLIENT and `peer.service`, so that the service graph has an edge
    (https://grafana.com/docs/tempo/latest/metrics-from-traces/service_graphs/)."""

    def whom(self, spans) -> set:
        found = (s for s in spans if s.kind.name == "CLIENT")
        return {(s.name, s.attributes["peer.service"], s.attributes.get("db.collection.name")) for s in found}

    def database(self, spans) -> set:
        names = ("db.system.name", "db.namespace", "db.operation.name")
        return {(s.name, *(s.attributes.get(n) for n in names)) for s in spans if s.attributes.get("peer.service") == "landing"}

    def test_a_load(self, landing, lake, exported):
        add_job(landing, 1)
        _, spans = traced(exported, "run-nightly", lambda: nightly(landing, lake), {**ON, "PG_URL": landing.url})
        assert not named(spans, "read lake")  # nothing there yet to read: the catalogue alone was asked
        add_job(landing, 2)
        _, spans = traced(exported, "run-nightly", lambda: nightly(landing, lake), {**ON, "PG_URL": landing.url})
        attributes_are_of_the_list(spans)
        whom = self.whom(spans)
        for table in ("job_info", "trace", "mon_jdls"):  # landing's names
            assert {("build", "landing", table), ("find", "landing", table)} <= whom
        for table in ("job_info", "trace", "mon_jdls_parsed"):  # the lake's
            assert {
                ("commit", "lakekeeper", table), ("read old files", "cyfronet-s3", table), ("write files", "cyfronet-s3", table),
            } <= whom  # fmt: skip
        assert {
            ("restore", "cyfronet-s3", None), ("remove old load records", "cyfronet-s3", None),
            ("read lake", "cyfronet-s3", "job_info"),  # what the lake knows of the jobs that were read
        } <= whom  # fmt: skip
        assert {(system, namespace, operation) for _, system, namespace, operation in self.database(spans)} == {
            ("postgresql", f"{landing.name}|public", "SELECT")
        }
        assert {("SELECT job_info", "landing", "job_info"), ("SELECT trace", "landing", "trace")} <= whom
        others = {s.name for s in spans if s.kind.name != "CLIENT"}
        assert others == {
            "run-nightly", "job_info", "trace", "mon_jdls_parsed", "slice", "prepare", "extract", "normalize", "load",
        }  # fmt: skip

    def test_the_history_and_a_table_taken_whole(self, history, landing, lake, exported):
        change(landing, 1, day(0))
        landing.execute(SITES_DDL)
        landing.execute("INSERT INTO site_names VALUES ('ALICE::FZK::HTC', 'FZK')")
        env = {**ON, "PG_URL": landing.url}
        _, spans = traced(exported, "run-events", lambda: pipeline.run_events(landing.env), env)
        attributes_are_of_the_list(spans)
        history_of = "job_status_changes"
        assert {
            ("SELECT job_status_changes", "landing", history_of),
            ("compare days", "cyfronet-s3", history_of), ("write files", "cyfronet-s3", history_of),
            ("commit", "lakekeeper", history_of),
            ("SELECT site_names", "landing", "site_names"), ("write files", "cyfronet-s3", "site_names"),
        } <= self.whom(spans)  # fmt: skip
        _, spans = traced(exported, "run-events", lambda: pipeline.run_events(landing.env), env)
        assert ("read lake", "cyfronet-s3", "site_names") in self.whom(spans)  # to see whether it says the same

    def test_retention_reads_the_lake_only_where_it_has_something_to_ask(self, landing, lake, exported):
        old_jobs(landing, 1)
        landing.execute("DELETE FROM mon_jdls")  # no description of any old job
        nightly(landing, lake)
        _, spans = traced(exported, "run-retention", lambda: pipeline.run_retention(landing.env))
        read = {s.attributes["db.collection.name"] for s in named(spans, "read lake")}
        assert read == {"job_info", "trace"}

    def test_retention_deletes(self, landing, lake, exported):
        old_jobs(landing, 1)
        nightly(landing, lake)
        env = {**ON, "PG_URL": landing.url}
        _, spans = traced(exported, "run-retention", lambda: pipeline.run_retention(landing.env), env)
        found = self.database(spans)
        assert ("delete", "postgresql", f"{landing.name}|public", "DELETE") in found
        assert ("SELECT mon_jdls", "postgresql", f"{landing.name}|public", "SELECT") in found

    def test_the_weekly_maintenance_commits_to_the_catalogue(self, landing, lake, exported, monkeypatch):
        add_job(landing, 1)
        nightly(landing, lake)
        monkeypatch.setattr(maintenance, "load_iceberg_catalog", lambda env: lake.catalog())
        _, spans = traced(exported, "run-maintenance", lambda: maintenance.run(landing.env))
        attributes_are_of_the_list(spans)
        assert ("expire snapshots", "lakekeeper", "job_info") in self.whom(spans)

    @pytest.mark.parametrize(
        "url", [f"postgresql://{SECRET}:{SECRET}@landing:5432/mon_data", f"host=landing password={SECRET}", f"nonsense {SECRET}"]
    )
    def test_of_the_address_only_the_database_s_name(self, exported, url):
        def ask():
            with tracing.span("build", table="job_info"):
                pass

        _, spans = traced(exported, "run-nightly", ask, {**ON, "PG_URL": url})
        assert SECRET not in everything_in(spans)
        read = url.startswith("postgresql")
        found = one(spans, "build").attributes
        assert [found.get(name) for name in ("db.namespace", "server.address", "server.port")] == (
            ["mon_data|public", "landing", 5432] if read else [None, None, None]
        )

    def test_an_at_in_an_option_makes_no_other_host(self, exported):
        env = {**ON, "PG_URL": "postgresql://landing-rw:5432/mon_data?options=-c%20app.x%3Da@other"}

        def ask():
            with tracing.span("build", table="job_info"):
                pass

        _, spans = traced(exported, "run-nightly", ask, env)
        found = one(spans, "build").attributes
        assert (found["server.address"], found["server.port"], found["db.namespace"]) == ("landing-rw", 5432, "mon_data|public")

    def test_each_at_the_address_of_the_settings(self, exported):
        env = {
            **ON, "PG_URL": f"postgresql://u:{SECRET}@landing-rw:5432/mon_data", "S3_BUCKET": "the-lake/warehouse",  # as in production: a bucket and a prefix in it
            "LAKEKEEPER_URI": "http://lakekeeper.datalake-storage.svc:8181", "TRINO_URI": "http://trino:8080",
            "S3_ENDPOINT": "https://s3p.cloud.cyfronet.pl",
        }  # fmt: skip

        def ask():
            for name in ("build", "commit", "write files"):
                with tracing.span(name, table="job_info"):
                    pass
            with tracing.span("SELECT", peer=tracing.TRINO):
                pass

        _, spans = traced(exported, "run-nightly", ask, env)
        names = ("server.address", "server.port", "aws.s3.bucket")
        found = {span.attributes["peer.service"]: [span.attributes.get(n) for n in names] for span in spans if span.kind.name == "CLIENT"}
        assert found == {
            "landing": ["landing-rw", 5432, None], "lakekeeper": ["lakekeeper.datalake-storage.svc", 8181, None],
            "trino": ["trino", 8080, None], "cyfronet-s3": ["s3p.cloud.cyfronet.pl", None, "the-lake"],
        }  # fmt: skip
        assert SECRET not in everything_in(spans)

    @pytest.mark.parametrize("through", ["psycopg2", "SQLAlchemy"])
    def test_what_postgresql_refused_by_its_code(self, landing, exported, through):
        def ask():
            with tracing.span("read landing", table="job_info"):
                if through == "psycopg2":
                    landing.execute("SELECT * FROM no_such_table")
                else:
                    engine = sa.create_engine(sa.make_url(landing.url).set(drivername="postgresql+psycopg2"))
                    try:
                        with engine.connect() as conn:
                            conn.execute(sa.text("SELECT * FROM no_such_table"))
                    finally:
                        engine.dispose()

        with pytest.raises(Exception):
            traced(exported, "run-events", ask)
        found = one(exported.get_finished_spans(), "SELECT job_info").attributes
        assert found["db.response.status_code"] == "42P01" and found["error.type"] in ("UndefinedTable", "ProgrammingError")


QUERY = "20270101_023135_00042_ab3de"


class TestAQuestionToTrino:
    @pytest.fixture
    def sent(self, monkeypatch):
        headers: list[dict] = []

        class Answer:
            def raise_for_status(self):
                pass

            def json(self):
                return {"id": QUERY, "data": []}

        def post(url, data, headers, timeout):
            sent.append(dict(headers))
            return Answer()

        sent = headers
        monkeypatch.setattr(views.requests, "post", post)
        return headers

    def test_it_is_a_span_of_its_own_and_has_trino_s_number_of_it(self, sent, exported):
        def ask():
            with tracing.span("completeness"):
                views.TrinoClient("http://trino:8080").run("SELECT 1")

        _, spans = traced(exported, "check-freshness", ask)
        asked = one(spans, "SELECT")
        # Trino's spans make a trace of their own, found by the number: with them the night's was too large to open
        assert "traceparent" not in sent[0]
        assert path_of(spans, asked) == ("check-freshness", "completeness", "SELECT")
        # no db.*: on the map Tempo would make a database of it, beside the `trino` that the others talk to
        assert (asked.kind.name, dict(asked.attributes)) == (
            "CLIENT", {"peer.service": "trino", "server.service.name": "trino", "trino.query_id": QUERY},
        )  # fmt: skip

    def test_one_that_trino_refuses_has_its_number_too(self, exported, monkeypatch):
        class Answer:
            def raise_for_status(self):
                pass

            def json(self):
                return {"id": QUERY, "error": {"errorName": "SYNTAX_ERROR", "message": SECRET}}

        monkeypatch.setattr(views.requests, "post", lambda *a, **k: Answer())

        def ask():
            with contextlib.suppress(views.TrinoQueryError):
                views.TrinoClient("http://trino:8080").run("SELECT 1")

        _, spans = traced(exported, "check-freshness", ask)
        found = one(spans, "SELECT").attributes
        assert (found["trino.query_id"], found["error.type"]) == (QUERY, "TrinoQueryError")
        assert SECRET not in everything_in(spans)

    @pytest.mark.parametrize("odd", [None, 5, "", f"{SECRET} of another form", ["a"]])
    def test_what_is_no_number_of_trino_s_stays_out(self, exported, monkeypatch, odd):
        class Answer:
            def raise_for_status(self):
                pass

            def json(self):
                return {"id": odd, "data": [[1]]}

        monkeypatch.setattr(views.requests, "post", lambda *a, **k: Answer())
        rows, spans = traced(exported, "check-freshness", lambda: views.TrinoClient("http://trino:8080").run("SELECT 1"))
        assert rows == [[1]] and "trino.query_id" not in one(spans, "SELECT").attributes
        assert SECRET not in everything_in(spans)

    @pytest.mark.parametrize(
        ("sql", "name"),
        [
            ("  with x as (SELECT 1) SELECT * FROM x", "SELECT"), ("SHOW TABLES FROM lake.alice", "SHOW"),
            ("ALTER TABLE lake.alice.trace EXECUTE optimize", "ALTER"), ("CREATE OR REPLACE VIEW v AS SELECT 1", "CREATE"),
            (f"{SECRET} of another kind", "QUERY"), ("", "QUERY"),
        ],
    )  # fmt: skip
    def test_a_question_is_named_by_what_it_does(self, sent, exported, sql, name):
        _, spans = traced(exported, "check-freshness", lambda: views.TrinoClient("http://trino:8080").run(sql))
        assert [span.name for span in spans] == [name, "check-freshness"]
        assert SECRET not in everything_in(spans)

    @pytest.mark.parametrize(
        ("error", "missing_ok", "failed"),
        [("TABLE_NOT_FOUND", True, False), ("SCHEMA_NOT_FOUND", True, False), ("TABLE_NOT_FOUND", False, True),
         ("PERMISSION_DENIED", True, True)],
    )  # fmt: skip
    def test_a_table_that_may_be_missing(self, exported, monkeypatch, error, missing_ok, failed):
        class Answer:
            def raise_for_status(self):
                pass

            def json(self):
                return {"error": {"errorName": error}}

        monkeypatch.setattr(views.requests, "post", lambda *a, **k: Answer())

        def ask():
            with pytest.raises(views.TrinoQueryError, match=error):  # the caller hears it either way
                views.TrinoClient("http://trino:8080").run("SELECT 1", missing_ok=missing_ok)

        _, spans = traced(exported, "check-freshness", ask)
        asked = one(spans, "SELECT")
        assert (asked.status.status_code.name == "ERROR", "error.type" in asked.attributes) == (failed, failed)

    def test_who_expects_that_says_so(self, monkeypatch):
        told = []

        class NothingThere:
            def run(self, sql, missing_ok=False):
                told.append((sql, missing_ok))
                if "lake.alice" not in sql:
                    return [["2026-12-28", 1, 1]] if "landing" in sql else [[0]]  # landing has a day of its history
                raise views.TrinoQueryError("TABLE_NOT_FOUND: not (yet)")

        client = NothingThere()
        assert texts.ask(client).texts == 0
        assert fill.ask(client, "job_info") is None
        assert completeness.ask_done(client, day(1).date()) is None
        history = events.TABLES[0]
        monkeypatch.setattr(events, "there", lambda kind: "SELECT 1")
        events.ask(client, history, datetime(2026, 12, 29, 2, 0))
        optional = next(table for table, spec in views.TABLE_SPECS.items() if spec.optional)
        required = next(table for table, spec in views.TABLE_SPECS.items() if not spec.optional)
        for table in (optional, required):
            with pytest.raises(views.TrinoQueryError):
                views.check_table_drift(client, table, views.TABLE_SPECS[table])
        said = [(sql, ok) for sql, ok in told if "lake.alice" in sql]
        assert [ok for _, ok in said] == [True, True, True, True, True, False], said

    def test_a_question_that_fails(self, sent, exported, monkeypatch):
        monkeypatch.setattr(views.requests, "post", lambda *a, **k: (_ for _ in ()).throw(requests.ConnectionError(SECRET)))

        def ask():
            with contextlib.suppress(requests.ConnectionError):
                views.TrinoClient("http://trino:8080").run("SELECT 1")

        _, spans = traced(exported, "check-freshness", ask)
        assert one(spans, "SELECT").attributes["error.type"] == "ConnectionError"
        assert SECRET not in everything_in(spans)

    def test_none_without_a_trace(self, sent):
        views.TrinoClient("http://trino:8080").run("SELECT 1")
        assert "traceparent" not in sent[0]


class Collector:
    """What stands where the cluster's collector would: keeps what is posted, answers `status`; None: takes the
    request and never answers."""

    def __init__(self, status: int | None = 200, reason: str | None = None):
        collector = self
        self.status, self.posted, self.headers, self.let_go = status, [], [], threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                collector.posted.append((self.path, body))
                collector.headers.append({name.lower(): value for name, value in self.headers.items()})
                if collector.status is None:
                    collector.let_go.wait(60)
                    return
                self.send_response(collector.status, reason)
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

    def make(status: int | None = 200, reason: str | None = None) -> Collector:
        made.append(Collector(status, reason))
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


@pytest.fixture
def production(monkeypatch):
    """As in production: whatever goes wrong in the trace is swallowed."""
    monkeypatch.setattr(runs, "STRICT", False)


def broken(*args, **kwargs):
    raise RuntimeError(f"broken {SECRET}")


class TestNothingOfItEndsAStep:
    """What stands where a step would end by it: in `main` before the book is opened, in each question to Trino,
    where a pipeline of dlt's is made, and in the middle of a load."""

    def test_trace_id(self, exported, production, monkeypatch):
        tracing.begin("run-events", ON)
        monkeypatch.setattr(tracing._trace, "root", None)
        assert tracing.trace_id() is None
        monkeypatch.undo()
        tracing._trace = None

    def test_the_hooks_of_dlt(self, exported, production, monkeypatch):
        tracing.begin("run-nightly", ON)
        steps = tracing.dlt_hooks()["progress"]
        steps.on_end_trace_step(None, object(), None, None, False)  # a dlt that says it another way
        monkeypatch.setitem(sys.modules, "dlt.common.runtime.collector", None)  # or has no such module
        assert tracing.dlt_hooks() == {}
        tracing.end(0, None)

    def test_the_timers(self, exported, production, monkeypatch):
        tracing.begin("run-nightly", ON)
        monkeypatch.setattr(tracing, "_adding", broken)
        with tracing.timed("find"):
            pass
        timed = tracing.timing("parse", lambda record, extra=0: record + extra)
        assert timed(1, extra=2) == 3  # by name, too
        tracing.end(0, None)

    def test_what_is_timed_is_let_go_before_it_is_used(self, exported):
        class Thing:
            pass

        def made():
            yield Thing()
            yield Thing()

        def go():
            items = tracing.timed_each("read old files", made())
            first = next(items)
            kept = weakref.ref(first)
            del first
            assert kept() is None  # or lake.replace_rows would hold a piece twice
            list(items)

        traced(exported, "run-nightly", go)

    def test_a_span_that_cannot_end_takes_nothing_with_it(self, exported, production, monkeypatch):
        def go():
            with tracing.span("first"):
                monkeypatch.setattr(tracing.trace_of().open_spans[-1], "end", broken)
            tracing.past("then", datetime.now(timezone.utc), "no time")
            with tracing.span("second"):
                pass

        _, spans = traced(exported, "run-nightly", go)
        assert path_of(spans, one(spans, "second")) == ("run-nightly", "second")
        assert not named(spans, "then")

    @pytest.mark.parametrize("how", ["raises", "hangs"])
    def test_a_shutdown_that_does_not_go_well(self, production, monkeypatch, capfd, caplog, how):
        let_go = threading.Event()

        class Shutdown(Kept):
            def shutdown(self):
                if how == "raises":
                    broken()
                let_go.wait(30)

        monkeypatch.setattr(tracing, "_exporter_for", lambda url: Shutdown())
        monkeypatch.setattr(tracing, "FLUSH_SECONDS", 0.5)
        library = logging.getLogger("opentelemetry")
        tracing.begin("run-nightly", ON)
        began = time.monotonic()
        tracing.end(0, None)
        assert time.monotonic() - began < 5
        assert "Exception in thread" not in capfd.readouterr().err
        if how == "hangs":
            assert library.propagate is False  # it is still at work, and what it says stays out of the log
            library.propagate = True
            library.handlers.clear()
        let_go.set()


class TestNothingOfAnothersGetsIn:
    def test_no_setting_of_the_environment(self, collector, monkeypatch):
        """Argo's controller puts its own into every step; the pipeline's are the ones it is given."""
        ours = collector()
        for name, value in {
            "OTEL_EXPORTER_OTLP_HEADERS": "x-another=1", "OTEL_EXPORTER_OTLP_TRACES_HEADERS": "x-another=2",
            "OTEL_EXPORTER_OTLP_CERTIFICATE": "/nowhere/ca.crt", "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION": "gzip",
            "OTEL_RESOURCE_ATTRIBUTES": f"user={SECRET}", "OTEL_SERVICE_NAME": "another",
        }.items():  # fmt: skip
            monkeypatch.setenv(name, value)
        before = dict(os.environ)
        tracing.begin("run-events", {"TRACES_URL": ours.url})
        assert dict(tracing.trace_of().provider.resource.attributes) == {
            "service.name": "alice-ingest", "service.namespace": "alice-datalake",
        }  # fmt: skip
        tracing.end(0, None)
        ((_, body),) = ours.posted
        assert b"run-events" in body  # and not zipped
        (headers,) = ours.headers
        assert "x-another" not in headers and "content-encoding" not in headers
        assert dict(os.environ) == before  # taken away only while the exporter is made

    @pytest.mark.parametrize(
        ("how", "expected"), [("500", "HTTP 500"), ("503", "HTTP 503"), ("away", "ConnectionError")]
    )
    def test_of_what_opentelemetry_says_only_the_class_or_the_status(
        self, collector, monkeypatch, caplog, how, expected
    ):
        url = closed_port() if how == "away" else collector(int(how), reason=SECRET).url
        tracing.begin("run-events", {"TRACES_URL": url})
        with caplog.at_level(logging.WARNING):
            tracing.end(0, None)
        (line,) = [r.getMessage() for r in caplog.records if r.name == "alice_ingest.tracing"]
        assert line.endswith(f": {expected}"), line
        assert SECRET not in line and "127.0.0.1" not in line


class TestWhatFailedSaysSo:
    def status(self, spans, name: str) -> tuple:
        span = one(spans, name)
        return span.status.is_ok, span.attributes.get("error.type")

    def test_a_step_of_dlt(self, landing, lake, exported, monkeypatch):
        def fails(table, data):
            raise RuntimeError(f"no commit for {SECRET}")

        monkeypatch.setattr(lake_tables, "replace_rows", fails)
        add_job(landing, 1)
        with pytest.raises(Exception):
            traced(exported, "run-nightly", lambda: nightly(landing, lake))
        spans = exported.get_finished_spans()
        assert not one(spans, "load").status.is_ok and one(spans, "load").attributes["error.type"] == "_OTHER"
        assert one(spans, "extract").status.is_ok or one(spans, "extract").status.status_code.name == "UNSET"
        assert SECRET not in everything_in(spans)

    def test_a_statement_of_the_maintenance(self, exported):
        from test_maintenance import ScriptedTrinoClient

        client = ScriptedTrinoClient(
            {
                'SELECT count(*) FROM lake.alice."trace$files"': [[[2]], [[2]]],
                "ALTER TABLE lake.alice.trace EXECUTE optimize": [[]],
                "ALTER TABLE lake.alice.trace EXECUTE expire_snapshots(retention_threshold => '7d')": [
                    views.TrinoQueryError(f"no {SECRET}")
                ],
                "ALTER TABLE lake.alice.trace EXECUTE remove_orphan_files(retention_threshold => '7d')": [[]],
            }
        )
        _, spans = traced(exported, "run-trino-maintenance", lambda: run_trino_table_maintenance(client, "trace"))
        assert self.status(spans, "expire_snapshots") == (False, "TrinoQueryError")
        assert self.status(spans, "optimize")[1] is None and self.status(spans, "remove_orphan_files")[1] is None
        assert SECRET not in everything_in(spans)

    def test_a_section_of_the_check_that_could_not_ask(self, landing, lake, exported, monkeypatch):
        job(landing, 1)
        nightly(landing, lake)
        trino = Trino(landing, lake)
        asked = trino.run

        def away(sql, **told):
            if "$snapshots" in sql or "jdl_parse_ok" in sql or "readable_metrics" in sql:
                raise requests.exceptions.ConnectionError(SECRET)
            return asked(sql)

        trino.run = away
        _, spans = traced(exported, "check-freshness", lambda: check(trino, monkeypatch))
        for name in ("freshness", "descriptions", "columns"):
            assert self.status(spans, name) == (False, "ConnectionError"), name
        assert self.status(spans, "completeness")[1] is None
        assert SECRET not in everything_in(spans)

    @pytest.mark.parametrize(
        ("raised", "code", "error"),
        [(SystemExit("another run"), 1, "SystemExit"), (SystemExit(0), 0, None), (SystemExit(3), 3, "SystemExit")],
    )
    def test_system_exit_as_the_logbook_reads_it(self, exported, monkeypatch, raised, code, error):
        def leaves(env=None):
            raise raised

        monkeypatch.delenv("PG_URL", raising=False)
        monkeypatch.setenv("TRACES_URL", ON["TRACES_URL"])
        monkeypatch.setitem(pipeline._COMMANDS, "run-events", leaves)
        with pytest.raises(SystemExit):
            pipeline.main(["run-events"])
        root = one(exported.get_finished_spans(), "run-events")
        assert (root.attributes.get("process.exit.code"), root.attributes.get("error.type")) == (code, error)
        assert root.status.status_code.name == ("UNSET" if code == 0 else "ERROR")
        assert root.attributes["cicd.pipeline.task.run.result"] == ("success" if code == 0 else "failure")

    def test_a_red_step_without_an_exception(self, exported):
        tracing.begin("check-freshness", ON)
        tracing.end(3, None)
        root = one(exported.get_finished_spans(), "check-freshness")
        assert root.status.status_code.name == "ERROR" and root.attributes["error.type"] == "exit 3"
        assert root.attributes["cicd.pipeline.task.run.result"] == "failure"


class TestTheParts:
    def test_load_adds_up_too_and_what_run_does_before_is_prepare(self, landing, lake, exported):
        add_job(landing, 1)
        _, spans = traced(exported, "run-nightly", lambda: nightly(landing, lake))
        for slice_ in named(spans, "slice"):
            parts = {s.name: s for s in spans if s.parent and s.parent.span_id == slice_.context.span_id}
            assert set(parts) == {"build", "prepare", "extract", "normalize", "load"}
            load = parts["load"]
            inside = sum(seconds(s) for s in spans if s.parent and s.parent.span_id == load.context.span_id)
            assert inside + load.attributes["alice.load.rest_seconds"] == pytest.approx(seconds(load), rel=0.05)

    def test_the_rows_of_a_day_that_the_lake_keeps(self, history, landing, lake, exported):
        change(landing, 1, day(1))
        change(landing, 2, day(1) + timedelta(hours=1))
        traced(exported, "run-events", lambda: pipeline.run_events(landing.env))
        landing.execute("DELETE FROM job_status_changes WHERE job_id = 2")
        change(landing, 3, day(1) + timedelta(hours=2))
        _, spans = traced(exported, "run-events", lambda: pipeline.run_events(landing.env))
        (of_the_history,) = [s for s in named(spans, "day") if s.attributes["db.collection.name"] == "job_status_changes"]
        assert of_the_history.attributes["alice.load.rows"] == 3  # two of landing's and one that only the lake has
        inside = [s.name for s in spans if s.parent and s.parent.span_id == of_the_history.context.span_id]
        assert {"read old files", "write files"} <= set(inside)

    def test_site_sonar_has_the_steps_too(self, exported, monkeypatch):
        import alice_ingest.sitesonar as sitesonar

        made = []

        class Stop(Exception):
            pass

        def pipeline_of(**kwargs):
            made.append(kwargs)
            raise Stop

        monkeypatch.setattr(sitesonar.dlt, "pipeline", pipeline_of)
        monkeypatch.setattr(sitesonar, "configure_dlt", lambda env: None)
        tracing.begin("run-sitesonar", ON)
        with pytest.raises(Stop):
            sitesonar.run({})
        tracing.end(0, None)
        assert "progress" in made[0]
