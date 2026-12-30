"""The trace of a step: where its time goes, as spans sent to the cluster's collector by OTLP over HTTP
(https://opentelemetry.io/docs/languages/python/exporters/), under the span that Argo made for the step where
there is one (`TRACEPARENT`).

    step > table > slice > build, restore, extract, normalize, load > read old files, write files, commit

A few spans of our own and no automatic instrumentation: there is none for what takes the time here (connectorx,
dlt, pyiceberg, pyarrow), and it knows nothing of tables and slices. A few hundred spans a night, never one a job.

Off without TRACES_URL, or with OTEL_SDK_DISABLED=true: nothing of OpenTelemetry is even imported. TRACES_URL is our
own and not one of OTEL_EXPORTER_OTLP_*: Argo's controller puts its address of the collector into every step, for
gRPC, and the exporter here speaks HTTP. So no OTEL_EXPORTER_* variable is there while it is made.

Never at the cost of the step: a thread of the exporter's sends the spans, a full queue drops them, the end waits
FLUSH_SECONDS at the most, nothing here raises in production, and what goes wrong is one line.

While a trace is on, each line the program writes ends with `trace_id=... span_id=...` (`_Lines`), and the trace's
id is what the catalogue gets as `x-request-id` (pipeline.py) and the database in `application_name`.

No contents: attributes are named in ATTRIBUTES and hold numbers, times and names of the settings' and the program's
(tables, hosts, the bucket, the database); of an exception only its class is kept, and PostgreSQL's code of it, so
OpenTelemetry's own recording of exceptions (their text and stack) is never used.
"""

from __future__ import annotations

import contextlib
import functools
import logging
import os
import re
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable, Iterator, Mapping

from alice_ingest import runs

logger = logging.getLogger(__name__)

ENV_URL = "TRACES_URL"
# `service.namespace` of all that is ours in Tempo: these spans, and with time the fetcher's, the collectors', Trino's.
NAMESPACE = "alice-datalake"
# The image's digest, and after it the commit whose source a trial runs in it (hack/try-ingest.sh).
_IMAGE = re.compile(r"sha256:([0-9a-f]{12})[0-9a-f]*(?: with the source of ([0-9a-f]+))?")
# What the end of a step waits for the last spans at the most (the plan: a step is held up by 10 s at the most),
# and what one request to the collector may take, its retries included.
FLUSH_SECONDS = 5.0
REQUEST_SECONDS = 2.0

# Whom a span talks to: `peer.service`, with these names and no others, and the span is then of kind CLIENT, so that
# the service graph has an edge for it. The key is deprecated in OpenTelemetry's registry, and is what Tempo's graph
# reads (its default peer attributes: peer.service, db.name, db.system, db.system.name); `server.service.name`, its
# successor, says the same beside it.
LANDING, LAKEKEEPER, TRINO, S3 = "landing", "lakekeeper", "trino", "cyfronet-s3"
# Which setting has the address of each.
ADDRESSES = {LANDING: "PG_URL", LAKEKEEPER: "LAKEKEEPER_URI", TRINO: "TRINO_URI", S3: "S3_ENDPOINT"}
# The CronWorkflows of the chart. A run of one has its name and a suffix (`cicd.pipeline.name`).
CRONWORKFLOWS = ("ingest-nightly", "ingest-sitesonar", "ingest-maintenance")
_OF_A_CRONWORKFLOW = re.compile(f"({'|'.join(CRONWORKFLOWS)})-[a-z0-9]+")
# What Argo calls the container of a step, and hack/try-ingest.sh.
_CONTAINER = "main"
# The spans that talk to one of them, by their names; a question to Trino says it itself (views.TrinoClient). One a
# span: where two are used, the one the work is for. Most of them add up many calls (`phases`), so an edge's count
# and time are of phases, not of requests.
PEERS = {
    "find": LANDING, "build": LANDING, "find old jobs": LANDING, "read landing": LANDING, "delete": LANDING,
    "restore": S3, "read lake": S3, "compare days": S3, "read old files": S3, "write files": S3,
    "remove old load records": S3,
    "commit": LAKEKEEPER,  # the manifests go to S3 first
    "expire snapshots": LAKEKEEPER,
}
# Of those of `landing`, with the database's own attributes
# (https://opentelemetry.io/docs/specs/semconv/db/database-spans/). Trino's spans get none of them: Tempo would take
# a span with one for a database's, and not wait for Trino's own span to pair it with.
OPERATIONS = {
    "find": "SELECT", "build": "SELECT", "find old jobs": "SELECT", "read landing": "SELECT", "delete": "DELETE",
}  # fmt: skip

# What a span may say, {what the code says: the name on the span}. OpenTelemetry's name where a convention has one
# (https://opentelemetry.io/docs/specs/semconv/registry/attributes/), else ours under `alice.load.`: one list for all
# of ours (alice-k8s-agent, research/linked-signals-2026-12-30/jaeger-and-names.md).
NAMES = {
    # the step, as a task of a pipeline: the only convention that fits a workflow
    # (https://opentelemetry.io/docs/specs/semconv/cicd/cicd-spans/), and how it ended
    "pipeline": "cicd.pipeline.name", "run": "cicd.pipeline.run.id", "step": "cicd.pipeline.task.name",
    "result": "cicd.pipeline.task.run.result", "exit_code": "process.exit.code", "error": "error.type",
    # of a table, a slice or a day of the history
    "table": "db.collection.name", "day": "alice.load.day",
    # written to the lake: rows, of them those that took the place of one of the same job, and bytes
    "rows": "alice.load.rows", "there_already": "alice.load.replaced", "bytes": "alice.load.bytes",
    # whole numbers: a search over traces finds by them the slices that may have carried a job
    "first_job": "alice.load.first_job_id", "last_job": "alice.load.last_job_id",
    # read from `landing`
    "returned_rows": "db.response.returned_rows",
    # of the reading (`extract`): what its time was spent on
    "find_seconds": "alice.load.find_seconds", "parse_seconds": "alice.load.parse_seconds",
    "read_seconds": "alice.load.read_seconds", "unpack_seconds": "alice.load.unpack_seconds",
    "lake_seconds": "alice.load.lake_seconds", "rest_seconds": "alice.load.rest_seconds",
    # a span that adds up several stretches of time: its length is right, where it lies is not
    "added_up": "alice.load.added_up",
    # whom it talks to, and where that is
    "peer": "peer.service", "server_service": "server.service.name", "server_address": "server.address",
    "server_port": "server.port", "bucket": "aws.s3.bucket",
    "db_system": "db.system.name", "db_namespace": "db.namespace", "db_operation": "db.operation.name",
    "status_code": "db.response.status_code",
}  # fmt: skip
ATTRIBUTES = frozenset(NAMES.values())

_trace: _Trace | None = None
_local = threading.local()  # .phases: what `timed` adds up inside `phases()`, one a thread


def _exporter_for(url: str):
    """The seam for the tests, which keep the spans instead."""
    import requests
    from opentelemetry.exporter.otlp.proto.http import Compression
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

    session = requests.Session()
    statuses: list[int] = []  # of the collector's answers, for the one line
    session.hooks["response"].append(lambda response, **kwargs: statuses.append(response.status_code))
    with _without_the_environment():
        exporter = OTLPSpanExporter(
            endpoint=url, headers={}, timeout=REQUEST_SECONDS, compression=Compression.NoCompression, session=session
        )
    exporter.statuses = statuses
    return exporter


@contextlib.contextmanager
def _without_the_environment():
    """No OTEL_EXPORTER_* variable while the exporter is made. Argo's controller puts its own into every step, and
    the exporter reads what it is not given: headers are added to those given, empty ones too, and it takes
    certificates from there."""
    taken = {name: os.environ.pop(name) for name in list(os.environ) if name.startswith("OTEL_EXPORTER_")}
    try:
        yield
    finally:
        os.environ.update(taken)


class _Kept(logging.Handler):
    """Nothing that OpenTelemetry says goes into the log: it warns at every retry, and prints a traceback where an
    export raises. For our one line the class of what it met is kept, and no text: an answer of a collector's, or
    an address with a password, could be in it."""

    def __init__(self):
        super().__init__()
        self.met: str | None = None

    def emit(self, record):
        args = record.args if isinstance(record.args, tuple) else ()
        found = next((arg for arg in args if isinstance(arg, BaseException)), None)
        found = found or (record.exc_info[1] if record.exc_info else None)
        if self.met is None and found is not None:
            self.met = type(found).__name__


def _who(env: Mapping[str, str]) -> dict[str, str]:
    """The resource, by the conventions (https://opentelemetry.io/docs/specs/semconv/resource/service/): which
    service, which pod, which image, where. What is not known is left out."""
    # `service.namespace` for spans only, never on metrics: Prometheus builds `job` from it.
    # The name is no variable: `argoexec` runs in the same container and would take OTEL_SERVICE_NAME for its own span.
    who = {"service.name": "alice-ingest", "service.namespace": NAMESPACE}
    if image := _IMAGE.search(env.get("IMAGE") or ""):
        who["service.version"] = "+".join(filter(None, image.groups()))
    pod, namespace = env.get("HOSTNAME"), env.get("POD_NAMESPACE")
    if pod and namespace:  # as the conventions have it for Kubernetes: namespace, pod and container
        who["service.instance.id"] = f"{namespace}.{pod}.{_CONTAINER}"
    if where := env.get("DEPLOYMENT_ENVIRONMENT"):
        who["deployment.environment.name"] = where
    return who


def query_at(url: str) -> int:
    """Where the query of an address begins (its "?"), as libpq finds it; -1 without one."""
    after = url.find("://") + 3 if "://" in url else 0
    user = re.compile(r"[@/]").search(url, after)  # a user and password end at an "@" that stands before any "/"
    return url.find("?", user.end() if user and user[0] == "@" else after)


def _read_address(url: str | None) -> tuple[tuple[str, int | None] | None, str | None]:
    """((host, port), database) of an address of the settings, and nothing else of it: some hold a password."""
    import sqlalchemy as sa

    try:
        # Without the query: an "@" in an option would make another host of an address without a user.
        at = query_at(url)
        address = sa.make_url(url if at < 0 else url[:at])  # of any scheme; a "/" in a password stays in it
        host, port, database = address.host, address.port, address.database
    except Exception:
        return None, None
    return (
        (host, port) if host and re.fullmatch(r"[\w.-]{1,253}", host) else None,
        database if database and re.fullmatch(r"[\w-]{1,63}", database) else None,
    )


def _status_code(exc: BaseException) -> str | None:
    """What PostgreSQL calls what it refused (SQLSTATE), of psycopg2 and of SQLAlchemy around it: a code, no text."""
    code = getattr(getattr(exc, "orig", exc), "pgcode", None)
    return code if isinstance(code, str) and re.fullmatch(r"[0-9A-Z]{5}", code) else None


class _Trace:
    """The trace of the step under way."""

    def __init__(self, step: str, url: str, env: Mapping[str, str]):
        self.said = _Kept()
        library = logging.getLogger("opentelemetry")
        self.library = library, library.propagate
        library.addHandler(self.said)
        library.propagate = False
        try:
            self._start(step, url, env)
        except BaseException:
            self.let_go()
            raise

    def _start(self, step: str, url: str, env: Mapping[str, str]) -> None:
        from opentelemetry import trace
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider, sampling
        from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult
        from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

        class Counted(SpanExporter):
            def __init__(self, exporter):
                self.exporter, self.sent = exporter, 0

            def export(self, spans):
                result = self.exporter.export(spans)
                if result is SpanExportResult.SUCCESS:
                    self.sent += len(spans)
                return result

            def shutdown(self):
                self.exporter.shutdown()

        self.counted = Counted(_exporter_for(url))
        # ALWAYS_ON, and everything said here: no OTEL_* variable of another's thins the trace or adds to it
        # (OTEL_SDK_DISABLED, which does switch it off, is read in `begin`).
        self.provider = TracerProvider(
            # Not Resource.create(), which takes OTEL_RESOURCE_ATTRIBUTES too: on purpose, so that no variable of
            # another's puts anything on these spans. The labels that all of ours share come from `_who`: the chart.
            resource=Resource(_who(env)),
            sampler=sampling.ALWAYS_ON,
            shutdown_on_exit=False,  # it would wait 30 s at the exit for a collector that is away
        )
        self.provider.add_span_processor(
            BatchSpanProcessor(
                self.counted, max_queue_size=2048, schedule_delay_millis=5000, max_export_batch_size=512,
                export_timeout_millis=int(FLUSH_SECONDS * 1000),
            )
        )
        self.tracer = self.provider.get_tracer("alice_ingest")
        self.api = trace  # for `under` and `_ids`, which every written line asks
        self.thread = threading.current_thread()
        self.streams: tuple | None = None  # what stood where `_Lines` stand now
        #: the spans the step's own thread has open, the innermost last: a thread of dlt's hangs under that one. Put
        #: anew and never changed, so that `under` reads it without the lock
        self.open_spans: tuple = ()
        self.made = 0
        # Never taken on the way of a line that is written (`_Lines`, `under`): a thread that logs holds its handler's
        # lock there, and the handler of a signal logs in the main thread while that one may hold this lock.
        self.lock = threading.Lock()
        self.numbers: dict | None = None  # of the slice under way
        self.times: dict[str, float] = {}  # of the `extract` under way
        self.run_began: int | None = None
        self.steps: dict = {}  # of dlt, open: {name: (opened, began)}
        self.inside: dict[int, float] = {}  # {span_id: seconds of the spans under it that have ended}
        # where each of those it talks to is, as the settings have it
        read = {peer: _read_address(env.get(name)) for peer, name in ADDRESSES.items()}
        self.addresses = {peer: address for peer, (address, _) in read.items()}
        # `db.namespace` of the spans that talk to `landing`: database and schema, and the tables are all in `public`
        self.database = f"{read[LANDING][1]}|public" if read[LANDING][1] else None
        self.bucket = (env.get("S3_BUCKET") or "").split("/", 1)[0] or None  # a prefix in it is no part of the name

        carrier = {name: env[name.upper()] for name in ("traceparent", "tracestate") if env.get(name.upper())}
        run = env.get("RUN_NAME") or env.get("HOSTNAME")
        attributes = {"step": step, "run": run}
        if of_a := _OF_A_CRONWORKFLOW.fullmatch(run or ""):
            attributes["pipeline"] = of_a[1]
        self.root = self.open(step, attributes, parent=TraceContextTextMapPropagator().extract(carrier))

    def under(self, parent=None):
        """The context a new span goes into: the current span's, or in a thread without one the innermost span the
        step's own thread has open."""
        if parent is None and not self.api.get_current_span().get_span_context().is_valid and (spans := self.open_spans):
            parent = self.api.set_span_in_context(spans[-1])
        return parent

    def start(self, name: str, attributes: Mapping, parent, start_time: int | None = None):
        from opentelemetry.trace import SpanKind

        # (`peer=None`: this time the span of that name asks nobody)
        if peer := attributes["peer"] if "peer" in attributes else PEERS.get(name):
            attributes = {**attributes, "peer": peer, "server_service": peer}
            if where := self.addresses.get(peer):
                attributes["server_address"], attributes["server_port"] = where
            if peer == S3:
                attributes["bucket"] = self.bucket
            if peer == LANDING:
                database = {"db_system": "postgresql", "db_namespace": self.database, "db_operation": OPERATIONS.get(name)}
                attributes |= database
                if name == "read landing" and (table := attributes.get("table")):
                    name = f"SELECT {table}"  # one kind of statement on one table: the conventions' name for it
        span = self.tracer.start_span(
            name, context=parent, kind=SpanKind.CLIENT if peer else SpanKind.INTERNAL, attributes=_checked(attributes),
            start_time=start_time,
        )  # fmt: skip
        with self.lock:
            self.made += 1
        return span

    def open(self, name: str, attributes: Mapping, parent=None):
        """A span that is the current one until it is closed."""
        from opentelemetry import context, trace

        parent = self.under(parent)
        span = self.start(name, attributes, parent)
        token = context.attach(trace.set_span_in_context(span, parent))
        if threading.current_thread() is self.thread:
            with self.lock:
                self.open_spans = (*self.open_spans, span)
        return span, token

    def close(self, opened, error: str | None = None) -> None:
        from opentelemetry import context

        span, token = opened
        try:
            if error:
                _mark(span, error)
            self.end(span)
        finally:  # whatever becomes of the span, nothing else may go under it
            context.detach(token)
            with self.lock:
                self.open_spans = tuple(other for other in self.open_spans if other is not span)

    def end(self, span, end_time: int | None = None) -> None:
        span.end(end_time)
        if span.parent:
            with self.lock:
                self.inside[span.parent.span_id] = self.inside.get(span.parent.span_id, 0.0) + _length(span)

    def record(self, name: str, attributes: Mapping, start_time: int, end_time: int) -> None:
        """A span of what is over: never the current one."""
        self.end(self.start(name, attributes, self.under(), start_time), end_time)

    def finish(self, code: int | None, error: str | None) -> bool:
        """Closes what is open, sends what is left; returns whether that is still going on."""
        for opened, _ in reversed(list(self.steps.values())):  # a step of dlt's that never said it ended
            self.close(opened, "_OTHER")  # the conventions' word for a failure without a class
        if code is not None:
            self.root[0].set_attributes(_checked({"exit_code": code}))
        self.root[0].set_attributes(_checked({"result": "failure" if code or error else "success"}))
        self.close(self.root, error or (f"exit {code}" if code else None))  # red without raising: the exit says so

        def send() -> None:
            try:
                self.provider.shutdown()
            except Exception as exc:  # or the thread would print it
                self.said.met = self.said.met or type(exc).__name__

        flush = threading.Thread(target=send, name="trace", daemon=True)
        flush.start()
        flush.join(FLUSH_SECONDS)
        lost = self.made - self.counted.sent
        runs.add("", "spans", self.made)
        runs.add("", "spans_not_sent", lost)
        if lost:
            answers = getattr(self.counted.exporter, "statuses", [])
            why = f"HTTP {answers[-1]}" if answers and answers[-1] >= 300 else self.said.met
            why = why or f"not sent within {FLUSH_SECONDS:.0f} s"
            logger.warning("TRACE %d of %d spans not sent, the step is as without it: %s", lost, self.made, why)
        return flush.is_alive()

    def let_go(self) -> None:
        library, propagate = self.library
        library.removeHandler(self.said)
        library.propagate = propagate


class _Lines:
    """sys.stdout or sys.stderr while a trace is on: each line ends with the ids of the span it was written in, by the
    names OpenTelemetry has for logs that are not OTLP
    (https://opentelemetry.io/docs/specs/otel/compatibility/logging_trace_context/). One place for our prints, for
    `logging` and for dlt's logger, which keeps the stderr it saw when it was made. OpenTelemetry's own integration
    (opentelemetry-instrumentation-logging 0.67b2) marks `logging`'s records only, through a format of its own that
    dlt's handler does not take, and finds no span in a thread of dlt's.

    Each row that says something gets them, not only the first of a write: the check prints several `KEY=value` lines
    at once, and in the log every row is an entry of its own, a traceback's too. Nothing is held back: each write
    goes on at once. Whatever goes wrong here, it goes on as it came."""

    def __init__(self, stream):
        self.stream = stream
        # A thread's own: `begun`, part of its line is written and not yet the end; `inside`, it is in `write`.
        self.thread = threading.local()

    def __getattr__(self, name: str):  # flush, fileno, isatty, encoding, buffer and the rest are the stream's own
        return getattr(self.stream, name)

    def write(self, text: str) -> int:
        written = text
        try:
            if not getattr(self.thread, "inside", False):  # or what is written while the ids are looked up asks again
                self.thread.inside = True
                try:
                    written = self._marked(text)
                finally:
                    self.thread.inside = False
        except Exception:
            written = text
        self.stream.write(written)
        return len(text)

    def _marked(self, text: str) -> str:
        begun = getattr(self.thread, "begun", False)
        if text:
            self.thread.begun = not text.endswith("\n")
        if "\n" not in text or not (ids := _ids()):
            return text
        *rows, rest = text.split("\n")  # the first may end a row that an earlier write began
        for at, row in enumerate(rows):
            if row.strip("\r") or (at == 0 and begun):
                end = "\r" if row.endswith("\r") else ""  # before it, or a terminal writes the ids over the line
                rows[at] = row.removesuffix("\r") + ids + end
        return "\n".join([*rows, rest])

    def writelines(self, lines: Iterable[str]) -> None:
        for line in lines:
            self.write(line)


def _ids() -> str:
    """Of the span that what is written now belongs to, as `span` finds it; "" without a trace."""
    if (trace := _trace) is None:
        return ""
    context = trace.api.get_current_span(trace.under()).get_span_context()
    if not context.is_valid:  # the root is closed, and what is said about sending it is still the step's
        context = trace.root[0].get_span_context()
    return f" trace_id={context.trace_id:032x} span_id={context.span_id:016x}"


def _length(span) -> float:
    return (span.end_time - span.start_time) / 1e9


def _mark(span, error: str) -> None:
    """Failed, as the conventions have it: `error.type`, and a status that does not say it again
    (https://opentelemetry.io/docs/specs/semconv/general/recording-errors/)."""
    from opentelemetry.trace import Status, StatusCode

    span.set_attributes(_checked({"error": error}))
    span.set_status(Status(StatusCode.ERROR))


def _checked(attributes: Mapping) -> dict:
    """Those of NAMES that have a value, under their names on a span. Another is an error in the tests (runs.STRICT)."""
    if runs.STRICT and (unknown := set(attributes) - NAMES.keys()):
        raise ValueError(f"{sorted(unknown)} is no attribute of the trace (tracing.NAMES)")
    return {NAMES[name]: value for name, value in attributes.items() if name in NAMES and value is not None}


@contextlib.contextmanager
def _quietly(what: str) -> Iterator[None]:
    """Nothing of the trace raises into the step; in the tests it does, or nothing would be found."""
    try:
        yield
    except Exception as exc:
        if runs.STRICT:
            raise
        logger.debug("TRACE %s: %s", what, type(exc).__name__)


def begin(step: str, env: Mapping[str, str]) -> None:
    """The provider and the root span, under `TRACEPARENT`, and the ids on what is written from here on; nothing
    without TRACES_URL."""
    global _trace
    if _trace is not None or not (url := env.get(ENV_URL)):  # one trace a process: a second would mark the lines twice
        return
    # The SDK's own switch, read as it reads it. It would record nothing, and the step would still keep an id for the
    # logbook and send `traceparent` to Trino, for a trace that is nowhere.
    if os.environ.get("OTEL_SDK_DISABLED", "").strip().lower() == "true":
        logger.warning("TRACE off: OTEL_SDK_DISABLED is set")
        return
    try:
        _trace = _Trace(step, url, env)
        _trace.streams = sys.stdout, sys.stderr
        sys.stdout, sys.stderr = _Lines(sys.stdout), _Lines(sys.stderr)
    except Exception as exc:
        logger.warning("TRACE not made, the step goes on without it: %s", type(exc).__name__)


def end(code: int | None, error: str | None) -> None:
    """Closes the root and sends what is left, for FLUSH_SECONDS at the most, and puts the streams back. `code`,
    `error`: as the logbook's (runs.how_it_ended)."""
    global _trace
    if (trace := _trace) is None:
        return
    at_work = False
    try:
        if error:  # Python prints the traceback when the trace is over: this line is the one with its ids
            logger.warning("TRACE step failed: %s", error)
        at_work = trace.finish(code, error)
    except Exception as exc:
        logger.warning("TRACE not sent, the step is as without it: %s", type(exc).__name__)
    finally:
        _trace = None
        if trace.streams:
            sys.stdout, sys.stderr = trace.streams
        if not at_work:  # else what it still says stays out of the log
            trace.let_go()


def trace_of() -> _Trace | None:
    """The trace under way, for the tests."""
    return _trace


def trace_id() -> str | None:
    """Of the step under way, for the logbook."""
    if (trace := _trace) is None:
        return None
    with _quietly("trace_id"):
        return format(trace.root[0].get_span_context().trace_id, "032x")
    return None


def headers() -> dict[str, str]:
    """`traceparent` of the current span, for whoever is asked to join the trace (views.TrinoClient)."""
    carrier: dict[str, str] = {}
    if _trace:
        with _quietly("headers"):
            from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

            TraceContextTextMapPropagator().inject(carrier)
    return carrier


def failed(error: str) -> None:
    """Marks the span under way as failed: for what is caught and said, not raised. `error`: the class."""
    if _trace:
        with _quietly("failed"):
            from opentelemetry import trace

            _mark(trace.get_current_span(), error)


@contextlib.contextmanager
def span(name: str, **attributes) -> Iterator:
    """A child of the current span; in a thread without one, of the innermost span the step has open."""
    if (trace := _trace) is None:
        yield None
        return
    opened = None
    with _quietly(name):
        opened = trace.open(name, attributes)
    try:
        yield opened[0] if opened else None
    except BaseException as exc:
        if opened:
            with _quietly(name):
                if (code := _status_code(exc)) and "db.system.name" in opened[0].attributes:
                    opened[0].set_attributes(_checked({"status_code": code}))
                trace.close(opened, type(exc).__name__)
        raise
    else:
        if opened:
            with _quietly(name):
                trace.close(opened)


@contextlib.contextmanager
def portion(name: str, **attributes) -> Iterator[None]:
    """A span that gathers what is written inside it (`wrote`): a slice of a load, a day of the history."""
    if (trace := _trace) is None:
        yield
        return
    with trace.lock:
        before, trace.numbers = trace.numbers, {}
    try:
        with span(name, **attributes) as opened:
            try:
                yield
            finally:
                if opened:
                    with _quietly(name):
                        with trace.lock:
                            found = dict(trace.numbers)
                        opened.set_attributes(found)
    finally:
        with trace.lock:
            trace.numbers = before


def wrote(**numbers: int | None) -> None:
    """Of the portion under way: `rows`, `there_already` and `bytes` add up; `first_job` is the lowest, `last_job`
    the highest."""
    if (trace := _trace) is None:
        return
    with _quietly("wrote"):
        found = _checked(numbers)
        with trace.lock:
            if trace.numbers is None:
                return
            for name, value in found.items():
                joined = {NAMES["first_job"]: min, NAMES["last_job"]: max}.get(name, lambda a, b: a + b)
                trace.numbers[name] = joined(trace.numbers[name], value) if name in trace.numbers else value


def past(name: str, start: datetime, end: datetime, **attributes) -> None:
    """A span of what is over already."""
    if (trace := _trace) is None:
        return
    with _quietly(name):
        trace.record(name, attributes, _ns(start), _ns(end))


def _ns(moment: datetime) -> int:
    return int(moment.timestamp() * 1e9)


def _adding(trace: _Trace, what: str, table: str | None) -> tuple[dict, object]:
    """Where the time of `what` is added up: a phase of `phases()`, which becomes a span, one a table where it is told;
    else an attribute of the `extract` under way."""
    phases = getattr(_local, "phases", None)
    return (trace.times, what) if phases is None else (phases, (what, table))


def _add(trace: _Trace, what: str, began: float, table: str | None = None) -> None:
    try:  # by itself and not with _quietly: once a description
        times, key = _adding(trace, what, table)
        times[key] = times.get(key, 0.0) + time.perf_counter() - began
    except Exception:
        if runs.STRICT:
            raise


@contextlib.contextmanager
def timed(what: str, table: str | None = None) -> Iterator[None]:
    """Adds the time spent inside to `what`: a span of `phases()`, or an attribute of the `extract` under way. With a
    `table`, a span of its own for it."""
    if (trace := _trace) is None:
        yield
        return
    began = time.perf_counter()
    try:
        yield
    finally:
        _add(trace, what, began, table)


def took(what: str, seconds: float) -> None:
    """Adds a stretch of time that was measured here to `what`, as `timed` does."""
    if (trace := _trace) is None:
        return
    with _quietly(what):
        times, key = _adding(trace, what, None)
        times[key] = times.get(key, 0.0) + seconds


def note(span, **attributes) -> None:
    """Of a span that is open (what `span` gave), what is known once it has done its work; nothing without a trace."""
    if span is not None:
        with _quietly("note"):
            span.set_attributes(_checked(attributes))


def timing(what: str, function: Callable) -> Callable:
    """`function` with its calls timed under `what`; itself when nothing is traced."""
    if (trace := _trace) is None:
        return function

    @functools.wraps(function)  # dlt reads a map's signature
    def timed_calls(*args, **kwargs):
        began = time.perf_counter()
        try:
            return function(*args, **kwargs)
        finally:
            _add(trace, what, began)

    return timed_calls


def timed_each(what: str, items: Iterable) -> Iterable:
    """`items`, the making of each timed under `what`."""
    return items if _trace is None else _timed_each(_trace, what, iter(items))


def _timed_each(trace: _Trace, what: str, items: Iterator) -> Iterator:
    end = object()
    while True:
        began = time.perf_counter()
        item = next(items, end)
        _add(trace, what, began)
        if item is end:
            return
        held = [item]
        del item  # none is kept here while it is used (lake.replace_rows)
        yield held.pop()


@contextlib.contextmanager
def phases(**of_each) -> Iterator[None]:
    """What `timed` adds up in here, in this thread, becomes one span each at the end, however often the same was
    done: one a phase of a pass, not one a batch. Laid one after the other from the start (`added_up`). `of_each`:
    attributes of every one of them."""
    if _trace is None:
        yield
        return
    outer = getattr(_local, "phases", None)
    found = _local.phases = {}
    at = datetime.now(timezone.utc)
    try:
        yield
    finally:
        _local.phases = outer
        with _quietly("phases"):
            for (name, table), seconds in found.items():
                until = at + timedelta(seconds=seconds)
                past(name, at, until, **{**of_each, "added_up": True, **({"table": table} if table else {})})
                at = until


def dlt_hooks() -> dict:
    """Arguments for `dlt.pipeline`: its progress monitor (https://dlthub.com/docs/general-usage/pipeline#monitor-
    the-loading-progress), which dlt tells when each step of a run starts and ends. So `extract`, `normalize` and
    `load` are spans while they happen, and what happens inside them hangs under them; read afterwards from
    `pipeline.last_trace` they could have no children."""
    if _trace is None:
        return {}
    with _quietly("dlt_hooks"):
        from dlt.common.runtime.collector import NullCollector

        class Steps(NullCollector):
            def on_start_trace_step(self, trace, step, pipeline):
                _step_began(step)

            def on_end_trace_step(self, trace, step, pipeline, step_info, send_state):
                with _quietly("step"):  # that it failed, never what it says about it
                    _step_ended(step.step, bool(step.step_exception))

        return {"progress": Steps()}
    return {}


def _step_began(name: str) -> None:
    if (trace := _trace) is None:
        return
    with _quietly(name):
        if name == "run":
            trace.run_began = time.time_ns()
            return
        if name == "extract":
            if trace.run_began:  # what `run` does before: set up, and at first the state taken back from the lake
                trace.record("prepare", {}, trace.run_began, time.time_ns())
                trace.run_began = None
            trace.times = {}
        trace.steps[name] = trace.open(name, {}), time.perf_counter()


def _step_ended(name: str, failed: bool) -> None:
    if (trace := _trace) is None or name not in trace.steps:
        return
    with _quietly(name):
        opened, began = trace.steps.pop(name)
        step = opened[0]
        if name == "extract":
            found = {f"{what}_seconds": round(seconds, 6) for what, seconds in trace.times.items()}
            rest = time.perf_counter() - began - sum(trace.times.values())
            step.set_attributes(_checked({**found, "rest_seconds": round(rest, 6)}))
        if name == "load":  # beside what has a span of its own under it
            rest = (time.time_ns() - step.start_time) / 1e9 - trace.inside.get(step.get_span_context().span_id, 0.0)
            step.set_attributes(_checked({"rest_seconds": round(rest, 6)}))
        trace.close(opened, "_OTHER" if failed else None)
