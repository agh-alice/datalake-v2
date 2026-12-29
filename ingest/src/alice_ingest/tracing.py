"""The trace of a step: where its time goes, as spans sent to the cluster's collector by OTLP over HTTP
(https://opentelemetry.io/docs/languages/python/exporters/), under the span that Argo made for the step where
there is one (`TRACEPARENT`).

    step > table > slice > build, restore, extract, normalize, load > read old files, write files, commit

A few spans of our own and no automatic instrumentation: there is none for what takes the time here (connectorx,
dlt, pyiceberg, pyarrow), and it knows nothing of tables and slices. A few hundred spans a night, never one a job.

Off without TRACES_URL: nothing of OpenTelemetry is even imported. The variable is our own and not one of
OTEL_EXPORTER_OTLP_*: Argo's controller puts its address of the collector into every step, for gRPC, and the
exporter here speaks HTTP. So everything the exporter would read from the environment is given to it.

Never at the cost of the step: a thread of the exporter's sends the spans, a full queue drops them, the end waits
FLUSH_SECONDS at the most, nothing here raises in production, and what goes wrong is one line.

No contents: attributes are named in ATTRIBUTES and hold numbers, times and table names; of an exception only its
class is kept, so OpenTelemetry's own recording of exceptions (their text and stack) is never used.
"""

from __future__ import annotations

import contextlib
import functools
import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable, Iterator, Mapping

from alice_ingest import runs

logger = logging.getLogger(__name__)

ENV_URL = "TRACES_URL"
# What the end of a step waits for the last spans at the most (the plan: a step is held up by 10 s at the most),
# and what one request to the collector may take, its retries included.
FLUSH_SECONDS = 5.0
REQUEST_SECONDS = 2.0

ATTRIBUTES = frozenset({
    # of the step
    "step", "run", "exit_code", "error",
    # of a table, a slice or a day of the history
    "table", "day", "rows", "there_already", "bytes", "first_job", "last_job",
    # of the reading (`extract`): what its time was spent on
    "find_seconds", "parse_seconds", "read_seconds", "unpack_seconds", "rest_seconds",
    # a span that adds up several stretches of time: its length is right, where it lies is not
    "added_up",
})  # fmt: skip

_trace: _Trace | None = None
_local = threading.local()  # .phases: what `timed` adds up inside `phases()`, one a thread


def _exporter_for(url: str):
    """The seam for the tests, which keep the spans instead."""
    import requests
    from opentelemetry.exporter.otlp.proto.http import Compression
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter

    return OTLPSpanExporter(
        endpoint=url, timeout=REQUEST_SECONDS, compression=Compression.NoCompression, session=requests.Session()
    )


class _Kept(logging.Handler):
    """The first thing OpenTelemetry says goes into our one line, and nothing of it into the log: it warns at
    every retry, and prints a traceback where an export raises."""

    def __init__(self):
        super().__init__()
        self.first: str | None = None

    def emit(self, record):
        if self.first is None and record.levelno >= logging.WARNING:
            self.first = record.getMessage().partition("\n")[0][:200]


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
        # ALWAYS_ON, and everything said here: no OTEL_* variable of another's turns the trace off.
        self.provider = TracerProvider(
            resource=Resource.create({"service.name": env.get("OTEL_SERVICE_NAME") or "alice-ingest"}),
            sampler=sampling.ALWAYS_ON,
            shutdown_on_exit=False,  # it would wait 30 s at the exit for a collector that is away
        )
        self.provider.add_span_processor(
            BatchSpanProcessor(self.counted, max_queue_size=2048, schedule_delay_millis=5000, max_export_batch_size=512)
        )
        self.tracer = self.provider.get_tracer("alice_ingest")
        self.thread = threading.current_thread()
        #: the spans the step's own thread has open, the innermost last: a thread of dlt's hangs under that one
        self.open_spans: list = []
        self.made = 0
        self.lock = threading.Lock()
        self.numbers: dict | None = None  # of the slice under way
        self.times: dict[str, float] = {}  # of the `extract` under way
        self.run_began: int | None = None
        self.steps: dict = {}  # of dlt, open: {name: (opened, began)}

        carrier = {name: env[name.upper()] for name in ("traceparent", "tracestate") if env.get(name.upper())}
        attributes = {"step": step}
        if run := env.get("RUN_NAME") or env.get("HOSTNAME"):
            attributes["run"] = run
        self.root = self.open(step, attributes, parent=TraceContextTextMapPropagator().extract(carrier))

    def open(self, name: str, attributes: Mapping, parent=None, start_time: int | None = None):
        from opentelemetry import context, trace

        if parent is None and not trace.get_current_span().get_span_context().is_valid and self.open_spans:
            parent = trace.set_span_in_context(self.open_spans[-1])
        span = self.tracer.start_span(name, context=parent, attributes=_checked(attributes), start_time=start_time)
        token = context.attach(trace.set_span_in_context(span, parent))
        if threading.current_thread() is self.thread:
            self.open_spans.append(span)
        with self.lock:
            self.made += 1
        return span, token

    def close(self, opened, error: str | None = None, end_time: int | None = None) -> None:
        from opentelemetry import context
        from opentelemetry.trace import Status, StatusCode

        span, token = opened
        if error:
            span.set_attribute("error", error)
            span.set_status(Status(StatusCode.ERROR, error))
        span.end(end_time)
        context.detach(token)
        if span in self.open_spans:
            self.open_spans.remove(span)

    def finish(self, code: int | None, error: str | None) -> None:
        for opened, _ in reversed(list(self.steps.values())):  # a step of dlt's that never said it ended
            self.close(opened, error)
        if code is not None:
            self.root[0].set_attribute("exit_code", code)
        self.close(self.root, error or (f"exit {code}" if code else None))
        flush = threading.Thread(target=self.provider.shutdown, name="trace", daemon=True)
        flush.start()
        flush.join(FLUSH_SECONDS)
        lost = self.made - self.counted.sent
        runs.put("", "spans", self.made)
        runs.put("", "spans_not_sent", lost)
        if lost:
            why = self.said.first or f"not sent within {FLUSH_SECONDS:.0f} s"
            logger.warning("TRACE %d of %d spans not sent, the step is as without it: %s", lost, self.made, why)

    def let_go(self) -> None:
        library, propagate = self.library
        library.removeHandler(self.said)
        library.propagate = propagate


def _checked(attributes: Mapping) -> dict:
    """Those of ATTRIBUTES that have a value. Another name is an error in the tests (runs.STRICT)."""
    if runs.STRICT and (unknown := set(attributes) - ATTRIBUTES):
        raise ValueError(f"{sorted(unknown)} is no attribute of the trace (tracing.ATTRIBUTES)")
    return {name: value for name, value in attributes.items() if name in ATTRIBUTES and value is not None}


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
    """The provider and the root span, under `TRACEPARENT`; nothing without TRACES_URL."""
    global _trace
    if not (url := env.get(ENV_URL)):
        return
    try:
        _trace = _Trace(step, url, env)
    except Exception as exc:
        logger.warning("TRACE not made, the step goes on without it: %s", type(exc).__name__)


def end(code: int | None, error: str | None) -> None:
    """Closes the root and sends what is left, for FLUSH_SECONDS at the most."""
    global _trace
    if (trace := _trace) is None:
        return
    try:
        trace.finish(code, error)
    except Exception as exc:
        logger.warning("TRACE not sent, the step is as without it: %s", type(exc).__name__)
    finally:
        _trace = None
        trace.let_go()


def trace_id() -> str | None:
    """Of the step under way, for the logbook."""
    return format(_trace.root[0].get_span_context().trace_id, "032x") if _trace else None


def headers() -> dict[str, str]:
    """`traceparent` of the current span, for whoever is asked to join the trace (views.TrinoClient)."""
    carrier: dict[str, str] = {}
    if _trace:
        from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

        TraceContextTextMapPropagator().inject(carrier)
    return carrier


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
    before, trace.numbers = trace.numbers, {}
    with span(name, **attributes) as opened:
        try:
            yield
        finally:
            found, trace.numbers = trace.numbers, before
            if opened:
                with _quietly(name):
                    opened.set_attributes(found)


def wrote(**numbers: int | Callable[[], int]) -> None:
    """Of the portion under way: `rows`, `there_already` and `bytes` add up; `first_job` is the lowest, `last_job`
    the highest. What has to be worked out is given as a function, as to `runs.add`."""
    if (trace := _trace) is None or trace.numbers is None:
        return
    with _quietly("wrote"):
        found = {name: value() if callable(value) else value for name, value in numbers.items()}
        with trace.lock:
            for name, value in _checked(found).items():
                joined = {"first_job": min, "last_job": max}.get(name, lambda a, b: a + b)
                trace.numbers[name] = joined(trace.numbers[name], value) if name in trace.numbers else value


def past(name: str, start: datetime, end: datetime, **attributes) -> None:
    """A span of what is over already."""
    if (trace := _trace) is None:
        return
    with _quietly(name):
        opened = trace.open(name, attributes, start_time=_ns(start))
        trace.close(opened, end_time=_ns(end))


def _ns(moment: datetime) -> int:
    return int(moment.timestamp() * 1e9)


def _adding(trace: _Trace) -> dict[str, float]:
    found = getattr(_local, "phases", None)
    return trace.times if found is None else found


def _add(trace: _Trace, what: str, began: float) -> None:
    times = _adding(trace)
    times[what] = times.get(what, 0.0) + time.perf_counter() - began


@contextlib.contextmanager
def timed(what: str) -> Iterator[None]:
    """Adds the time spent inside to `what`: a span of `phases()`, or an attribute of the `extract` under way."""
    if (trace := _trace) is None:
        yield
        return
    began = time.perf_counter()
    try:
        yield
    finally:
        _add(trace, what, began)


def timing(what: str, function: Callable) -> Callable:
    """`function` with its calls timed under `what`; itself when nothing is traced."""
    if (trace := _trace) is None:
        return function

    @functools.wraps(function)  # dlt reads a map's signature
    def timed_calls(*args):
        began = time.perf_counter()
        try:
            return function(*args)
        finally:
            _add(trace, what, began)

    return timed_calls


def timed_each(what: str, items: Iterable) -> Iterable:
    """`items`, the making of each timed under `what`."""
    return items if _trace is None else _timed_each(what, iter(items))


def _timed_each(what: str, items: Iterator) -> Iterator:
    end = object()
    while True:
        with timed(what):
            item = next(items, end)
        if item is end:
            return
        yield item
        del item  # or it is held while the next one is made (lake.replace_rows)


@contextlib.contextmanager
def phases() -> Iterator[None]:
    """What `timed` adds up in here, in this thread, becomes one span each at the end, however often the same was
    done: one a phase of a pass, not one a batch. Laid one after the other from the start (`added_up`)."""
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
            for name, seconds in found.items():
                until = at + timedelta(seconds=seconds)
                past(name, at, until, added_up=True)
                at = until


def dlt_hooks() -> dict:
    """Arguments for `dlt.pipeline`: its progress monitor (https://dlthub.com/docs/general-usage/pipeline#monitor-
    the-loading-progress), which dlt tells when each step of a run starts and ends. So `extract`, `normalize` and
    `load` are spans while they happen, and what happens inside them hangs under them; read afterwards from
    `pipeline.last_trace` they could have no children."""
    if _trace is None:
        return {}
    from dlt.common.runtime.collector import NullCollector

    class Steps(NullCollector):
        def on_start_trace_step(self, trace, step, pipeline):
            _step_began(step)

        def on_end_trace_step(self, trace, step, pipeline, step_info, send_state):
            _step_ended(step.step)

    return {"progress": Steps()}


def _step_began(name: str) -> None:
    if (trace := _trace) is None:
        return
    with _quietly(name):
        if name == "run":
            trace.run_began = time.time_ns()
            return
        if name == "extract":
            if trace.run_began:  # what `run` did before: the state and schema it takes back from the lake
                trace.close(trace.open("restore", {}, start_time=trace.run_began))
                trace.run_began = None
            trace.times = {}
        trace.steps[name] = trace.open(name, {}), time.perf_counter()


def _step_ended(name: str) -> None:
    if (trace := _trace) is None or name not in trace.steps:
        return
    with _quietly(name):
        opened, began = trace.steps.pop(name)
        if name == "extract":
            found = {f"{what}_seconds": round(seconds, 6) for what, seconds in trace.times.items()}
            rest = time.perf_counter() - began - sum(trace.times.values())
            opened[0].set_attributes(_checked({**found, "rest_seconds": round(rest, 6)}))
        trace.close(opened)
