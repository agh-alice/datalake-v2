"""The logbook: one row in `landing.pipeline_runs` for each step and try of the pipeline, opened when the step
starts and closed when it ends, with what the step did in numbers. The database's exporter turns the newest rows
into metrics (envs/prod/storage, landing-metrics.yaml), and the nightly takes the table into the lake (events.py).

A row from the start, because a step cannot report its own death: killed, its row stays open. A table, because a
number that a step sends at its end is missing exactly when the step was killed, and one sent once is gone from
Prometheus' view after minutes.

The logbook never costs the step anything: both writes are best effort, they keep no connection while the step
runs (an open transaction would hold back the position of the load, pipeline.py), and together they hold it up by
no more than BUDGET_SECONDS. No contents: no text, user or path, and of an exception only its class.
"""

from __future__ import annotations

import contextlib
import json
import logging
import math
import numbers
import re
import socket
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Callable, Iterator, Mapping

logger = logging.getLogger(__name__)

# The pipeline makes the table, so it belongs to the role it runs as, as the other tables of landing do.
SCHEMA = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
  pod text NOT NULL, started_at timestamptz NOT NULL,
  run text NOT NULL, step text NOT NULL,
  scheduled boolean NOT NULL,
  image text, ended_at timestamptz,
  outcome text, exit_code integer, error text,
  numbers jsonb NOT NULL, trace_id text,
  PRIMARY KEY (pod, started_at));
CREATE INDEX IF NOT EXISTS pipeline_runs_newest ON pipeline_runs (step, scheduled, started_at DESC);
"""
# CloudNativePG runs the queries of our metrics as this role, which reads no table of ours without a grant
# (https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.31.0/docs/src/monitoring.md, "Custom query
# privileges and safety").
EXPORTER = "cnpg_metrics_exporter"
_MAY_NOT_READ = "SELECT NOT has_table_privilege(oid, 'pipeline_runs', 'SELECT') FROM pg_roles WHERE rolname = %s"

_COLUMNS = "pod, started_at, run, step, scheduled, image, ended_at, outcome, exit_code, error, numbers, trace_id"
_INSERT = f"""INSERT INTO pipeline_runs ({_COLUMNS}) VALUES (%(pod)s, %(started_at)s, %(run)s, %(step)s,
%(scheduled)s, %(image)s, %(ended_at)s, %(outcome)s, %(exit_code)s, %(error)s, %(numbers)s, %(trace_id)s)
ON CONFLICT (pod, started_at) DO """
# An opening that arrives late, after the closing, changes nothing.
_OPEN = _INSERT + "NOTHING"
# The whole row, so that closing needs no opening: a failover can have lost it.
_CLOSE = _INSERT + """UPDATE SET ended_at = EXCLUDED.ended_at, outcome = EXCLUDED.outcome,
exit_code = EXCLUDED.exit_code, error = EXCLUDED.error, numbers = EXCLUDED.numbers, trace_id = EXCLUDED.trace_id"""

# What a step waits for the logbook at the most, in seconds, both writes together (the plan says 10). libpq bounds
# the connecting (connect_timeout) and the server a statement (statement_timeout), but neither the two together,
# nor a name that does not resolve, nor a server that takes a statement and then says nothing. So each write is
# made in a thread of its own and is left alone when its time is up. The opening has the smaller share: the
# closing carries the numbers.
BUDGET_SECONDS = 9.0
OPEN_SECONDS = 4.0

# The names of the numbers, all of them. A name says what is counted, never whose or what: no contents.
NAMES = frozenset({
    # what a load writes (lake.py), and of jobs: rows of the lake's DONE kept (pipeline.py)
    "rows", "there_already", "files_written", "bytes_written", "files_replaced", "bytes_replaced", "done_kept",
    # how a load went (pipeline.py): slices, a run that a killed one left, a re-read after a failover, and the
    # transactions of the database since the last load
    "slices", "resumed", "caught_up", "xids_since_last_load",
    # descriptions that do not parse (jdl.py), texts that are not loaded (texts.py)
    "unparsed", "not_loaded",
    # the history (events.py)
    "kept_from_lake", "days_replaced", "days_in_landing", "failed",
    # retention
    "old_jobs", "kept", "deleted", "unverified", "held_back", "superseded", "changed_meanwhile", "aborted",
    # the check: what was asked and is missing, and how good what is there is
    "asked", "missing", "older_in_lake", "newest_row_age_seconds", "committed_age_seconds",
    "judged", "unreadable", "empty", "withheld", "not_made",
    "rows_landing", "rows_lake", "days_lacking",
    "lake_rows", "lake_files", "lake_bytes", "lake_snapshots",
    "ended", "ended_masters", "ended_without_a_row",
    # maintenance: the sizes before it, and snapshots expired
    "lake_rows_before", "lake_files_before", "lake_bytes_before", "lake_snapshots_before", "snapshots_expired",
    # the views (views.py)
    "views", "unmapped", "unseen",
    # the trace (tracing.py): spans of the step, and those that did not reach the collector
    "spans", "spans_not_sent",
})  # fmt: skip
# Tests set it: there a name that is not in the list is an error, in production it is left out with a line.
STRICT = False

# The name of a run that a CronWorkflow started ends in the time it was due, in seconds since 1970.
_OF_A_SCHEDULE = re.compile(r"-\d{9,}\Z")


@dataclass
class Book:
    """The row of the step under way."""

    pod: str
    run: str
    step: str
    scheduled: bool
    image: str | None
    started_at: datetime
    trace_id: str | None = None
    #: the step's exit code, set by whoever runs it
    code: int | None = None
    #: {table: {name: number}}; the table "" for what is of the step as a whole
    numbers: dict[str, dict[str, int | float]] = field(default_factory=dict)
    waited: float = 0.0  # seconds, for the logbook
    said: bool = False  # that a write has failed: one line a step


_book: Book | None = None  # one step a process; dlt's load threads count into it too
_lock = threading.Lock()
_refused: set[str] = set()


@contextlib.contextmanager
def book(step: str, env: Mapping[str, str], trace_id: str | None = None) -> Iterator[Book]:
    """Opens the row of this step, and closes it at the end, however the step ends. Whatever is raised in it passes
    through as it is. `env`: PG_URL, HOSTNAME (the pod), RUN_NAME (the workflow) and IMAGE."""
    global _book
    pod = env.get("HOSTNAME") or socket.gethostname()
    run = env.get("RUN_NAME") or pod
    scheduled = bool(_OF_A_SCHEDULE.search(run))
    entry = Book(pod, run, step, scheduled, env.get("IMAGE") or None, datetime.now(timezone.utc), trace_id)
    url = env.get("PG_URL")  # without it there is no logbook, and the step says itself that it is missing
    _write(url, _OPEN, entry, OPEN_SECONDS)
    previous, _book = _book, entry
    raised: BaseException | None = None
    try:
        yield entry
    except BaseException as exc:
        raised = exc
        raise
    finally:
        _book = previous
        _write(url, _CLOSE, entry, BUDGET_SECONDS - entry.waited, **_how_it_ended(entry.code, raised))


def _how_it_ended(code: int | None, raised: BaseException | None) -> dict:
    if raised is None:
        code = code or 0
    elif isinstance(raised, SystemExit):  # as the interpreter reads it: a text is printed, and the code is 1
        code = raised.code if isinstance(raised.code, int) else int(raised.code is not None)
    else:
        code = 1
    return {
        "ended_at": datetime.now(timezone.utc),
        "outcome": "ok" if code == 0 else "failed",
        "exit_code": code,
        "error": None if code == 0 or raised is None else type(raised).__name__,
    }


def _write(url: str | None, statement: str, entry: Book, seconds: float, **ended) -> None:
    """One write of the row, on a connection of its own. Nothing is raised."""
    if not url:
        return
    began, failed = time.monotonic(), []

    def write(row: dict) -> None:
        try:
            _execute(url, statement, row)
        except BaseException as exc:  # whatever it is, it is not the step's
            failed.append(type(exc).__name__)

    try:
        with _lock:
            counted = json.dumps(entry.numbers)
        row = {"ended_at": None, "outcome": None, "exit_code": None, "error": None, **ended}
        row |= {name: getattr(entry, name) for name in ("pod", "started_at", "run", "step", "scheduled", "image")}
        row |= {"numbers": counted, "trace_id": entry.trace_id}
        thread = threading.Thread(target=write, args=(row,), name="logbook", daemon=True)
        thread.start()
        thread.join(seconds)
        if thread.is_alive():
            failed.append(f"no answer within {seconds:.0f} s")
    except Exception as exc:
        failed.append(type(exc).__name__)
    entry.waited += time.monotonic() - began
    if failed and not entry.said:
        entry.said = True
        logger.warning("LOGBOOK pipeline_runs not written, the step goes on as without it: %s", failed[0])


def _execute(url: str, statement: str, row: dict) -> None:
    import psycopg2
    from psycopg2 import errors

    options = "-c statement_timeout=5000"
    with contextlib.closing(psycopg2.connect(url, connect_timeout=5, options=options)) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('pipeline_runs') IS NULL")
            if cur.fetchone()[0]:
                # Another step can be making it at the same moment (the history and the views start together).
                with contextlib.suppress(errors.UniqueViolation, errors.DuplicateTable, errors.DuplicateObject):
                    cur.execute(SCHEMA)  # one transaction: the table with its index
            cur.execute(_MAY_NOT_READ, (EXPORTER,))
            if (found := cur.fetchone()) and found[0]:
                with contextlib.suppress(psycopg2.Error):  # not a reason to lose the row
                    cur.execute(f"GRANT SELECT ON pipeline_runs TO {EXPORTER}")
            cur.execute(statement, row)


def who() -> tuple[str, str] | None:
    """(step, run) of the step under way, for whoever says who is asking (views.TrinoClient)."""
    entry = _book
    return (entry.step, entry.run) if entry else None


def add(table: str, name: str, n: int | Callable[[], int]) -> None:
    """Add `n` to a number of the step under way. Without one, nothing happens. A function is asked for the number
    here, where nothing it raises reaches the step: for whatever has to be worked out."""
    _count(table, name, n, adding=True)


def put(table: str, name: str, value: int | float | Callable[[], int | float]) -> None:
    """Set a number of the step under way; the last one counts. A function: as in `add`."""
    _count(table, name, value, adding=False)


def _count(table: str, name: str, value, adding: bool) -> None:
    """Never raises in production: what is only counted must not stop what is done."""
    try:
        if name not in NAMES:
            raise ValueError(f"{name!r} is no number of the logbook (runs.NAMES)")
        if (entry := _book) is None:
            return
        if callable(value):
            value = value()
        if isinstance(value, Decimal):  # PostgreSQL's numeric, as a sum of bigints is one
            value = float(value) if value % 1 else int(value)
        # What is no finite number would cost the whole row: jsonb has no NaN.
        if not isinstance(value, numbers.Real) or not math.isfinite(value):
            return
        value = int(value) if isinstance(value, numbers.Integral) else float(value)
        with _lock:
            counted = entry.numbers.setdefault(table, {})
            counted[name] = counted.get(name, 0) + value if adding else value
    except Exception as exc:
        if STRICT:
            raise
        if name not in _refused:  # one line a name
            _refused.add(name)
            logger.warning("LOGBOOK: the number %r is left out: %s", name, type(exc).__name__)
