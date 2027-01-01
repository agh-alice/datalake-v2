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
# A write that was left alone goes on while the step runs: it gives up soon after. Keepalives as events.py's, for a
# server that is gone without a word.
_CONNECT = {
    "connect_timeout": 3, "options": "-c statement_timeout=3000",
    "keepalives": 1, "keepalives_idle": 30, "keepalives_interval": 10,
}  # fmt: skip

# The names of the numbers, all of them. A name says what is counted, never whose or what: no contents. Which of
# the two a name is in says how the tries of a run are put together (pipeline-metrics.yaml).
# Added up (`add`): what each try did by itself.
SUMS = frozenset({
    # what a load writes (lake.py), and of jobs: rows of the lake's DONE kept (pipeline.py)
    "rows", "there_already", "files_written", "bytes_written", "files_replaced", "bytes_replaced", "done_kept",
    # how a load went (pipeline.py): slices, and passes that went on where a killed one stopped
    "slices", "resumed",
    # descriptions that do not parse (jdl.py), texts that are not loaded (texts.py)
    "unparsed", "not_loaded",
    # the history (events.py)
    "kept_from_lake", "days_replaced", "failed",
    # retention
    "kept", "deleted", "unverified", "superseded", "changed_meanwhile", "aborted",
    # Site Sonar (sitesonar.py): files read, and what of them could not be
    "files", "lines_broken", "values_not_fitting",
    # maintenance
    "snapshots_expired",
    # the trace (tracing.py): spans of the step, and those that did not reach the collector
    "spans", "spans_not_sent",
})  # fmt: skip
# States (`put`): how something is; the last word counts.
STATES = frozenset({
    # a load: a re-read by time after a failover, and the transactions of the database since the last load
    "caught_up", "xids_since_last_load",
    "days_in_landing", "old_jobs", "held_back",
    # the check: what was asked and is missing, and how good what is there is
    "asked", "missing", "older_in_lake", "newest_row_age_seconds", "committed_age_seconds",
    "judged", "unreadable", "empty", "withheld", "not_made",
    "rows_landing", "rows_lake", "days_lacking",
    "lake_rows", "lake_files", "lake_bytes", "lake_snapshots",
    "done", "done_masters", "done_without_a_row",
    "traces", "without_usage", "usage_without_lines", "without_text",
    # maintenance: the sizes before it
    "lake_rows_before", "lake_files_before", "lake_bytes_before", "lake_snapshots_before",
    # the views (views.py)
    "views", "unmapped", "unseen",
    # columns that were always full (fill.py)
    "columns", "columns_always_full", "columns_no_longer_full",
    # Site Sonar: fields that CERN sends and the list does not know, days of which there is no file, and files that the
    # setting leaves out
    "fields_unknown", "days_missing", "files_skipped",
})  # fmt: skip
NAMES = SUMS | STATES
# Tests set it: there a name that is not in the list is an error, in production it is left out with a line.
STRICT = False

# The name of a run that one of our CronWorkflows started ends in the time it was due, in seconds since 1970.
_OF_A_SCHEDULE = re.compile(r"ingest-[a-z-]+-\d{9,}")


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
    scheduled = bool(_OF_A_SCHEDULE.fullmatch(run))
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
        ended = {"ended_at": datetime.now(timezone.utc), **how_it_ended(entry.code, raised)}
        _write(url, _CLOSE, entry, BUDGET_SECONDS - entry.waited, **ended)


def how_it_ended(code: int | None, raised: BaseException | None) -> dict:
    """outcome, exit_code and error of a step that returned `code` or raised: for its row, and its trace.""" 
    if raised is None:
        code = code or 0
    elif isinstance(raised, SystemExit):  # as the interpreter reads it: a text is printed, and the code is 1
        code = int(raised.code) if isinstance(raised.code, int) else int(raised.code is not None)
    else:
        code = 1
    return {
        "outcome": "ok" if code == 0 else "failed",
        "exit_code": code,
        "error": None if code == 0 or raised is None else type(raised).__name__,
    }


def _write(url: str | None, statement: str, entry: Book, seconds: float, **ended) -> None:
    """One write of the row, on a connection of its own. Nothing is raised."""
    if not url:
        return
    if seconds <= 0:
        _say(entry, "no time left for it")
        return
    began, failed = time.monotonic(), []

    def write(row: dict) -> None:
        try:
            _execute(url, statement, row)
        except BaseException as exc:  # whatever it is, it is not the step's
            failed.append(type(exc).__name__)

    try:
        with _lock:
            counted = json.dumps(entry.numbers, allow_nan=False)  # jsonb has neither NaN nor Infinity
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
    if failed:
        _say(entry, failed[0])


def _say(entry: Book, why: str) -> None:
    if not entry.said:
        entry.said = True
        logger.warning("LOGBOOK pipeline_runs not written, the step goes on as without it: %s", why)


def _execute(url: str, statement: str, row: dict) -> None:
    import psycopg2
    from psycopg2 import errors

    with contextlib.closing(psycopg2.connect(url, **_CONNECT)) as conn:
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


def add(table: str, name: str, n: int | Callable[[], int] | None) -> None:
    """Add `n` to a number of the step under way (SUMS). Without one, nothing happens, and None is nothing to add.
    A function is asked for the number here, where nothing it raises reaches the step."""
    _count(table, name, n, adding=True)


def put(table: str, name: str, value: int | float | Callable[[], int | float] | None) -> None:
    """Set a state of the step under way (STATES); the last one counts. Otherwise as `add`."""
    _count(table, name, value, adding=False)


def reckon(what: Callable):
    """`what()`, or None: for a number that has to be worked out before what it is about is committed, so that
    nothing that is only counted stands between a commit and what follows it. Nothing raises in production."""
    try:
        return what()
    except Exception as exc:
        if STRICT:
            raise
        logger.warning("LOGBOOK: a number could not be worked out: %s", type(exc).__name__)
        return None


def _count(table: str, name: str, value, adding: bool) -> None:
    """Never raises in production: what is only counted must not stop what is done."""
    try:
        if name not in NAMES:
            raise ValueError(f"{name!r} is no number of the logbook (runs.NAMES)")
        if name not in (SUMS if adding else STATES):
            raise ValueError(f"{name!r} is added up: runs.add" if name in SUMS else f"{name!r} is a state: runs.put")
        if not isinstance(table, str):
            raise TypeError("a table is named by a text")
        if (entry := _book) is None:
            return
        if callable(value):
            value = value()
        # A bool is an int to Python and no number to anybody else; Decimal is PostgreSQL's numeric.
        if isinstance(value, bool) or not isinstance(value, (numbers.Real, Decimal)):
            return
        # What is no finite number would cost the whole row. An int beyond a double raises here, and is left out.
        if not math.isfinite(float(value)):
            return
        whole = isinstance(value, numbers.Integral) or (isinstance(value, Decimal) and value == value.to_integral_value())
        value = int(value) if whole else float(value)
        with _lock:
            total = entry.numbers.get(table, {}).get(name, 0) + value if adding else value
            if math.isfinite(total):  # two numbers near the end of a double make none
                entry.numbers.setdefault(table, {})[name] = total
    except Exception as exc:
        if STRICT:
            raise
        if name not in _refused:  # one line a name
            _refused.add(name)
            logger.warning("LOGBOOK: the number %r is left out: %s", name, type(exc).__name__)
