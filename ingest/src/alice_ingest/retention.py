"""alice-ingest retention: delete landing-PostgreSQL rows older than
`RETENTION_DAYS`, but only what the lake verifiably holds (design D5, owner
decision 2026-07-12; content check added 2026-12-22).

The rule
--------
A job leaves the landing database as a whole or not at all. Its rows in
`job_info`, `trace`, `mon_jdls`, `trace_usage` and `trace_text` (where `landing`
has these two; a job need not have a row there) are deleted, in one transaction, when
ALL of this holds:

  1. OLD. `job_info.last_update` is more than RETENTION_DAYS ago, and so is the
     trace's own `laststatuschangetimestamp` if it has one.
  2. IN THE LAKE, WITH THE SAME CONTENT. For each of the job's rows the lake has
     exactly one row, and its values are the ones in PostgreSQL now: every
     column of `job_info`, `trace` and `trace_usage`, every field of the JDL, and
     the text of `trace_text` by its MD5, which `landing` keeps beside it packed.
     (Details, and the cases in which the lake may know more, in
     `job_info_differences`, `trace_differences`, which `trace_usage` goes by,
     too, and `jdl_differences`.) Of several JDL rows, the one
     written last is the one compared; the superseded copies go with it.
  3. UNCHANGED SINCE, AND NOTHING LEFT. What is deleted are the row versions that
     were compared (`ctid` + `xmin`), not "the rows with these job_ids". If any
     row of the job is still there afterwards, because somebody updated or added
     one in between, the job is taken out of the transaction and stays complete.

Anything else stays and is logged with the reason. A job that gets an event
while retention runs is no longer old: it stays, without a complaint.

Why content: the collector fills in a job's final status up to a day after the
job's last event. Checking only that the job_id was in the lake deleted the
row with the final status while the lake still held an earlier one. The nightly
no longer misses such an update (pipeline.py's module docstring), and this
check does not depend on it: it would hold the row back all the same.

Why the whole job: `mon_jdls` has no timestamp, its age is its `job_info`
row's. And the collector inserts a trace again when a job comes back whose
`job_info` row is gone; if the old trace were still there, that insert would
fail on the primary key, every time.

Rows without a `job_info` row cannot be dated that way. A trace goes by its own
timestamp. A JDL (or a trace without a timestamp) counts as old only when its
job_id is below that of every job that is NOT old: a parent that has been
retained away usually is, one that has merely not arrived yet would be new, and
its job_id among the highest. (Old jobs do not count, or a single one that is
held back for ever would keep all later orphans for ever.) Should a late parent
have a lower job_id all the same, nothing is lost: the JDL is only deleted once
the lake has it. A row of `trace_usage` or `trace_text` without a job and a trace (something
deleted them without it) counts as a JDL does.

`laststatuschangetimestamp` is epoch MILLISECONDS (research/2026-07-12_ml-
consumer-data-contract.md, "Production schema ground truth": sampled live). A
value that does not decode to a plausible date says nothing about the trace's
age, so its job is held back, whatever else is true of it. When many are like
that, the unit has changed: `check_trace_plausibility()` then aborts the run
before anything is deleted (`RETENTION ABORT: implausible trace timestamps`).

`last_update` is `timestamp WITHOUT time zone`, so its cutoff is a naive
datetime; the trace's is an absolute time, so its cutoff is aware.

SQL discipline: every statement is a fixed string; values only ever travel as
psycopg2 parameters.

Exit code: 1 when more than HELD_BACK_ALLOWED old jobs were held back or the run
aborted (the alerting signal, datalake-alerts.yaml), else 0.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import math
import os
from ctypes import c_float
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, localcontext
from typing import Iterator, Mapping, Protocol, Sequence

from alice_ingest import lake as lake_tables
from alice_ingest import runs, tracing
from alice_ingest.jdl import UNPARSEABLE, decode_jdl, needs_text, values_by_column
from alice_ingest.pipeline import (
    DEFAULT_RETENTION_DAYS,
    NEWEST_JDL_FIRST,
    NO_SEQ,
    OPTIONAL_TABLES,
    TEXT_TABLE,
    USAGE_TABLE,
    _require_env,
    done_kept_line,
    done_stands_over,
    exclusive_run,
    has_table,
    iceberg_catalog_properties,
    lake_status_stands,
)

logger = logging.getLogger(__name__)

# Jobs handled at a time: held in memory with their JDLs, twice (PostgreSQL's
# and the lake's), and deleted in one bounded transaction. 10,000 would take no
# less time. What decides the process's memory is the lake's side, one partition
# of JDLs (lake.py): 1.8 GB for the fullest possible one, measured 2026-12-22.
# A module-level variable so tests can make it small.
BATCH_SIZE = 2_000

# The tables every landing database has. OPTIONAL_TABLES come on top where they are (`_tables`).
LANDING_TABLES = ("job_info", "trace", "mon_jdls")
# mon_jdls -> mon_jdls_parsed mirrors pipeline.py's table_name hint.
LAKE_TABLES = {
    "job_info": "alice.job_info",
    "trace": "alice.trace",
    "mon_jdls": "alice.mon_jdls_parsed",
    **{table: f"alice.{table}" for table in OPTIONAL_TABLES},
}


# --------------------------------------------------------------------------
# SQL (parameterized; module docstring, "SQL discipline").
# --------------------------------------------------------------------------

# Rule 1. The second half is the jobs without a job_info row (module
# docstring). COALESCE(..., 0): without any young job nothing counts as below
# them, instead of a NULL comparison deciding. A trace timestamp beyond every
# plausible date is no reason to skip a job here: it would never be looked at.
_OLD_JOBS = """
SELECT j.job_id
FROM job_info j LEFT JOIN trace t ON t.job_id = j.job_id
WHERE j.last_update < %(naive)s
  AND (t.laststatuschangetimestamp IS NULL
       OR t.laststatuschangetimestamp < %(cutoff_ms)s
       OR t.laststatuschangetimestamp >= %(implausible_from)s)
UNION
SELECT o.job_id
FROM (SELECT job_id FROM trace UNION SELECT job_id FROM mon_jdls) o
LEFT JOIN trace t ON t.job_id = o.job_id
WHERE NOT EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = o.job_id)
  AND (t.laststatuschangetimestamp IS NULL
       OR t.laststatuschangetimestamp < %(cutoff_ms)s
       OR t.laststatuschangetimestamp >= %(implausible_from)s)
  AND (o.job_id < (SELECT COALESCE(MIN(job_id), 0) FROM job_info WHERE last_update >= %(naive)s)
       OR (t.laststatuschangetimestamp IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM mon_jdls m WHERE m.job_id = o.job_id)))
"""
# The rows of an optional table that have neither a job nor a trace. Bounded by job_id,
# so that the primary key finds them without reading the table.
_ALONE = {
    table: f"""UNION
SELECT u.job_id FROM {table} u
WHERE u.job_id < (SELECT COALESCE(MIN(job_id), 0) FROM job_info WHERE last_update >= %(naive)s)
  AND NOT EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = u.job_id)
  AND NOT EXISTS (SELECT 1 FROM trace t WHERE t.job_id = u.job_id)
"""
    for table in OPTIONAL_TABLES
}


def _old_jobs_sql(tables: Sequence[str]) -> str:
    """Rule 1 where `landing` has these tables."""
    return _OLD_JOBS + "".join(_ALONE[table] for table in tables if table in _ALONE) + "ORDER BY job_id"



# The rows of a batch, each with the identity of its row version (rule 3).
_ROWS_SQL = {
    "job_info": "SELECT ctid::text AS row_ctid, xmin::text AS row_xmin, job_info.* "
    "FROM job_info WHERE job_id = ANY(%s)",
    "trace": "SELECT ctid::text AS row_ctid, xmin::text AS row_xmin, trace.* "
    "FROM trace WHERE job_id = ANY(%s)",
    "mon_jdls": "SELECT ctid::text AS row_ctid, xmin::text AS row_xmin, mon_jdls.* "
    "FROM mon_jdls WHERE job_id = ANY(%s) ORDER BY job_id, " + NEWEST_JDL_FIRST,
    "trace_usage": "SELECT ctid::text AS row_ctid, xmin::text AS row_xmin, trace_usage.* "
    "FROM trace_usage WHERE job_id = ANY(%s)",
    # Not the packed text: its MD5 is what is compared.
    "trace_text": "SELECT ctid::text AS row_ctid, xmin::text AS row_xmin, job_id, md5 "
    "FROM trace_text WHERE job_id = ANY(%s)",
}

# Rule 3. The age is asked again as well; the row version already implies it.
# job_info goes first, so that the others can ask whether the job is still
# there: it is when its row changed (the job came back), or when a row has
# appeared for a job that had none.
_DELETE_SQL = {
    "job_info": "DELETE FROM job_info d USING unnest(%(ctids)s::tid[], %(xmins)s::xid[]) AS v(c, x) "
    "WHERE d.ctid = v.c AND d.xmin = v.x AND d.last_update < %(naive)s",
    "trace": "DELETE FROM trace d USING unnest(%(ctids)s::tid[], %(xmins)s::xid[]) AS v(c, x) "
    "WHERE d.ctid = v.c AND d.xmin = v.x "
    "AND (d.laststatuschangetimestamp IS NULL OR "
    "(d.laststatuschangetimestamp >= %(plausible_from)s AND d.laststatuschangetimestamp < %(cutoff_ms)s)) "
    "AND NOT EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = d.job_id)",
    "mon_jdls": "DELETE FROM mon_jdls d USING unnest(%(ctids)s::tid[], %(xmins)s::xid[]) AS v(c, x) "
    "WHERE d.ctid = v.c AND d.xmin = v.x "
    "AND NOT EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = d.job_id)",
    **{
        table: f"DELETE FROM {table} d USING unnest(%(ctids)s::tid[], %(xmins)s::xid[]) AS v(c, x) "
        "WHERE d.ctid = v.c AND d.xmin = v.x "
        "AND NOT EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = d.job_id)"
        for table in OPTIONAL_TABLES
    },
}
# The jobs of the batch that still have a row, table by table.
_LEFT_SQL = {table: f"SELECT job_id FROM {table} WHERE job_id = ANY(%(job_ids)s)" for table in _DELETE_SQL}


# --------------------------------------------------------------------------
# Trace-table plausibility guard (review Fix 1c, critical).
# --------------------------------------------------------------------------


def _now() -> datetime:
    """Seam for tests to move the clock, same as maintenance.py's."""
    return datetime.now(timezone.utc)


class RetentionAbortError(RuntimeError):
    """Raised by check_trace_plausibility() -- caught by run() and turned into
    a loud, distinctly-messaged, non-zero-exit abort BEFORE any delete."""


# Plausible calendar window for a trace timestamp: [PLAUSIBLE_MIN,
# PLAUSIBLE_MAX). Wide on purpose -- it tells a wrong unit (seconds read as
# milliseconds decode to 1970, microseconds to the year 58000) or a missing
# value (0, -1) from a real one, not fresh from stale.
PLAUSIBLE_MIN = datetime(2020, 1, 1, tzinfo=timezone.utc)
PLAUSIBLE_MAX = datetime(2035, 1, 1, tzinfo=timezone.utc)

# From here on, implausible timestamps are not single bad rows but a change of
# unit. That shows in every new trace, which is about 7% of the young ones after
# one day of the 14 kept. Before that each such row is held back by itself.
IMPLAUSIBLE_ROWS = 10
IMPLAUSIBLE_SHARE = 0.05


def _ms(moment: datetime) -> int:
    return round(moment.timestamp() * 1000)


def is_plausible(timestamp_ms: int) -> bool:
    # Compared as integers: PostgreSQL's to_timestamp() fails on large ones.
    return _ms(PLAUSIBLE_MIN) <= timestamp_ms < _ms(PLAUSIBLE_MAX)


_TRACE_PLAUSIBILITY_SQL = (
    "SELECT count(*), count(*) FILTER (WHERE bad), "
    "min(at) FILTER (WHERE bad), max(at) FILTER (WHERE bad) "
    "FROM (SELECT laststatuschangetimestamp AS at, laststatuschangetimestamp < %(plausible_from)s "
    "OR laststatuschangetimestamp >= %(implausible_from)s AS bad "
    "FROM trace JOIN job_info USING (job_id) "
    "WHERE laststatuschangetimestamp IS NOT NULL AND last_update >= %(naive)s) t"
)


def check_trace_plausibility(conn, cutoffs: Mapping[str, datetime]) -> None:
    """Plausibility guard (review Fix 1c), before ANY delete runs: when many
    traces have a timestamp that cannot be one, the ages computed from the others
    cannot be trusted either. Aborts loudly. Looks at the jobs that are not old:
    a change of unit shows there first, and the old jobs that are held back, for
    this reason among others, cannot add up to an abort over the months."""
    with conn.cursor() as cur:
        cur.execute(_TRACE_PLAUSIBILITY_SQL, _bounds(cutoffs))
        count, bad, lowest, highest = cur.fetchone()
    if bad >= IMPLAUSIBLE_ROWS and bad >= IMPLAUSIBLE_SHARE * count:
        raise RetentionAbortError(
            f"RETENTION ABORT: implausible trace timestamps in {bad} of {count} rows of recent jobs "
            f"(from {lowest} to {highest}; expected epoch milliseconds between "
            f"{PLAUSIBLE_MIN:%Y-%m-%d} and {PLAUSIBLE_MAX:%Y-%m-%d}) -- refusing to delete "
            f"anything. This "
            f"is almost certainly an epoch-unit regression (seconds "
            f"mistaken for milliseconds, or vice versa) -- investigate "
            f"before rerunning retention."
        )


_PLAUSIBLE = {"plausible_from": _ms(PLAUSIBLE_MIN), "implausible_from": _ms(PLAUSIBLE_MAX)}


def _bounds(cutoffs: Mapping[str, datetime]) -> dict:
    """The statements' named parameters. `cutoffs`: {"naive": ..., "aware": ...},
    the same moment."""
    return {**_PLAUSIBLE, "naive": cutoffs["naive"], "cutoff_ms": _ms(cutoffs["aware"])}


# --------------------------------------------------------------------------
# The lake side.
# --------------------------------------------------------------------------


class Lake(Protocol):
    """What retention needs from the lake; tests substitute it."""

    def expect(self, job_ids: Sequence[int]) -> None:
        """All the jobs of a pass, in ascending order, before the first `rows`."""
        ...

    def rows(self, landing_table: str, job_ids: Sequence[int]) -> Mapping[int, list[dict]]:
        """The lake's rows of these jobs, by job_id."""
        ...


def read_lake_rows(table, job_ids: Sequence[int], columns: Sequence[str] = ("*",)) -> Iterator[dict]:
    """The rows with these job_ids; none without a table."""
    if table is not None:
        for found in lake_tables.read_rows(table, job_ids, columns):
            yield from _as_dicts(found)


def _as_dicts(rows) -> Iterator[dict]:
    """As pyarrow's `to_pylist`, which takes 3 microseconds for every value; a
    JDL has a hundred. Of a text column it converts the distinct values only:
    the jobs of one master share most of theirs."""
    import pyarrow as pa
    import pyarrow.compute as pc

    for batch in rows.to_batches(max_chunksize=500):
        found: list[dict] = [{} for _ in range(batch.num_rows)]
        for name, column in zip(batch.schema.names, batch.columns):
            if pa.types.is_string(column.type) or pa.types.is_large_string(column.type):
                encoded = column.dictionary_encode()
                texts = [*encoded.dictionary.to_pylist(), None]
                which = pc.fill_null(encoded.indices, -1)  # the last one: NULL
                numbers = memoryview(which.buffers()[1]).cast("i")[which.offset : which.offset + len(which)]
                values = [texts[number] for number in numbers]
            else:
                values = column.to_pylist()
            for row, value in zip(found, values):
                row[name] = value
        yield from found


class IcebergLake:
    """Production `Lake`: a live pyiceberg catalog. Each table is opened once,
    so a pass sees one state of it: the one the nightly has just left."""

    def __init__(self, catalog):
        self._catalog = catalog
        self._expected: Sequence[int] = ()
        self._tables: dict[str, lake_tables.Reader] = {}

    def expect(self, job_ids: Sequence[int]) -> None:
        self._expected, self._tables = job_ids, {}

    def rows(self, landing_table: str, job_ids: Sequence[int]) -> Mapping[int, list[dict]]:
        if landing_table not in self._tables:
            table = lake_tables.open_table(self._catalog, LAKE_TABLES[landing_table])
            kept = _md5_for_text if landing_table == TEXT_TABLE else None
            self._tables[landing_table] = lake_tables.Reader(table, self._expected, kept)
        by_job: dict[int, list[dict]] = {}
        for found in self._tables[landing_table].rows(job_ids):
            for row in _as_dicts(found):
                by_job.setdefault(row["job_id"], []).append(row)
        return by_job


def load_iceberg_catalog(env: Mapping[str, str]):
    """Production wiring: `pyiceberg.catalog.load_catalog(...)` using the
    same flat-key properties dlt's filesystem destination uses
    (pipeline.py's `iceberg_catalog_properties()`), matching the pattern
    already verified working in hack/kind-verify.sh's iceberg-contents-probe."""
    from pyiceberg.catalog import load_catalog

    warehouse = _require_env(env, "LAKEKEEPER_WAREHOUSE")
    return load_catalog(warehouse, **iceberg_catalog_properties(env))



# --------------------------------------------------------------------------
# Rule 2: is the lake's row this row? Each function returns the names of the
# columns that differ, never their values: a JDL can hold user data, and these
# names go to a log.
# --------------------------------------------------------------------------

def _same(landing, lake) -> bool:
    if isinstance(landing, list):
        return isinstance(lake, list) and len(landing) == len(lake) and all(map(_same, landing, lake))
    if isinstance(landing, float) and math.isnan(landing):
        return isinstance(lake, float) and math.isnan(lake)
    if isinstance(landing, Decimal):
        # decimal(38, 10) in the lake: pipeline.py, _storable_numbers
        if landing.is_nan():
            return lake is None
        if not isinstance(lake, Decimal) or not landing.is_finite() or abs(landing) > Decimal("1e18"):
            return False
        with localcontext() as context:
            context.prec = 60
            return landing.quantize(Decimal("1e-10"), ROUND_HALF_UP) == lake
    return type(landing) is type(lake) and landing == lake


def job_info_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Every column equal, except where the lake is right to say something else,
    by the rules it was written with (pipeline.py, `_keep_what_the_lake_knows`):
    its status, where that stands; a later last_update; and what the collector
    has not fetched for this row (NULL, a submit time of 0, or a false flag)."""
    empty = {"job_submit_timestamp": 0, "jdl_set": False, "trace_set": False}
    ours, theirs = landing["last_update"], lake.get("last_update")

    def covered(name, value) -> bool:
        if name in empty and (value is None or value == empty[name]):
            return True
        if name == "status" and lake_status_stands(value, lake.get("status")):
            return True
        if name == "last_update" and ours is not None and theirs is not None and ours < theirs:
            return True
        return _same(value, lake.get(name))

    return [name for name, value in landing.items() if not covered(name, value)]


def trace_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Every column equal, NULLs included."""
    return [name for name, value in landing.items() if not _same(value, lake.get(name))]


def text_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """`landing` has the text packed, and beside it the MD5 of the plain one, which the lake's has to have."""
    same = landing["md5"] is not None and lake.get("md5") == landing["md5"]  # none is equal to none otherwise
    return [] if same else ["text"]


def _md5_for_text(rows):
    """What retention holds of the lake's texts, all at once for a day of jobs: their MD5, for
    `text_differences`. The text itself is let go."""
    import pyarrow as pa

    texts = rows["text"].cast(pa.large_binary()).to_pylist()
    sums = [None if text is None else hashlib.md5(text, usedforsecurity=False).hexdigest() for text in texts]
    return pa.table({"job_id": rows["job_id"], "md5": pa.array(sums, pa.string())})


def jdl_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Nothing in the JDL is missing from the lake's row, and nothing in that
    row is left over from another JDL. Works from the JSON document itself,
    not from parse_jdl's output, so that a mistake there does not confirm
    itself. Compared as text, the way the lake serves every field: `true` is
    not `1`, 1 is not 1.0, and NaN is NaN."""
    raw = landing["full_jdl"]
    try:
        document, complete = decode_jdl(raw)
        parses, wanted = True, values_by_column(document)
        text = raw if needs_text(wanted, complete) else None
    except UNPARSEABLE:
        parses, wanted, text = False, {}, raw

    differences = []
    if not _same(landing["lpmjobtypeid"], lake.get("lpmjobtypeid")):
        differences.append("lpmjobtypeid")
    if lake.get("jdl_parse_ok") is not parses:
        differences.append("jdl_parse_ok")
    if not _same(text, lake.get("full_jdl_raw")):
        differences.append("full_jdl_raw")
    # Of several values for one column any one will do: the text has them all.
    # Both sides are texts or None, for which `in` is the same as `_same`.
    absent = [None]
    fields = {name for name in lake if name.startswith("jdl__")} | wanted.keys()
    differences += sorted(name for name in fields if lake.get(name) not in wanted.get(name, absent))
    return differences


_DIFFERENCES = {
    "job_info": job_info_differences,
    "trace": trace_differences,
    "mon_jdls": jdl_differences,
    USAGE_TABLE: trace_differences,  # every column, too
    TEXT_TABLE: text_differences,
}


# --------------------------------------------------------------------------
# The pass.
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class TableResult:
    """Outcome for one landing table. `unverified`: jobs whose row here the lake
    does not hold as it is. `kept`: old rows left in place, for that reason or
    because another row of the same job was unverified."""

    kept: int
    deleted: int
    unverified: int
    done_kept: int = 0  # job_info: jobs compared by the lake's DONE (`done_stands_over`)
    held: frozenset = field(default=frozenset(), compare=False)  # the unverified job_ids

    def __add__(self, other: "TableResult") -> "TableResult":
        return TableResult(
            kept=self.kept + other.kept,
            deleted=self.deleted + other.deleted,
            unverified=self.unverified + other.unverified,
            done_kept=self.done_kept + other.done_kept,
            held=self.held | other.held,
        )


def _read_real_as_32_bits(conn) -> None:
    """A `real` comes as the shortest text that names it, 100.1, where the lake has its 32
    bits, 100.0999984741211. On this connection `real` and `real[]` are read as those bits,
    by their type: a `double precision` stays what it is."""
    from psycopg2 import extensions

    def read(text, cursor):
        return None if text is None else c_float(float(text)).value

    real = extensions.new_type((700,), "REAL", read)  # the two numbers: pg_type's float4 and _float4
    extensions.register_type(real, conn)
    extensions.register_type(extensions.new_array_type((1021,), "REAL[]", real), conn)


def _tables(conn) -> tuple[str, ...]:
    """The landing tables of this run. Asked once: a table that appears meanwhile
    is the next run's."""
    return LANDING_TABLES + tuple(table for table in OPTIONAL_TABLES if has_table(conn, table))


def select_old_job_ids(conn, cutoffs: Mapping[str, datetime], tables: Sequence[str] = LANDING_TABLES) -> list[int]:
    """Rule 1."""
    with conn.cursor() as cur:
        cur.execute(_old_jobs_sql(tables), _bounds(cutoffs))
        return [row[0] for row in cur.fetchall()]


def _landing_rows(conn, table: str, job_ids: list[int]) -> dict[int, list[dict]]:
    by_job: dict[int, list[dict]] = {}
    with conn.cursor() as cur:
        cur.execute(_ROWS_SQL[table], (job_ids,))
        names = [column[0] for column in cur.description]
        for values in cur:
            row = dict(zip(names, values))
            by_job.setdefault(row["job_id"], []).append(row)
    return by_job


def _content(row: Mapping) -> dict:
    return {name: value for name, value in row.items() if name not in ("row_ctid", "row_xmin")}


def find_unverified(table: str, landing: Mapping[int, list[dict]], lake: Mapping[int, list[dict]]) -> dict[int, str]:
    """Rule 2 for one table: {job_id: reason} for each job it does not hold for."""
    reasons: dict[int, str] = {}
    for job_id, rows in landing.items():
        served = lake.get(job_id, [])
        timestamp = rows[0]["laststatuschangetimestamp"] if table == "trace" else None
        if timestamp is not None and not is_plausible(timestamp):
            reasons[job_id] = "implausible timestamp"
        elif not served:
            reasons[job_id] = "not in the lake"
        elif len(served) > 1:
            reasons[job_id] = f"{len(served)} rows in the lake"
        elif differences := _DIFFERENCES[table](_content(rows[0]), served[0]):
            reasons[job_id] = "differs in " + ", ".join(differences[:5]) + (" ..." if len(differences) > 5 else "")
    return reasons


def _no_longer_old(landing: Mapping[str, Mapping[int, list[dict]]], cutoffs: Mapping[str, datetime]) -> set[int]:
    """Jobs that have come back, or got a trace, since they were selected."""
    cutoff_ms = _ms(cutoffs["aware"])
    active = {
        job_id
        for job_id, (row,) in landing["job_info"].items()
        if row["last_update"] is None or row["last_update"] >= cutoffs["naive"]
    }
    for job_id, (row,) in landing["trace"].items():
        timestamp = row["laststatuschangetimestamp"]
        if timestamp is not None and is_plausible(timestamp) and timestamp >= cutoff_ms:
            active.add(job_id)
    return active


def retain_batch(
    conn, lake: Lake, job_ids: list[int], cutoffs: Mapping[str, datetime], tables: Sequence[str] = LANDING_TABLES
) -> dict[str, TableResult]:
    """Rules 2 and 3 for up to BATCH_SIZE old jobs."""
    with conn.cursor() as cur:
        # All the tables as of one moment: a job that comes back in between
        # would otherwise look old, with a JDL that the lake does not have.
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
    landing = {}
    for table in tables:
        with tracing.timed("read landing", table):
            landing[table] = _landing_rows(conn, table, job_ids)
    conn.commit()  # no transaction stays open while the lake is read
    for job_id in _no_longer_old(landing, cutoffs):
        for rows in landing.values():
            rows.pop(job_id, None)

    unverified: dict[str, dict[int, str]] = {}
    versions: dict[str, dict[int, list[tuple[str, str]]]] = {}
    done_kept = dict.fromkeys(tables, 0)
    for table in tables:
        present = list(landing[table])
        served = {}
        if present:
            with tracing.timed("read lake", LAKE_TABLES[table].rsplit(".", 1)[-1]):
                served = lake.rows(table, present)
        with tracing.timed("compare", table):
            unverified[table] = find_unverified(table, landing[table], served)
        if table == "job_info":
            done_kept[table] = sum(
                any(done_stands_over(row["status"], other["status"]) for other in served.get(job_id, ()))
                for job_id, (row,) in landing[table].items()
            )
        if table == "mon_jdls":
            _log_superseded_jdls(landing[table], unverified[table])
        # Only the identity of the rows is needed from here on.
        versions[table] = {
            job_id: [(row["row_ctid"], row["row_xmin"]) for row in rows]
            for job_id, rows in landing.pop(table).items()
        }
        if unverified[table]:
            shown = sorted(unverified[table].items())[:20]
            logger.warning(
                "RETENTION table=%s: %d old job(s) kept, unverified in %s: %s",
                table,
                len(unverified[table]),
                LAKE_TABLES[table],
                "; ".join(f"{job_id} {reason}" for job_id, reason in shown),
            )

    held = set().union(*unverified.values())
    with tracing.timed("delete"):
        deleted = _delete_jobs(conn, versions, set().union(*versions.values()) - held, cutoffs)
    return {
        table: TableResult(
            kept=sum(len(rows) for job_id, rows in versions[table].items() if job_id in held),
            deleted=deleted[table],
            unverified=len(unverified[table]),
            done_kept=done_kept[table],
            held=frozenset(unverified[table]),
        )
        for table in tables
    }


def _delete_jobs(conn, versions, job_ids: set[int], cutoffs: Mapping[str, datetime]) -> dict[str, int]:
    """Rule 3, in one transaction: afterwards none of these jobs has a row left
    in any table, or it is tried again without the ones that do. `versions` has
    the tables of this run, job_info first."""
    while job_ids:
        deleted = {}
        with conn.cursor() as cur:
            for table in versions:
                rows = [version for job_id in job_ids for version in versions[table].get(job_id, ())]
                named = {"ctids": [ctid for ctid, _ in rows], "xmins": [xmin for _, xmin in rows]}
                cur.execute(_DELETE_SQL[table], {**_bounds(cutoffs), **named})
                deleted[table] = cur.rowcount
            cur.execute(" UNION ".join(_LEFT_SQL[table] for table in versions), {"job_ids": list(job_ids)})
            left = {row[0] for row in cur.fetchall()}
        if not left:
            conn.commit()
            return deleted
        conn.rollback()
        runs.add("", "changed_meanwhile", len(left))
        logger.info("RETENTION: %d job(s) changed since they were compared, kept: %s", len(left), sorted(left)[:20])
        job_ids = job_ids - left
    return dict.fromkeys(versions, 0)


def _log_superseded_jdls(landing: Mapping[int, list[dict]], unverified: Mapping[int, str]) -> None:
    """Deleting an older JDL that says something else than the served one is by
    design (NEWEST_JDL_FIRST), and worth a line."""
    differing = [
        job_id
        for job_id, rows in landing.items()
        if job_id not in unverified and any(row["full_jdl"] != rows[0]["full_jdl"] for row in rows[1:])
    ]
    runs.add("mon_jdls", "superseded", len(differing))
    if differing:
        logger.warning(
            "RETENTION table=mon_jdls: %d job(s) had an older, different JDL, superseded by the last one: %s",
            len(differing),
            sorted(differing)[:20],
        )


def run_retention_pass(conn, lake: Lake, cutoffs: Mapping[str, datetime]) -> dict[str, TableResult]:
    """The whole rule (module docstring) for every old job."""
    with tracing.phases():  # one span a phase of the pass, however many batches
        return _pass(conn, lake, cutoffs)


def _pass(conn, lake: Lake, cutoffs: Mapping[str, datetime]) -> dict[str, TableResult]:
    with tracing.timed("find old jobs"):
        _read_real_as_32_bits(conn)
        check_trace_plausibility(conn, cutoffs)
        tables = _tables(conn)
        job_ids = select_old_job_ids(conn, cutoffs, tables)
        conn.commit()
    runs.put("", "old_jobs", len(job_ids))
    lake.expect(job_ids)
    totals = {table: TableResult(kept=0, deleted=0, unverified=0) for table in tables}
    for i in range(0, len(job_ids), BATCH_SIZE):
        for table, result in retain_batch(conn, lake, job_ids[i : i + BATCH_SIZE], cutoffs, tables).items():
            totals[table] += result
            # Batch by batch: a pass that dies part-way has said how far it got.
            for name in ("kept", "deleted", "unverified"):
                runs.add(table, name, getattr(result, name))
            if table == "job_info":
                runs.add(table, "done_kept", result.done_kept)
    return totals


def format_summary(total: TableResult) -> str:
    """The alerting-grep-friendly summary line (brief, Step 2)."""
    return f"RETENTION kept={total.kept} deleted={total.deleted} unverified={total.unverified}"


# 100: odd jobs come one at a time and may stay for good; a real fault holds back a night's worth, far more.
HELD_BACK_ALLOWED = 100


def format_held_back(held: frozenset) -> str:
    """How many jobs are held back, printed every night, and a few of them to look at."""
    line = f"RETENTION held_back={len(held)} allowed={HELD_BACK_ALLOWED}"
    return line + (" job_ids=" + ",".join(map(str, sorted(held)[:10])) if held else "")


def exit_code(total: TableResult) -> int:
    """1 when too many jobs were kept for lack of Iceberg verification: the alarm signal."""
    return 0 if len(total.held) <= HELD_BACK_ALLOWED else 1


def _require_seq(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM pg_attribute WHERE attrelid = 'mon_jdls'::regclass AND attname = 'seq' AND NOT attisdropped"
        )
        if cur.fetchone() is None:
            raise SystemExit(NO_SEQ)
    conn.commit()


def run(env: Mapping[str, str] | None = None) -> int:
    """Entry point wired from pipeline.py's `run_retention` CLI command."""
    env = env if env is not None else os.environ
    import psycopg2

    retention_days = int(env.get("RETENTION_DAYS", DEFAULT_RETENTION_DAYS))
    cutoff = _now() - timedelta(days=retention_days)
    cutoffs = {"naive": cutoff.replace(tzinfo=None), "aware": cutoff}

    pg_url = _require_env(env, "PG_URL")
    lake = IcebergLake(load_iceberg_catalog(env))

    with exclusive_run(pg_url), contextlib.closing(psycopg2.connect(pg_url)) as conn:
        _require_seq(conn)
        try:
            results = run_retention_pass(conn, lake, cutoffs)
        except RetentionAbortError as exc:
            # Plausibility guard tripped (review Fix 1c) -- nothing has been
            # deleted. Print the distinct, grep-friendly abort message and
            # exit non-zero instead of the normal RETENTION summary line.
            print(str(exc))
            runs.add("", "aborted", 1)
            return 1

    for table in OPTIONAL_TABLES:
        if table not in results:
            print(f"RETENTION {table}: landing has no such table (yet)")
    total = TableResult(kept=0, deleted=0, unverified=0)
    for table, result in results.items():
        print(
            f"RETENTION table={table} kept={result.kept} "
            f"deleted={result.deleted} unverified={result.unverified}"
        )
        total = total + result
    print(format_summary(total))
    print(format_held_back(total.held))
    runs.put("", "held_back", len(total.held))
    print(done_kept_line(total.done_kept))
    return exit_code(total)
