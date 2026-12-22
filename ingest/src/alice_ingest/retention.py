"""alice-ingest retention: delete landing-PostgreSQL rows older than
`RETENTION_DAYS`, but only what the lake verifiably holds (design D5, owner
decision 2026-07-12; content check added 2026-12-22).

The rule
--------
A job leaves the landing database as a whole or not at all. Its rows in
`job_info`, `trace` and `mon_jdls` are deleted, in one transaction, when ALL of
this holds:

  1. OLD. `job_info.last_update` is more than RETENTION_DAYS ago, and so is the
     trace's own `laststatuschangetimestamp` if it has one.
  2. IN THE LAKE, WITH THE SAME CONTENT. For each of the job's rows the lake has
     exactly one row, and its values are the ones in PostgreSQL now: every
     column of `job_info` and `trace`, every field of the JDL. (Details, and the
     cases in which the lake may know more, in `job_info_differences`,
     `trace_differences`, `jdl_differences`.) Of several JDL rows, the one
     written last is the one compared; the superseded copies go with it.
  3. UNCHANGED SINCE, AND NOTHING LEFT. What is deleted are the row versions that
     were compared (`ctid` + `xmin`), not "the rows with these job_ids". If any
     row of the job is still there afterwards, because somebody updated or added
     one in between, the job is taken out of the transaction and stays complete.

Anything else stays, is logged with the reason, and makes the run exit 1. A job
that gets an event while retention runs is no longer old: it stays, without a
complaint.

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
the lake has it.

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

Exit code: 1 when anything old was held back or the run aborted (the alerting
signal, datalake-alerts.yaml), else 0.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, localcontext
from typing import Iterator, Mapping, Protocol, Sequence

from alice_ingest.jdl import decode_jdl, values_by_column
from alice_ingest.pipeline import (
    DEFAULT_RETENTION_DAYS,
    NEWEST_JDL_FIRST,
    _require_env,
    iceberg_catalog_properties,
)

logger = logging.getLogger(__name__)

# Jobs handled at a time: held in memory with their JDLs, twice (PostgreSQL's
# and the lake's), and deleted in one bounded transaction. Peak of the whole
# process, measured 2026-12-22 against the pod's limit of 1 GiB: 332 MB with
# 8 KB JDLs, 612 MB with 35 KB ones. (10,000 jobs: 587 MB with 8 KB, and no
# faster.) A module-level variable so tests can make it small.
BATCH_SIZE = 2_000

# job_ids in one lake scan's `In` filter.
LAKE_LOOKUP_SIZE = 10_000

LANDING_TABLES = ("job_info", "trace", "mon_jdls")
# mon_jdls -> mon_jdls_parsed mirrors pipeline.py's table_name hint.
LAKE_TABLES = {
    "job_info": "alice.job_info",
    "trace": "alice.trace",
    "mon_jdls": "alice.mon_jdls_parsed",
}


# --------------------------------------------------------------------------
# SQL (parameterized; module docstring, "SQL discipline").
# --------------------------------------------------------------------------

# Rule 1. The second half is the jobs without a job_info row (module
# docstring). COALESCE(..., 0): without any young job nothing counts as below
# them, instead of a NULL comparison deciding. A trace timestamp beyond every
# plausible date is no reason to skip a job here: it would never be looked at.
_OLD_JOBS_SQL = """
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
ORDER BY job_id
"""

# The rows of a batch, each with the identity of its row version (rule 3).
_ROWS_SQL = {
    "job_info": "SELECT ctid::text AS row_ctid, xmin::text AS row_xmin, job_info.* "
    "FROM job_info WHERE job_id = ANY(%s)",
    "trace": "SELECT ctid::text AS row_ctid, xmin::text AS row_xmin, trace.* "
    "FROM trace WHERE job_id = ANY(%s)",
    "mon_jdls": "SELECT ctid::text AS row_ctid, xmin::text AS row_xmin, mon_jdls.* "
    "FROM mon_jdls WHERE job_id = ANY(%s) ORDER BY job_id, " + NEWEST_JDL_FIRST,
}

# Rule 3. The age is asked again as well; the row version already implies it.
# job_info goes first, so that the other two can ask whether the job is still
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
}
_LEFT_SQL = (
    "SELECT job_id FROM job_info WHERE job_id = ANY(%(job_ids)s) "
    "UNION SELECT job_id FROM trace WHERE job_id = ANY(%(job_ids)s) "
    "UNION SELECT job_id FROM mon_jdls WHERE job_id = ANY(%(job_ids)s)"
)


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
# unit. That shows in every new trace, which is about 7% of the table after one
# day of the 14 kept. Before that each such row is held back by itself.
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
    "FROM trace WHERE laststatuschangetimestamp IS NOT NULL) t"
)


def check_trace_plausibility(conn) -> None:
    """Plausibility guard (review Fix 1c), before ANY delete runs: when many
    traces, of old jobs or young ones, have a timestamp that cannot be one, the
    ages computed from the others cannot be trusted either. Aborts loudly."""
    with conn.cursor() as cur:
        cur.execute(_TRACE_PLAUSIBILITY_SQL, _PLAUSIBLE)
        count, bad, lowest, highest = cur.fetchone()
    if bad >= IMPLAUSIBLE_ROWS and bad >= IMPLAUSIBLE_SHARE * count:
        raise RetentionAbortError(
            f"RETENTION ABORT: implausible trace timestamps in {bad} of {count} rows "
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

    def rows(self, landing_table: str, job_ids: Sequence[int]) -> Mapping[int, list[dict]]:
        """The lake's rows of these jobs, by job_id."""
        ...


def open_lake_table(catalog, name: str):
    """The pyiceberg table, or None when it does not exist (yet)."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        return catalog.load_table(name)
    except NoSuchTableError:
        return None


def read_lake_rows(table, job_ids: Sequence[int], columns: Sequence[str] = ("*",)) -> Iterator[dict]:
    """The rows with these job_ids; none without a table. `In` filter verified
    live against Lakekeeper (Plan 2 Task 4), bounded so no scan is planned for an
    endless list. Row by row: the parts cannot be joined into one Arrow table,
    because pyiceberg gives a part without rows other string types."""
    from pyiceberg.expressions import In

    if table is None:
        return
    job_ids = sorted(job_ids)
    for i in range(0, len(job_ids), LAKE_LOOKUP_SIZE):
        part = job_ids[i : i + LAKE_LOOKUP_SIZE]
        found = table.scan(row_filter=In("job_id", part), selected_fields=tuple(columns)).to_arrow()
        for batch in found.to_batches(max_chunksize=500):
            yield from batch.to_pylist()


class IcebergLake:
    """Production `Lake`: a live pyiceberg catalog. Each table is opened once,
    so a pass sees one state of it: the one the nightly has just left."""

    def __init__(self, catalog):
        self._catalog = catalog
        self._tables: dict = {}

    def rows(self, landing_table: str, job_ids: Sequence[int]) -> Mapping[int, list[dict]]:
        if landing_table not in self._tables:
            self._tables[landing_table] = open_lake_table(self._catalog, LAKE_TABLES[landing_table])
        by_job: dict[int, list[dict]] = {}
        for row in read_lake_rows(self._tables[landing_table], job_ids):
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
    if isinstance(landing, Decimal):
        # decimal(38, 10) in the lake: pipeline.py, _storable_numbers
        if landing.is_nan():
            return lake is None
        if lake is None or not landing.is_finite() or abs(landing) > Decimal("1e18"):
            return False
        with localcontext() as context:
            context.prec = 60
            return landing.quantize(Decimal("1e-10"), ROUND_HALF_UP) == lake
    return type(landing) is type(lake) and landing == lake


def job_info_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Every column equal, except where the lake is known to know more
    (pipeline.py, `_keep_what_the_lake_knows`):

    - what the collector has not fetched yet (NULL, or a false flag) says
      nothing the lake could be missing;
    - after a failover PostgreSQL's row can be an older one: an earlier
      last_update, and another status where the lake has DONE. Only while the
      last_update here is not later than the lake's."""
    empty = {"status": None, "job_submit_timestamp": None, "jdl_set": False, "trace_set": False}
    ours, theirs = landing["last_update"], lake.get("last_update")
    behind = ours is not None and theirs is not None and ours <= theirs

    def covered(name, value) -> bool:
        if name in empty and (value is None or value == empty[name]):
            return True
        if behind and (name == "last_update" or (name == "status" and lake.get("status") == "DONE")):
            return True
        return _same(value, lake.get(name))

    return [name for name, value in landing.items() if not covered(name, value)]


def trace_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Every column equal, NULLs included."""
    return [name for name, value in landing.items() if not _same(value, lake.get(name))]


def jdl_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Nothing in the JDL is missing from the lake's row, and nothing in that
    row is left over from another JDL. Works from the JSON document itself,
    not from parse_jdl's output, so that a mistake there does not confirm
    itself. Compared as text, the way the lake serves every field: `true` is
    not `1`, 1 is not 1.0, and NaN is NaN."""
    if landing["lpmjobtypeid"] != lake.get("lpmjobtypeid"):
        return ["lpmjobtypeid"]
    raw = landing["full_jdl"]
    if raw is not None and lake.get("full_jdl_raw") == raw:
        return []  # the original text itself is there
    try:
        document, complete = decode_jdl(raw)
    except (ValueError, TypeError):
        return ["full_jdl_raw"]
    if not complete:
        return ["full_jdl_raw"]
    if lake.get("jdl_parse_ok") is not True:
        return ["jdl_parse_ok"]
    wanted = values_by_column(document)
    served = {name: value for name, value in lake.items() if name.startswith("jdl__")}
    return sorted(
        name
        for name in set(served) | set(wanted)
        if (wanted.get(name) or [None]) != [served.get(name)]
    )


_DIFFERENCES = {
    "job_info": job_info_differences,
    "trace": trace_differences,
    "mon_jdls": jdl_differences,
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

    def __add__(self, other: "TableResult") -> "TableResult":
        return TableResult(
            kept=self.kept + other.kept,
            deleted=self.deleted + other.deleted,
            unverified=self.unverified + other.unverified,
        )


def select_old_job_ids(conn, cutoffs: Mapping[str, datetime]) -> list[int]:
    """Rule 1."""
    with conn.cursor() as cur:
        cur.execute(_OLD_JOBS_SQL, _bounds(cutoffs))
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


def retain_batch(conn, lake: Lake, job_ids: list[int], cutoffs: Mapping[str, datetime]) -> dict[str, TableResult]:
    """Rules 2 and 3 for up to BATCH_SIZE old jobs."""
    landing = {table: _landing_rows(conn, table, job_ids) for table in LANDING_TABLES}
    conn.commit()  # no transaction stays open while the lake is read
    for job_id in _no_longer_old(landing, cutoffs):
        for rows in landing.values():
            rows.pop(job_id, None)

    unverified: dict[str, dict[int, str]] = {}
    versions: dict[str, dict[int, list[tuple[str, str]]]] = {}
    for table in LANDING_TABLES:
        present = list(landing[table])
        unverified[table] = find_unverified(table, landing[table], lake.rows(table, present) if present else {})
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
    deleted = _delete_jobs(conn, versions, set().union(*versions.values()) - held, cutoffs)
    return {
        table: TableResult(
            kept=sum(len(rows) for job_id, rows in versions[table].items() if job_id in held),
            deleted=deleted[table],
            unverified=len(unverified[table]),
        )
        for table in LANDING_TABLES
    }


def _delete_jobs(conn, versions, job_ids: set[int], cutoffs: Mapping[str, datetime]) -> dict[str, int]:
    """Rule 3, in one transaction: afterwards none of these jobs has a row left
    in any table, or it is tried again without the ones that do."""
    while job_ids:
        deleted = {}
        with conn.cursor() as cur:
            for table in LANDING_TABLES:
                rows = [version for job_id in job_ids for version in versions[table].get(job_id, ())]
                named = {"ctids": [ctid for ctid, _ in rows], "xmins": [xmin for _, xmin in rows]}
                cur.execute(_DELETE_SQL[table], {**_bounds(cutoffs), **named})
                deleted[table] = cur.rowcount
            cur.execute(_LEFT_SQL, {"job_ids": list(job_ids)})
            left = {row[0] for row in cur.fetchall()}
        if not left:
            conn.commit()
            return deleted
        conn.rollback()
        logger.info("RETENTION: %d job(s) changed since they were compared, kept: %s", len(left), sorted(left)[:20])
        job_ids = job_ids - left
    return dict.fromkeys(LANDING_TABLES, 0)


def _log_superseded_jdls(landing: Mapping[int, list[dict]], unverified: Mapping[int, str]) -> None:
    """Deleting an older JDL that says something else than the served one is by
    design (NEWEST_JDL_FIRST), and worth a line."""
    differing = [
        job_id
        for job_id, rows in landing.items()
        if job_id not in unverified and any(row["full_jdl"] != rows[0]["full_jdl"] for row in rows[1:])
    ]
    if differing:
        logger.warning(
            "RETENTION table=mon_jdls: %d job(s) had an older, different JDL, superseded by the last one: %s",
            len(differing),
            sorted(differing)[:20],
        )


def run_retention_pass(conn, lake: Lake, cutoffs: Mapping[str, datetime]) -> dict[str, TableResult]:
    """The whole rule (module docstring) for every old job."""
    check_trace_plausibility(conn)
    job_ids = select_old_job_ids(conn, cutoffs)
    conn.commit()
    totals = {table: TableResult(kept=0, deleted=0, unverified=0) for table in LANDING_TABLES}
    for i in range(0, len(job_ids), BATCH_SIZE):
        for table, result in retain_batch(conn, lake, job_ids[i : i + BATCH_SIZE], cutoffs).items():
            totals[table] += result
    return totals


def format_summary(total: TableResult) -> str:
    """The alerting-grep-friendly summary line (brief, Step 2)."""
    return f"RETENTION kept={total.kept} deleted={total.deleted} unverified={total.unverified}"


def exit_code(total: TableResult) -> int:
    """Non-zero when any row was kept for lack of Iceberg verification --
    the alarm signal Task 5's monitoring consumes."""
    return 0 if total.unverified == 0 else 1


def run(env: Mapping[str, str] | None = None) -> int:
    """Entry point wired from pipeline.py's `run_retention` CLI command."""
    env = env if env is not None else os.environ
    import psycopg2

    retention_days = int(env.get("RETENTION_DAYS", DEFAULT_RETENTION_DAYS))
    cutoff = _now() - timedelta(days=retention_days)
    cutoffs = {"naive": cutoff.replace(tzinfo=None), "aware": cutoff}

    pg_url = _require_env(env, "PG_URL")
    lake = IcebergLake(load_iceberg_catalog(env))

    conn = psycopg2.connect(pg_url)
    try:
        try:
            results = run_retention_pass(conn, lake, cutoffs)
        except RetentionAbortError as exc:
            # Plausibility guard tripped (review Fix 1c) -- nothing has been
            # deleted. Print the distinct, grep-friendly abort message and
            # exit non-zero instead of the normal RETENTION summary line.
            print(str(exc))
            return 1
    finally:
        conn.close()

    total = TableResult(kept=0, deleted=0, unverified=0)
    for table in LANDING_TABLES:
        result = results[table]
        print(
            f"RETENTION table={table} kept={result.kept} "
            f"deleted={result.deleted} unverified={result.unverified}"
        )
        total = total + result
    print(format_summary(total))
    return exit_code(total)
