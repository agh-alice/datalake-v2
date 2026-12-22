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
     column of `job_info` and `trace`, every field of the JDL. (Details in
     `job_info_differences`, `trace_differences`, `jdl_differences`.) Of several
     JDL rows, the one written last is the one compared; the superseded copies
     go with it.
  3. UNCHANGED SINCE. What is deleted are the row versions that were compared
     (`ctid` + `xmin`), not "the rows with these job_ids": a row that anybody
     updated in between is a different version and stays, and if the `job_info`
     row stays, so does everything else of that job.

Anything else stays, is logged with the reason, and makes the run exit 1.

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
job_id is below every job_id still in `job_info`: a parent that has been
retained away usually is, one that has merely not arrived yet never is.

`laststatuschangetimestamp` is epoch MILLISECONDS (research/2026-07-12_ml-
consumer-data-contract.md, "Production schema ground truth": sampled live).
Should that ever change, the wrong divisor would make every trace look decades
old: `check_trace_plausibility()` looks at the decoded range before anything is
deleted, and aborts the run (`RETENTION ABORT: implausible trace timestamps`).

`last_update` is `timestamp WITHOUT time zone`, so its cutoff is a naive
datetime; the trace's is compared as `timestamptz`, so its cutoff is aware.

SQL discipline: every statement is a fixed string; values only ever travel as
psycopg2 parameters.

Exit code: 1 when anything old was held back or the run aborted (the alerting
signal, datalake-alerts.yaml), else 0.
"""

from __future__ import annotations

import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, localcontext
from typing import Mapping, Protocol, Sequence

from alice_ingest.jdl import _decode_jdl_object, values_by_column
from alice_ingest.pipeline import (
    DEFAULT_RETENTION_DAYS,
    NEWEST_JDL_FIRST,
    _require_env,
    iceberg_catalog_properties,
)

logger = logging.getLogger(__name__)

# Jobs handled at a time: compared with the lake and deleted in one bounded
# transaction. A module-level variable so tests can make it small.
BATCH_SIZE = 10_000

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
# docstring). COALESCE(..., 0): with an empty job_info table nothing counts as
# below its minimum, instead of a NULL comparison deciding.
_OLD_JOBS_SQL = """
SELECT j.job_id
FROM job_info j LEFT JOIN trace t ON t.job_id = j.job_id
WHERE j.last_update < %(naive)s
  AND (t.laststatuschangetimestamp IS NULL
       OR to_timestamp(t.laststatuschangetimestamp / 1000.0) < %(aware)s)
UNION
SELECT o.job_id
FROM (SELECT job_id FROM trace UNION SELECT job_id FROM mon_jdls) o
LEFT JOIN trace t ON t.job_id = o.job_id
WHERE NOT EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = o.job_id)
  AND (t.laststatuschangetimestamp IS NULL
       OR to_timestamp(t.laststatuschangetimestamp / 1000.0) < %(aware)s)
  AND (o.job_id < (SELECT COALESCE(MIN(job_id), 0) FROM job_info)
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

# Rule 3. job_info first, in the same transaction: the other two then ask
# whether the job is still there. It is when its row changed (the job came
# back) or when a row has appeared for a job that had none. The age is asked
# again as well; the row version already implies it.
_DELETE_SQL = {
    "job_info": "DELETE FROM job_info d USING unnest(%s::tid[], %s::xid[]) AS v(c, x) "
    "WHERE d.ctid = v.c AND d.xmin = v.x AND d.last_update < %s",
    "trace": "DELETE FROM trace d USING unnest(%s::tid[], %s::xid[]) AS v(c, x) "
    "WHERE d.ctid = v.c AND d.xmin = v.x "
    "AND (d.laststatuschangetimestamp IS NULL "
    "OR to_timestamp(d.laststatuschangetimestamp / 1000.0) < %s) "
    "AND NOT EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = d.job_id)",
    "mon_jdls": "DELETE FROM mon_jdls d USING unnest(%s::tid[], %s::xid[]) AS v(c, x) "
    "WHERE d.ctid = v.c AND d.xmin = v.x "
    "AND NOT EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = d.job_id)",
}


# --------------------------------------------------------------------------
# Trace-table plausibility guard (review Fix 1c, critical).
# --------------------------------------------------------------------------


def _now() -> datetime:
    """Seam for tests to move the clock, same as maintenance.py's."""
    return datetime.now(timezone.utc)


class RetentionAbortError(RuntimeError):
    """Raised by check_trace_plausibility() -- caught by run() and turned into
    a loud, distinctly-messaged, non-zero-exit abort BEFORE any delete."""


# Plausible calendar window for to_timestamp(laststatuschangetimestamp /
# 1000.0): [PLAUSIBLE_MIN, PLAUSIBLE_MAX). Wide on purpose -- this is a
# coarse sanity check against gross unit-convention errors (e.g. a value
# read as ms that's actually seconds decodes to 1970-something, comfortably
# outside this window), not a tight freshness check.
PLAUSIBLE_MIN = datetime(2020, 1, 1, tzinfo=timezone.utc)
PLAUSIBLE_MAX = datetime(2035, 1, 1, tzinfo=timezone.utc)

# EVERY trace older than the cutoff by its own timestamp, also those whose job
# is still active: a unit change shows here on its first day.
_TRACE_PLAUSIBILITY_SQL = (
    "SELECT count(*), MIN(to_timestamp(laststatuschangetimestamp / 1000.0)), "
    "MAX(to_timestamp(laststatuschangetimestamp / 1000.0)) "
    "FROM trace WHERE to_timestamp(laststatuschangetimestamp / 1000.0) < %s"
)


def check_trace_plausibility(conn, cutoff: datetime) -> None:
    """Plausibility guard (review Fix 1c): before ANY delete runs, sanity-check
    that the timestamps which make traces look old decode to
    [PLAUSIBLE_MIN, PLAUSIBLE_MAX). Aborts loudly rather than deleting under a
    possibly-wrong unit conversion."""
    with conn.cursor() as cur:
        cur.execute(_TRACE_PLAUSIBILITY_SQL, (cutoff,))
        count, lo, hi = cur.fetchone()
    if not count:
        return
    if lo < PLAUSIBLE_MIN or hi >= PLAUSIBLE_MAX:
        raise RetentionAbortError(
            f"RETENTION ABORT: implausible trace timestamps "
            f"(min={lo!r}, max={hi!r}; expected within "
            f"[{PLAUSIBLE_MIN!r}, {PLAUSIBLE_MAX!r})) -- refusing to delete "
            f"anything ({count} trace row(s) look old). This "
            f"is almost certainly an epoch-unit regression (seconds "
            f"mistaken for milliseconds, or vice versa) -- investigate "
            f"before rerunning retention."
        )


# --------------------------------------------------------------------------
# The lake side.
# --------------------------------------------------------------------------


class Lake(Protocol):
    """What retention needs from the lake; tests substitute it."""

    def rows(self, landing_table: str, job_ids: Sequence[int]) -> Mapping[int, list[dict]]:
        """The lake's rows of these jobs, by job_id."""
        ...


def read_lake_rows(catalog, table: str, job_ids: Sequence[int], columns: Sequence[str] = ("*",)):
    """The rows of `table` with these job_ids as one Arrow table; None when the
    table does not exist (yet). `In` filter verified live against Lakekeeper
    (Plan 2 Task 4), bounded so no scan is planned for an endless list."""
    import pyarrow as pa
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import In

    try:
        iceberg_table = catalog.load_table(table)
    except NoSuchTableError:
        return None
    job_ids = sorted(job_ids)
    batches = [job_ids[i : i + BATCH_SIZE] for i in range(0, len(job_ids), BATCH_SIZE)] or [[]]
    return pa.concat_tables(
        iceberg_table.scan(row_filter=In("job_id", batch), selected_fields=tuple(columns)).to_arrow()
        for batch in batches
    )


@dataclass
class IcebergLake:
    """Production `Lake`: a live pyiceberg catalog."""

    catalog: object

    def rows(self, landing_table: str, job_ids: Sequence[int]) -> Mapping[int, list[dict]]:
        found = read_lake_rows(self.catalog, LAKE_TABLES[landing_table], job_ids)
        by_job: dict[int, list[dict]] = {}
        if found is not None:
            for row in _iter_rows(found):
                by_job.setdefault(row["job_id"], []).append(row)
        return by_job


def _iter_rows(table):
    for batch in table.to_batches(max_chunksize=1000):
        yield from batch.to_pylist()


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

#: trace's `decimal` columns land as decimal(38, 10) (connectorx), so digits
#: beyond the tenth are not in the lake, and are no reason to keep the row.
_LAKE_DECIMAL_STEP = Decimal("1e-10")


def _same(landing, lake) -> bool:
    if isinstance(landing, Decimal):
        if landing.is_nan():
            return lake is None  # pipeline.py, _without_unstorable_numbers
        if lake is None or not landing.is_finite():
            return False
        with localcontext() as context:
            context.prec = 80
            return abs(landing - Decimal(lake)) < _LAKE_DECIMAL_STEP
    return landing == lake


def job_info_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Every column equal, except that what the collector has not fetched yet
    (NULL, or a false flag) says nothing the lake could be missing: the lake
    may hold the value from before the job came back (pipeline.py,
    `_keep_fetched_values`)."""
    empty = {"status": None, "job_submit_timestamp": None, "jdl_set": False, "trace_set": False}
    return [
        name
        for name, value in landing.items()
        if not (name in empty and (value is None or value == empty[name])) and not _same(value, lake.get(name))
    ]


def trace_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Every column equal, NULLs included."""
    return [name for name, value in landing.items() if not _same(value, lake.get(name))]


def jdl_differences(landing: Mapping, lake: Mapping) -> list[str]:
    """Nothing in the JDL is missing from the lake's row, and nothing in that
    row is left over from another JDL. Works from the JSON document itself,
    not from parse_jdl's output, so that a mistake there does not confirm
    itself."""
    if landing["lpmjobtypeid"] != lake.get("lpmjobtypeid"):
        return ["lpmjobtypeid"]
    raw = landing["full_jdl"]
    if lake.get("full_jdl_raw") == raw:
        return []  # the original text itself is there
    try:
        wanted = values_by_column(_decode_jdl_object(raw))
    except (ValueError, TypeError):
        return ["full_jdl_raw"]
    if lake.get("jdl_parse_ok") is not True:
        return ["jdl_parse_ok"]
    served = {name: value for name, value in lake.items() if name.startswith("jdl__")}
    return sorted(
        name for name in set(served) | set(wanted) if not _serves(served.get(name), wanted.get(name, []))
    )


def _serves(served: str | None, values: list) -> bool:
    if not values:
        return served is None
    if len(values) > 1 or served is None:
        return False
    if isinstance(values[0], str):
        return served == values[0]
    try:
        return json.loads(served) == values[0]
    except ValueError:
        return False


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
    """Rule 1. `cutoffs`: {"naive": ..., "aware": ...}, the same moment."""
    with conn.cursor() as cur:
        cur.execute(_OLD_JOBS_SQL, dict(cutoffs))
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
        if not served:
            reasons[job_id] = "not in the lake"
        elif len(served) > 1:
            reasons[job_id] = f"{len(served)} rows in the lake"
        elif differences := _DIFFERENCES[table](_content(rows[0]), served[0]):
            reasons[job_id] = "differs in " + ", ".join(differences[:5]) + (" ..." if len(differences) > 5 else "")
    return reasons


def retain_batch(conn, lake: Lake, job_ids: list[int], cutoffs: Mapping[str, datetime]) -> dict[str, TableResult]:
    """Rules 2 and 3 for up to BATCH_SIZE old jobs."""
    landing: dict[str, dict[int, list[dict]]] = {}
    unverified: dict[str, dict[int, str]] = {}
    for table in LANDING_TABLES:
        landing[table] = _landing_rows(conn, table, job_ids)
        conn.commit()  # no transaction stays open while the lake is read
        present = list(landing[table])
        unverified[table] = find_unverified(table, landing[table], lake.rows(table, present) if present else {})
        if table == "mon_jdls":
            _log_superseded_jdls(landing[table], unverified[table])
        # Only the identity of the rows is needed from here on.
        landing[table] = {
            job_id: [(row["row_ctid"], row["row_xmin"]) for row in rows] for job_id, rows in landing[table].items()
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
    results = {}
    with conn.cursor() as cur:
        for table in LANDING_TABLES:  # job_info first: see _DELETE_SQL
            versions = [v for job_id, rows in landing[table].items() if job_id not in held for v in rows]
            deleted = 0
            if versions:
                parameters = [[ctid for ctid, _ in versions], [xmin for _, xmin in versions]]
                if table != "mon_jdls":
                    parameters.append(cutoffs["naive" if table == "job_info" else "aware"])
                cur.execute(_DELETE_SQL[table], parameters)
                deleted = cur.rowcount
            results[table] = TableResult(
                kept=sum(len(rows) for job_id, rows in landing[table].items() if job_id in held),
                deleted=deleted,
                unverified=len(unverified[table]),
            )
    conn.commit()
    return results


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
    check_trace_plausibility(conn, cutoffs["aware"])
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
