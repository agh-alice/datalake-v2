"""alice-ingest CLI: nightly landing-PostgreSQL -> Iceberg (Lakekeeper REST) pipeline.

Config is assembled entirely from environment variables at process start --
no toml files ship in the image (brief requirement, Plan 2 Task 2 Step 3).
Every dlt/PyIceberg call below is written to match the verified forms in
`research/2026-07-12_dlt-iceberg-lakekeeper-api-verification.md` (Option A
architecture: dlt `destination="filesystem"` + `table_format="iceberg"` +
`[iceberg_catalog]` REST config pointed at Lakekeeper).

Env-var contract (brief, Task 2 Interfaces):
    PG_URL              landing PostgreSQL connection string (mon-data)
    S3_ENDPOINT         S3-compatible endpoint (MinIO on kind; Cyfronet S3 in prod)
    S3_ACCESS_KEY       S3 access key id
    S3_SECRET_KEY       S3 secret access key
    S3_BUCKET           bucket backing the Lakekeeper warehouse (e.g. "warehouse")
    LAKEKEEPER_URI      Lakekeeper base URI, e.g. http://lakekeeper.lakekeeper.svc:8181
                         (NOT including /catalog -- appended below, per the
                         research doc: "Iceberg REST at <base>/catalog")
    LAKEKEEPER_WAREHOUSE  Lakekeeper warehouse name (Task 1 bootstraps "default")
    RETENTION_DAYS      landing-row retention window in days (default "14";
                         consumed by retention.py, Plan 2 Task 4 -- read here
                         only for the env-var contract/CLI wiring)
    S3_REGION           optional, default "local-01" (not part of the brief's
                         listed contract; MinIO/kind ignores the value, any
                         non-empty string satisfies the S3 SDK -- documented
                         here rather than silently hardcoded)

    INGEST_REREAD_SINCE  optional, for one run by hand (docs/runbooks/
                         backfill.md): also re-read every row of every job
                         whose `job_info.last_update` is at or after this ISO
                         date or date-time. NAIVE only, no UTC offset: the
                         column is `timestamp WITHOUT time zone`, and an aware
                         literal compared with it is silently shifted by the
                         session's time zone. (Replaces INGEST_INITIAL_*,
                         which only ever worked on a pipeline's first run.)

What a nightly reads: every row written since the last one that succeeded
-------------------------------------------------------------------------
No table has a column that says when a row was written:

  - `job_info.last_update` moves with every monitoring event, but NOT when the
    collector fills in `status`, `job_submit_timestamp` and the two flags, from
    15 minutes to a day later. A cursor on it never saw the final status.
  - `trace` rows are inserted up to a day after the job's last event, carrying
    the source's own `laststatuschangetimestamp`, which may be older than ones
    already read, or NULL.
  - `mon_jdls` has no timestamp, and JDLs do not arrive in `job_id` order.
  - `trace_usage` and `trace_text` have no timestamp either. A row is written with its `trace` row.

PostgreSQL itself does record it. Every inserted or updated row version carries
the transaction that wrote it (`xmin`), and transaction ids only go up. So a
nightly notes the oldest transaction still running when it starts, and the next
one reads every row version from that transaction on. That holds whatever the
collector's rules are or become, and an unchanged row is not read again (except
for the two small overlaps below). Re-reading the last two days by
`last_update` instead would also work, but triples the JDL leg, by far the
longest.

Slices: a killed run does not start again from zero
---------------------------------------------------
A table is not read in one go. The first run has weeks to load, and even one
night's JDLs do not fit in memory. `_Pass` cuts what is to be read into slices
of SLICE_ROWS rows, by job_id, and loads one after the other, each with its own
commit. By job_id, because that is how the lake's files are laid out (lake.py),
and because all JDLs of one job are then in the same slice, whichever is last.

The position is kept per table, in dlt's state, which is stored in the lake
only after the slice's load has completed:

  - `landing_position`: every row version from before it is in the lake. It is
    noted when a pass begins, before anything is read, and becomes the table's
    position only with the last slice.
  - `unfinished`: the position noted by a pass that is not through yet, and the
    job_id up to which it is. The next run reads on from there, by the old
    position, and takes over the noted one at the end; then it makes a pass of
    its own. Whatever is written behind the back of a pass, in slices it has
    done, carries a later transaction id than the noted one.

So a run that is killed loses at most the slice it was working on, and that one
is loaded again: loading a row twice changes nothing.

(VACUUM "freezing" old rows is no problem: since PostgreSQL 9.4 it sets a mark
in the row's header and leaves `xmin` as it was. test_ingest.py checks it.)

Where transaction ids can mislead, and what covers it:

  - After a crash, PostgreSQL can use the last few ids again that it had handed
    out but not yet written to disk (`synchronous_commit` is off on the landing
    database): XID_SAFETY_MARGIN re-reads that much extra.
  - After a failover to a replica, or a restore from a backup, everything the
    new primary had not received is gone, and its ids are used again, however
    many they are. PostgreSQL then counts a new timeline, which the position
    notes. When it has changed, the nightly also goes by time: whatever carries
    a reused id was written after the last load, and the collector only writes
    about jobs that had an event within the day before, so it re-reads every
    job with a `last_update` from CATCH_UP_DAYS before that load on. A planned
    switchover looks the same. That one nightly has about three days of JDLs to
    read instead of one.
  - Another database altogether (a different system identifier): the ids mean
    nothing, and neither does the time. The nightly reads everything.
  - Any of these between a killed run and the next one: that one's own pass goes
    by the position the killed one noted, so it notices, too.
  - Whatever is missed all the same stays in PostgreSQL: retention compares
    contents before it deletes. Rows it has refused for REREAD_GRACE_DAYS are
    read again by every nightly, so a miss repairs itself.

A crash or a failover can also leave PostgreSQL BEHIND the lake:
`lake_status_stands`, `_keep_what_the_lake_knows`.
"""

from __future__ import annotations

import argparse
import contextlib
import copy
import functools
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Mapping, MutableMapping
from urllib.parse import quote

import dlt
import sqlalchemy as sa
from dlt.destinations.impl.filesystem.iceberg_adapter import PARTITION_HINT, TABLE_PROPERTIES_HINT, iceberg_partition
from dlt.sources.sql_database import sql_database, sql_table

from alice_ingest import lake, runs, tracing
from alice_ingest.jdl import parse_jdl

logger = logging.getLogger(__name__)

DATASET_NAME = "alice"  # Iceberg namespace served to the ML consumer (design D-served-contract)
DEFAULT_RETENTION_DAYS = "14"  # owner decision 2026-07-12; consumed by retention.py (Task 4)
DEFAULT_S3_REGION = "local-01"

_REQUIRED_ENV_VARS = (
    "PG_URL",
    "S3_ENDPOINT",
    "S3_ACCESS_KEY",
    "S3_SECRET_KEY",
    "S3_BUCKET",
    "LAKEKEEPER_URI",
    "LAKEKEEPER_WAREHOUSE",
)

ENV_REREAD_SINCE = "INGEST_REREAD_SINCE"
_REMOVED_ENV_VARS = ("INGEST_INITIAL_JOB_INFO", "INGEST_INITIAL_TRACE", "INGEST_INITIAL_MON_JDLS")

# Module docstring, "Where transaction ids can mislead". The collector commits
# about 530 transactions a second, so this is roughly the last half hour; an
# unflushed WAL buffer is behind by less than a second.
XID_SAFETY_MARGIN = 1_000_000

# Module docstring. One day is the collector's own limit; the second one is for
# a fetch that took long and for `last_update` being in the collector's time zone.
CATCH_UP_DAYS = 2

# Retention runs right after the nightly, so a row this much older than the
# retention period is one that retention has already refused to delete.
REREAD_GRACE_DAYS = 2

# Rows per slice (module docstring). Every slice costs a few seconds of its own
# (a commit in the lake, dlt's bookkeeping), and its rows are held in memory:
# 50,000 JDLs of 3.9 KB are 200 MB, 500,000 rows of trace_usage 280 MB (15 lines
# a job), of the other two far less.
SLICE_ROWS = {
    "job_info": 500_000, "trace": 500_000, "mon_jdls": 50_000, "trace_usage": 500_000, "trace_text": 50_000,
}
# Beside the rows, the bytes of the column `packed` that a slice of trace_text reads at the most (texts.py, which
# bounds what they unpack to). 50,000 ordinary rows are 40 MB.
PACKED_SLICE_BYTES = {"trace_text": 100_000_000}

# (connect, read) in seconds for every request to the catalogue. pyiceberg 0.12.0 sends
# them without any, and a catalogue that takes a request and says nothing held a step
# until its deadline. Its own setting for this, `connection.timeout` (apache/
# iceberg-python#3418), is in no release yet: once it is, use that instead.
CATALOG_TIMEOUT = (10, 60)

# How long dlt's record of each load is kept, for looking things up.
LOAD_RECORDS_DAYS = 30

# Which of several JDL rows of one job is served: the one written last. The
# table has no key, so a collector that restarts between inserting a JDL and
# marking it fetched inserts it again. The last copy is what the collector
# knew last; it is also what the consumer's own `drop_duplicates(keep="last")`
# picks, and what the upsert does when the copies arrive on different nights.
# `seq` is a column of ours, numbered by PostgreSQL (tests/fixtures/
# collector_schema.sql). Neither `xmin` nor the position in the table would do:
# transaction ids wrap after 2^31, about 47 days of traffic, and rows held back
# by retention, or written while ingest is off, get older than that; and space
# freed by retention is used again. Used by retention.py too: both must pick the
# same row.
NEWEST_JDL_FIRST = "mon_jdls.seq DESC"
NO_SEQ = (
    "alice-ingest: mon_jdls has no column seq, so the last of several JDLs of a job cannot be told. "
    "The collector's schema step adds it (envs/prod/orchestration/templates/mlclient.yaml): "
    "ALTER TABLE mon_jdls ADD COLUMN seq bigint GENERATED ALWAYS AS IDENTITY"
)


# `_dlt_load_id` of the tables that get it since 31 December 2026 (`_stamp_rows_with_their_load`). dlt declares it
# NOT NULL, and pyiceberg adds no such column to a table that has rows ("Incompatible change: cannot add required
# column"): without this hint every load of a lake from before would fail. Not for mon_jdls_parsed, which has had
# the column from the start as dlt declares it: `data_type: freeze` would take the hint for a change of type.
LOAD_ID_HINT = {"_dlt_load_id": {"data_type": "text", "nullable": True}}


def lake_status_stands(status, lake_status) -> bool:
    """Whether the lake's status of a job is worth more than PostgreSQL's, which
    is not always the last word: after a crash or a failover it can have an
    older version of a row that the lake has already loaded, and a job whose
    rows retention has deleted starts again with an empty one.

    - PostgreSQL has none: no status is no news.
    - The lake has DONE. The collector asks about a job until it is DONE, and
      never again. So whatever else PostgreSQL says, it is not news. (One case
      is given up: JAliEn lets a user resubmit a DONE job, and when retention
      has already removed its rows, the collector does ask again.)

    Between any two others PostgreSQL's wins. Nothing in the rows tells which is
    later, not even last_update: a job that is resubmitted sends an event first
    and gets its new status up to a day later, without another change of
    last_update. What this gives up: an ERROR_* or KILLED goes back to an older
    status when a failover loses the update and a nightly had read it in the
    fraction of a second before (replication lag measured on production on
    2026-12-22: 0.24 s).
    """
    return status is None or lake_status == "DONE"


def done_stands_over(status, lake_status) -> bool:
    """Where `lake_status_stands` keeps the lake's DONE over another status that
    PostgreSQL has. Counted and printed by the load and by retention: on a night without
    a failover there is no such job, and if there is one, the rule no longer fits."""
    return lake_status == "DONE" and status not in (None, "DONE")


def done_kept_line(jobs: int) -> str:
    return f"STATUS: DONE of the lake kept over another status for {jobs} job(s)"


# The jobs of the load under way for which `done_stands_over` held.
_done_kept: set[int] = set()


def _now() -> datetime:
    """Seam for tests to move the clock, same as maintenance.py's."""
    return datetime.now(timezone.utc)


# The course of each job's CPU, memory and disk, and the text of its trace. The collector
# makes these tables, and `landing` can be without them: this image may be there first.
USAGE_TABLE = "trace_usage"
TEXT_TABLE = "trace_text"
OPTIONAL_TABLES = (USAGE_TABLE, TEXT_TABLE)


def has_table(conn, table: str) -> bool:
    """Whether the landing database has this table. `conn`: psycopg2."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (table,))
        return cur.fetchone()[0]


def _require_env(env: Mapping[str, str], name: str) -> str:
    value = env.get(name)
    if not value:
        raise SystemExit(f"alice-ingest: required env var {name} is not set")
    return value


def _check_required_env(env: Mapping[str, str]) -> None:
    missing = [name for name in _REQUIRED_ENV_VARS if not env.get(name)]
    if missing:
        raise SystemExit(
            "alice-ingest: missing required env var(s): " + ", ".join(missing)
        )
    removed = [name for name in _REMOVED_ENV_VARS if env.get(name)]
    if removed:
        raise SystemExit(
            f"alice-ingest: {', '.join(removed)} no longer exist(s); use "
            f"{ENV_REREAD_SINCE} (docs/runbooks/backfill.md)"
        )


def _reread_since(env: Mapping[str, str]) -> datetime | None:
    """INGEST_REREAD_SINCE as a naive datetime (module docstring)."""
    raw = env.get(ENV_REREAD_SINCE)
    if not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise SystemExit(
            f"alice-ingest: invalid {ENV_REREAD_SINCE}={raw!r}: expected an ISO "
            f"date (2026-03-01) or date-time (2026-03-01T00:00:00): {exc}"
        ) from exc
    if parsed.tzinfo is not None:
        raise SystemExit(
            f"alice-ingest: invalid {ENV_REREAD_SINCE}={raw!r}: must be naive (no "
            f"UTC offset), job_info.last_update is `timestamp WITHOUT time zone`"
        )
    return parsed


def _time_out_catalog_requests() -> None:
    """A transport adapter of requests on every session that pyiceberg's REST catalogue
    makes, the one for its first request included. On the class, because dlt and
    retention each make a catalogue of their own."""
    from pyiceberg.catalog.rest import RestCatalog
    from requests.adapters import HTTPAdapter

    create = RestCatalog._create_session
    if getattr(create, "times_out", False):
        return

    class Adapter(HTTPAdapter):
        def send(self, request, **kwargs):
            kwargs["timeout"] = kwargs.get("timeout") or CATALOG_TIMEOUT
            return super().send(request, **kwargs)

    def create_session(catalog):
        session = create(catalog)
        for scheme in ("http://", "https://"):
            session.mount(scheme, Adapter())
        return session

    create_session.times_out = True
    RestCatalog._create_session = create_session


def iceberg_catalog_properties(env: Mapping[str, str]) -> dict[str, str]:
    """Flat dotted-key pyiceberg REST catalog properties -- the same shape
    `pyiceberg.catalog.load_catalog(warehouse, **properties)` expects
    (verified live against this cluster, Plan 2 Task 1's kind-verify.sh
    probe and Task 4's retention.py). Shared by `configure_dlt()` (which
    wraps this dict for dlt's filesystem destination) and
    `retention.py`'s `load_iceberg_catalog()` (a direct pyiceberg REST
    client for the presence-verification scan) so the two call sites can
    never drift out of sync.

    Per-key dotted assignment into dlt's config tree (e.g.
    `dlt.secrets["...config.s3.endpoint"] = ...`) would nest: dlt's
    accessor turns each dotted path into nested dict levels, so
    "s3.endpoint" would land as {"s3": {"endpoint": ...}}. pyiceberg reads
    catalog properties as a flat dict of dotted STRING keys (see
    get_header_properties() etc.), so the nested form is silently ignored
    at runtime -- this function's dict keys are the flat dotted strings
    pyiceberg actually needs (correction recorded in
    research/2026-07-12_dlt-iceberg-lakekeeper-api-verification.md).
    """
    s3_endpoint = _require_env(env, "S3_ENDPOINT")
    s3_access_key = _require_env(env, "S3_ACCESS_KEY")
    s3_secret_key = _require_env(env, "S3_SECRET_KEY")
    s3_region = env.get("S3_REGION", DEFAULT_S3_REGION)
    warehouse = _require_env(env, "LAKEKEEPER_WAREHOUSE")
    catalog_uri = _require_env(env, "LAKEKEEPER_URI").rstrip("/") + "/catalog"
    # Here, because whoever makes a catalogue asks for these first.
    _time_out_catalog_requests()
    properties = {
        "uri": catalog_uri,
        "type": "rest",
        "warehouse": warehouse,
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
        "s3.endpoint": s3_endpoint,
        "s3.access-key-id": s3_access_key,
        "s3.secret-access-key": s3_secret_key,
        "s3.region": s3_region,
    }
    # Lakekeeper keeps a caller's x-request-id, of any form, on every line about the request
    # (https://docs.lakekeeper.io/docs/nightly/logging/): the trace's id, the same on all of a step's.
    if trace := tracing.trace_id():
        properties["header.x-request-id"] = trace
    return properties


def configure_dlt(env: Mapping[str, str]) -> None:
    """Assemble the filesystem destination + Iceberg REST catalog config.

    Programmatic equivalent of the research doc's verified TOML block, set
    via `dlt.secrets[...]` (brief's literal example style -- the explicit
    in-memory config provider dlt consults at these dotted paths does not
    distinguish config/secrets at lookup time; the split matters for
    toml-file hygiene only, which is moot since no toml ships in this image).
    """
    bucket = _require_env(env, "S3_BUCKET")
    s3_endpoint = _require_env(env, "S3_ENDPOINT")
    s3_access_key = _require_env(env, "S3_ACCESS_KEY")
    s3_secret_key = _require_env(env, "S3_SECRET_KEY")
    s3_region = env.get("S3_REGION", DEFAULT_S3_REGION)
    warehouse = _require_env(env, "LAKEKEEPER_WAREHOUSE")

    # [destination.filesystem]
    dlt.secrets["destination.filesystem.bucket_url"] = f"s3://{bucket}"
    # [destination.filesystem.credentials]
    dlt.secrets["destination.filesystem.credentials.aws_access_key_id"] = s3_access_key
    dlt.secrets["destination.filesystem.credentials.aws_secret_access_key"] = s3_secret_key
    dlt.secrets["destination.filesystem.credentials.endpoint_url"] = s3_endpoint
    dlt.secrets["destination.filesystem.credentials.region_name"] = s3_region

    # [iceberg_catalog] -- iceberg_catalog_name mirrors the research doc's
    # verified example, where it equals the warehouse name ("default" on kind).
    dlt.secrets["iceberg_catalog.iceberg_catalog_name"] = warehouse
    dlt.secrets["iceberg_catalog.iceberg_catalog_type"] = "rest"

    # [iceberg_catalog.iceberg_catalog_config] -- set as ONE dict literal
    # (see iceberg_catalog_properties()'s docstring for why: dlt's dotted
    # per-key accessor would nest what pyiceberg needs flat).
    dlt.secrets["iceberg_catalog.iceberg_catalog_config"] = iceberg_catalog_properties(env)

    # Gotcha carried from the research doc: keep purge-on-drop disabled --
    # Lakekeeper hard-deletes can purge recreated tables' files.
    dlt.config["destination.filesystem.iceberg_use_catalog_purge"] = False


# The timeline comes from the WAL position, which is right from the moment of a
# promotion; pg_control_checkpoint() only follows with the next checkpoint.
_POSITION_SQL = sa.text(
    "SELECT (SELECT system_identifier FROM pg_control_system())::text AS system, "
    "substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) AS timeline, "
    "CAST(CAST(pg_snapshot_xmin(pg_current_snapshot()) AS text) AS bigint) AS oldest_running, "
    "CAST(CAST(pg_snapshot_xmax(pg_current_snapshot()) AS text) AS bigint) AS next"
)


def _written_since(table: str, xid: int) -> str:
    """SQL condition: transaction `xid` or a later one wrote this row version."""
    # A subquery, so that it is worked out once and not for each of 14 million rows.
    return (
        f"age({table}.xmin) BETWEEN 0 AND "
        f"(SELECT CAST(CAST(pg_snapshot_xmax(pg_current_snapshot()) AS text) AS bigint)) - ({xid})"
    )


def _job_active_since(moment: datetime) -> str:
    """SQL condition: the row's job has had an event at or after `moment`. In
    terms of the job's row in job_info, which `_slice` joins; it can be missing."""
    return (
        "(job_info.job_id IS NOT NULL AND "
        f"(job_info.last_update IS NULL OR job_info.last_update >= TIMESTAMP '{moment.isoformat(sep=' ')}'))"
    )


def _in_range(table: str, after: int | None, up_to: int | None) -> list[str]:
    bounds = ((">", after), ("<=", up_to))
    return [f"{table}.job_id {operator} {bound}" for operator, bound in bounds if bound is not None]


def _slice(table: str, wanted: str | None, after: int | None = None, up_to: int | None = None) -> str:
    """SQL condition: the row's job is in this range and has a `wanted` row
    (`_rows_to_read`). With a join, because PostgreSQL would look up the job of
    every row by itself for a plain subquery: two minutes for 13 million rows,
    instead of seconds."""
    conditions = _in_range(table, after, up_to)
    if wanted is not None:
        join = ""
        if table != "job_info":
            matching = [f"job_info.job_id = {table}.job_id", *_in_range("job_info", after, up_to)]
            join = f" LEFT JOIN job_info ON {' AND '.join(matching)}"
        where = " AND ".join([f"({wanted})", *conditions])
        conditions.append(f"{table}.job_id IN (SELECT {table}.job_id FROM {table}{join} WHERE {where})")
    return " AND ".join(conditions) or "TRUE"


def _lake_name(table: str) -> str:
    """The name in the lake of a landing table, under which a load counts."""
    return "mon_jdls_parsed" if table == "mon_jdls" else table


def _rows_to_read(table: str, position: Mapping | None, current, env: Mapping[str, str]) -> str | None:
    """SQL condition for the rows this nightly has to read (module docstring);
    None for all of them."""
    if position is None:
        return None
    if position["system"] != current.system:
        logger.warning("%s: this is not the database of the last load, reading the whole table", table)
        runs.put(_lake_name(table), "caught_up", 1)
        return None

    conditions = []
    distance = current.next - position["xid"]
    # age() is a 32-bit distance: beyond that it says nothing any more.
    if comparable := 0 <= distance < 2**31 - XID_SAFETY_MARGIN:
        conditions.append(_written_since(table, position["xid"] - XID_SAFETY_MARGIN))
    if not comparable or position["timeline"] != current.timeline:
        runs.put(_lake_name(table), "caught_up", 1)
        since = datetime.fromisoformat(position["at"]) - timedelta(days=CATCH_UP_DAYS)
        logger.warning(
            "%s: transaction ids do not tell what was written since the last load (failover, restore or "
            "a very long pause; timeline %s, now %s), reading every job active since %s again",
            table,
            position["timeline"],
            current.timeline,
            since,
        )
        conditions.append(_job_active_since(since))

    # What retention keeps refusing, or cannot date because its job is gone.
    retention_days = int(env.get("RETENTION_DAYS", DEFAULT_RETENTION_DAYS))
    overdue = _now().replace(tzinfo=None) - timedelta(days=retention_days + REREAD_GRACE_DAYS)
    conditions.append(f"NOT {_job_active_since(overdue)}")
    if since := _reread_since(env):
        conditions.append(_job_active_since(since))
    return " OR ".join(conditions)


def _note_the_distance(table: str, position: Mapping | None, current) -> None:
    """The transactions since the last load, for the logbook; only where the two can be compared (module
    docstring): the same database and timeline, and no further apart than age() can say."""
    if position is None or (position["system"], position["timeline"]) != (current.system, current.timeline):
        return
    if 0 <= (distance := current.next - position["xid"]) < 2**31 - XID_SAFETY_MARGIN:
        runs.put(_lake_name(table), "xids_since_last_load", distance)


class _Pass:
    """One way through one table, slice by slice (module docstring). Each slice
    is a dlt load of its own; `begin` is called when its query is made, `loaded`
    after it has completed."""

    def __init__(self, first: bool = False):
        #: the run's first pass through the table: it notes how far the database has gone since the last load
        self.first = first
        self.done = False
        #: whether it goes on where a run that was killed has stopped
        self.resumed = False
        #: no job in the lake had a later event when the pass began
        self.latest_event = None
        self._bounds: list[int] | None = None
        self._state: dict | None = None
        self._noted: dict | None = None
        self._live: dict | None = None
        #: rows the next slice reads at the most, where the last one's texts told (texts.py)
        self.most: int | None = None
        #: the landing table, from the first slice on
        self.table: str | None = None
        #: when the slice's rows were asked for, until they are there (`has_read`)
        self.reading_since: datetime | None = None

    def begin(self, table: str, conn, state: dict, env: Mapping[str, str]) -> str:
        """SQL condition for the rows of the next slice. Puts into `state` what
        will be true once they are loaded."""
        with tracing.span("find", table=table), tracing.timed("find"):
            wanted = self._find(table, conn, state, env)
        self.reading_since = datetime.now(timezone.utc)
        return wanted

    def has_read(self, rows: int) -> None:
        """The slice's rows are here, in one piece: a span of their reading alone, from the question for them, and the
        same time among the extract's numbers."""
        if self.reading_since:
            now = datetime.now(timezone.utc)
            tracing.took("read", (now - self.reading_since).total_seconds())
            tracing.past("read landing", self.reading_since, now, table=self.table, returned_rows=rows)
            self.reading_since = None

    def _find(self, table: str, conn, state: dict, env: Mapping[str, str]) -> str:
        at = _now().replace(tzinfo=None)
        self.table = table
        # Before the rows are read, so whatever is written meanwhile is read
        # twice rather than never.
        current = conn.execute(_POSITION_SQL).one()
        # dlt may ask for the query more than once: always the same slice.
        if self._state is None:
            self._state = copy.deepcopy(dict(state))
        unfinished = self._state.get("unfinished")
        if self._bounds is None and unfinished:
            self.resumed = True
            runs.add(_lake_name(table), "resumed", 1)
            logger.warning("%s: a run has stopped after job %s, going on there", table, unfinished["up_to"])
        noted = {
            "system": current.system,
            "timeline": current.timeline,
            "xid": current.oldest_running,
            "at": at.isoformat(),
        }

        after = None
        if unfinished:
            noted, after = unfinished["position"], unfinished["up_to"]
        wanted = _rows_to_read(table, self._state.get("landing_position"), current, env)
        if self.first and self._bounds is None:
            _note_the_distance(table, self._state.get("landing_position"), current)
        if self._bounds is None:
            self._bounds = list(conn.execute(_last_of_each_slice(table, _slice(table, wanted, after))).scalars())
            logger.info("%s: %d slice(s)", table, len(self._bounds) + 1)
        up_to = next((bound for bound in self._bounds if after is None or bound > after), None)

        self._noted, self._live = noted, state  # for a slice that ends early (`cut_short`)
        self.done = up_to is None
        if up_to is None:
            # Not bounded above: a job that has appeared since is read, too.
            state["landing_position"] = noted
            state.pop("unfinished", None)
        else:
            state["unfinished"] = {"position": noted, "up_to": up_to}
        return _slice(table, wanted, after, up_to)

    def cut_short(self, last: int) -> None:
        """The slice ends at `last` after all, and what follows is the next one's. Before the load is
        done: what `begin` has put into the state is put right."""
        if (before := self._state.get("landing_position")) is None:
            self._live.pop("landing_position", None)
        else:
            self._live["landing_position"] = before
        self._live["unfinished"] = {"position": self._noted, "up_to": last}
        self.done = False

    def loaded(self) -> None:
        if self._state is None:
            raise RuntimeError("alice-ingest: dlt has completed a load without reading the landing table")
        self._state = None


def _last_of_each_slice(table: str, wanted: str):
    """SQL for the last job_id of each slice but the last one."""
    ends, sizes = f"n % {SLICE_ROWS[table]} = 0", ""
    if most := PACKED_SLICE_BYTES.get(table):  # and where the bytes so far pass another `most` of them
        ends = f"({ends} OR held / {most} > (held - own) / {most})"
        sizes = ", sum(octet_length(packed)) OVER (ORDER BY job_id) AS held, octet_length(packed) AS own"
    return sa.text(
        "SELECT job_id FROM (SELECT job_id, row_number() OVER (ORDER BY job_id) AS n, "
        f"count(*) OVER () AS total{sizes} FROM {table} WHERE {wanted}) numbered "
        f"WHERE {ends} AND n < total ORDER BY job_id"
    )


def _next_slice(env: Mapping[str, str], through: _Pass, shape=lambda query, table: query):
    """dlt `query_adapter_callback`: select what the pass has to read next.
    `shape` is the table's own adjustment of the query."""

    def adapt(query, table, incremental, engine):
        with engine.connect() as conn:
            slice_ = through.begin(table.name, conn, dlt.current.resource_state(), env)
        return shape(query.where(sa.text(slice_)), table)

    return adapt


def _keep_what_the_lake_knows(env: Mapping[str, str], through: _Pass):
    """Map over job_info batches: PostgreSQL's row is not always the last word
    (`lake_status_stands`). Three things do not go back in the lake:

    - a status of DONE, or any status where PostgreSQL has none;
    - `last_update`;
    - what the collector has fetched: the submit time and the two flags stay
      when PostgreSQL's row does not have them (yet).
    """
    # 0 and not only NULL: what the fetcher writes when CERN gives no submit time.
    empty = {"job_submit_timestamp": 0, "jdl_set": False, "trace_set": False}

    def fill(batch):
        import pyarrow as pa
        import pyarrow.compute as pc

        from alice_ingest import retention

        table = lake.open_table(retention.load_iceberg_catalog(env), f"{DATASET_NAME}.job_info")  # the catalogue
        if table is None or not batch.num_rows:
            return batch

        @contextlib.contextmanager
        def asking_the_lake():  # for what it has of the jobs that were read: a span, and a number of the extract's
            with tracing.span("read lake", table="job_info"), tracing.timed("lake"):
                yield

        # The lake cannot know more about a job that is DONE, complete, and has
        # had an event later than any in the lake: most jobs of a night. "In the
        # lake" as of the beginning of the pass: a slice brings no job of another
        # one, and with the new rows there every job would look doubtful.
        if through.latest_event is None:
            with asking_the_lake():
                through.latest_event = lake.latest(table, "last_update")
        blank = [pc.equal(batch[name], empty[name]) for name in empty]  # NULL: unknown, so in doubt
        doubts = [pc.not_equal(batch["status"], "DONE"), *blank]
        if through.latest_event is not None:
            doubts.append(pc.less_equal(batch["last_update"], pa.scalar(through.latest_event, batch["last_update"].type)))
            doubtful = batch.filter(functools.reduce(pc.or_, [pc.fill_null(doubt, True) for doubt in doubts]))
        else:
            doubtful = batch
        names = ("job_id", "status", "last_update", *empty)
        known = {}
        if doubtful.num_rows:
            with asking_the_lake():
                found = retention.read_lake_rows(table, doubtful["job_id"].to_pylist(), names)
                known = {row["job_id"]: row for row in found}

        if not known:
            return batch

        columns = {name: batch[name].to_pylist() for name in names}
        for i, job_id in enumerate(columns["job_id"]):
            row = known.get(job_id)
            if row is None:
                continue
            ours, theirs = columns["last_update"][i], row["last_update"]
            if done_stands_over(columns["status"][i], row["status"]):
                _done_kept.add(job_id)
            if lake_status_stands(columns["status"][i], row["status"]):
                columns["status"][i] = row["status"]
            if theirs is not None and (ours is None or ours < theirs):
                columns["last_update"][i] = theirs
            for name, nothing in empty.items():
                if row[name] is not None and columns[name][i] in (None, nothing):
                    columns[name][i] = row[name]
        for name in names[1:]:
            position = batch.schema.get_field_index(name)
            field = batch.schema.field(position)
            batch = batch.set_column(position, field, pa.array(columns[name], type=field.type))
        return batch

    return fill


def _storable_numbers(query, table):
    """trace's two `decimal` columns land as decimal(38, 10). One value that
    does not fit (NaN, Infinity, 19 or more digits before the point) makes the
    reader fail, and with it every nightly from then on. Such a value becomes
    NULL here; for NaN that is what the consumer reads either way, and for the
    others retention sees that the lake lacks the number and keeps the row.
    Rounded here because the reader rounds very long numbers twice, which can
    change the tenth decimal place."""
    return query.with_only_columns(
        *(
            sa.case(
                (sa.func.abs(sa.func.round(column, 10)) < sa.text("1e18"), sa.func.round(column, 10))
            ).label(column.name)
            if isinstance(column.type, sa.Numeric)
            else column
            for column in table.columns
        )
    )


def _last_copy_per_job(query, table):
    """One JDL per job, the one written last (NEWEST_JDL_FIRST). Two rows of one
    job in a batch abort the Iceberg upsert, every night, until someone cleans
    the table."""
    # Everything in a JDL is served as text (jdl.py). dlt would otherwise guess
    # from the first value it sees: a string that looks like an ISO date-time
    # makes a timestamp column, and the first one that does not then breaks the
    # frozen schema contract.
    dlt.current.source_schema().remove_type_detection("iso_timestamp")
    return query.distinct(table.c.job_id).order_by(table.c.job_id, sa.text(NEWEST_JDL_FIRST))


def _hide_seq(table) -> None:
    """dlt `table_adapter_callback`: `seq` orders the JDLs (NEWEST_JDL_FIRST) and
    is of no use to anybody else, so it is not loaded."""
    if "seq" not in table.c:
        raise SystemExit(NO_SEQ)
    table._columns.remove(table.c.seq)  # as dlt's own default_table_adapter does


def _upsert_hints(lake_table: str) -> dict:
    return dict(
        primary_key="job_id",
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        schema_contract={"columns": "evolve", "data_type": "freeze"},
        table_format="iceberg",
        additional_table_hints={
            # Both only take effect when dlt creates the table: lake.py.
            PARTITION_HINT: [iceberg_partition.truncate(lake.PARTITION_WIDTH[lake_table], "job_id").to_dict()],
            TABLE_PROPERTIES_HINT: {
                "commit.manifest-merge.enabled": "true",
                **({"write.parquet.page-row-limit": str(lake.FEW_ROWS)} if lake_table in lake.READ_BY_PARTS else {}),
            },
        },
    )


# Memory to sort and join in, for the load's own sessions. With it a night's
# queries took 246 s instead of 261 and wrote no temporary files, instead of
# 4.2 GB (14 days of rows). Not for the whole server: 20 of Trino's joins at once
# had it killed for memory, and the load asks one query at a time. Not for
# retention: its selection of old jobs took 133 s with it, 76 without.
_WORK_MEM = "work_mem=1GB"


def _with_work_mem(pg_url: str) -> str:
    """The address for the tables that connectorx reads. Both connectorx and
    the engine that cuts the slices take `options` from it. Written as one word:
    a space would be rendered as `+`, which connectorx does not read as a space."""
    address = sa.make_url(pg_url).update_query_dict({"options": f"--{_WORK_MEM}"})
    return address.render_as_string(hide_password=False)


def _build_arrow_source(pg_url: str, table: str, env: Mapping[str, str], through: _Pass, shape, reflected=None):
    """connectorx backend (fast, columnar): a whole slice as one Arrow table."""

    def read(batch):
        through.has_read(batch.num_rows)
        return batch

    source = sql_database(
        credentials=_with_work_mem(pg_url),
        # Without it dlt reflects the whole schema, which has some twenty tables
        # of the collector's own library in it.
        table_names=[table],
        backend="connectorx",
        chunk_size=SLICE_ROWS[table],
        table_adapter_callback=reflected,
        query_adapter_callback=_next_slice(env, through, shape),
    )
    source.resources[table].add_map(read)  # before any other map: what they take is not reading
    return source


def build_job_info_source(pg_url: str, env: Mapping[str, str] | None = None, through: _Pass | None = None):
    env, through = env if env is not None else os.environ, through or _Pass()
    source = _build_arrow_source(pg_url, "job_info", env, through, lambda query, table: query)
    source.job_info.add_map(_keep_what_the_lake_knows(env, through))
    source.job_info.apply_hints(
        **_upsert_hints("job_info"),
        # Unknown until the trace is read (the new collector). NOT NULL in the landing table until that
        # writes there, and dlt copies it: the first job without a site would then stop the nightly.
        columns={"site": {"nullable": True}, **LOAD_ID_HINT},
    )
    return source


def build_trace_source(pg_url: str, env: Mapping[str, str] | None = None, through: _Pass | None = None):
    """All 18 columns as production has them; there is no `last_update` among
    them (research/2026-07-12_ml-consumer-data-contract.md, "Production schema
    ground truth")."""
    env, through = env if env is not None else os.environ, through or _Pass()
    source = _build_arrow_source(pg_url, "trace", env, through, _storable_numbers)
    source.trace.apply_hints(**_upsert_hints("trace"), columns=LOAD_ID_HINT)
    return source


def _only_the_job_is_never_unknown(table) -> None:
    """dlt `table_adapter_callback`: no NOT NULL but job_id's goes into the lake.
    dlt would keep it, and take a NOT NULL that is dropped in `landing` later
    for a change of type, which `data_type: freeze` refuses: no load at all."""
    for column in table.columns:
        if column.name != "job_id":
            column.nullable = True


def build_trace_usage_source(pg_url: str, env: Mapping[str, str] | None = None, through: _Pass | None = None):
    """The course of each job's CPU, memory and disk: a list for each quantity,
    with one value for each line of the job's trace."""
    env, through = env if env is not None else os.environ, through or _Pass()
    source = _build_arrow_source(
        pg_url, USAGE_TABLE, env, through, lambda query, table: query, _only_the_job_is_never_unknown
    )
    source.trace_usage.apply_hints(**_upsert_hints(USAGE_TABLE), columns=LOAD_ID_HINT)
    return source


# The JDLs are read through a server-side cursor, and PostgreSQL plans one for a
# quick start: for its first tenth (`cursor_tuple_fraction`, 0.1 by default). We
# always read all of it. With 14 days of JDLs the first slice, which has no lower
# bound, was then read by walking through the whole table in the order of job_id:
# some 50 minutes (calculated from 7.8 MB/s) instead of 77 s (trial of 2026-12-25,
# 15 million JDLs). Set here and not in the database, where the ingest shares its
# role with the collector. The other tables do not go through a cursor.
_PLAN_FOR_ALL_ROWS = {"connect_args": {"options": f"-c cursor_tuple_fraction=1 -c {_WORK_MEM}"}}


def build_mon_jdls_resource(pg_url: str, env: Mapping[str, str] | None = None, through: _Pass | None = None):
    """mon_jdls -> mon_jdls_parsed: MUST use the sqlalchemy backend.

    add_map(parse_jdl) requires row dicts; connectorx/pyarrow backends yield
    pyarrow.Table items and silently skip per-row maps (verified 2026-07-12,
    research doc).

    `max_table_nesting = 1` (final-review N3, controller decision): without
    it, dlt spins JDL list fields (e.g. `Packages`) off into a CHILD TABLE
    (`mon_jdls_parsed__jdl__packages`, one row per list item) instead of
    landing them as a VALUE column on `mon_jdls_parsed` -- the ML
    consumer's data contract expects Packages as a column. Verified
    empirically against dlt 1.28.2 and 1.34.0 (ingest/tests/test_pipeline.py,
    TestMaxTableNestingSuppressesChildTables): this is a settable PROPERTY
    on `DltResource` (`dlt/extract/resource.py`), NOT an `apply_hints()`
    kwarg -- `apply_hints()` takes no `max_table_nesting` parameter at all
    in 1.28.2. `max_table_nesting=1` is the specific value that keeps
    ordinary dict flattening (`jdl__ttl`, `jdl__lpm_pass_name`, etc.)
    working while demoting list fields to JSON-typed columns instead of
    child tables; `max_table_nesting=0` would suppress the dict flattening
    too (collapses the whole `jdl` field into one JSON column), which is
    NOT what's wanted here.
    """
    env, through = env if env is not None else os.environ, through or _Pass()
    resource = sql_table(
        credentials=pg_url,
        table="mon_jdls",
        backend="sqlalchemy",
        chunk_size=5_000,
        engine_kwargs=_PLAN_FOR_ALL_ROWS,
        table_adapter_callback=_hide_seq,
        query_adapter_callback=_next_slice(env, through, _last_copy_per_job),
    )
    resource.add_map(tracing.timing("parse", parse_jdl))
    resource.apply_hints(
        **_upsert_hints("mon_jdls_parsed"),
        table_name="mon_jdls_parsed",
        columns={
            # NOT NULL in the landing table, and always NULL in the lake:
            # parse_jdl takes it apart. The column stays because the contract
            # view selects it; without this hint dlt copies the NOT NULL and
            # refuses every row.
            "full_jdl": {"data_type": "text", "nullable": True},
            # The original text, only for JDLs whose fields do not hold all of
            # it (parse_jdl). Declared so the column exists whether or not such
            # a row has been seen: the contract view selects it, too (research/
            # 2026-07-13_production-data-dress-rehearsal.md, subtractive drift).
            # (jdl_parse_ok needs no hint: parse_jdl sets it on EVERY record.)
            "full_jdl_raw": {"data_type": "text", "nullable": True},
        },
    )
    resource.max_table_nesting = 1
    return resource


# The lake tables that `lake.replace_rows` has written in the load under way.
_replaced: set[str] = set()


def _load_job_tables_in_one_commit() -> None:
    """Make dlt load our tables with `lake.replace_rows`. Its own merge hands
    1,000 rows at a time to pyiceberg's `Table.upsert`, which reads every file
    of the table for each of them (lake.py), and refuses to update a row at all
    when a new column has been added since the last commit, which JDLs do all
    the time. dlt has no hook for it, so this wraps the function that its load
    job calls."""
    from dlt.common.libs import pyiceberg as dlt_pyiceberg

    merge = dlt_pyiceberg.merge_iceberg_table
    if getattr(merge, "in_one_commit", False):
        return

    def merge_iceberg_table(table, data, schema, load_table_name):
        if load_table_name not in lake.PARTITION_WIDTH:
            return merge(table=table, data=data, schema=schema, load_table_name=load_table_name)
        data = dlt_pyiceberg.ensure_iceberg_compatible_arrow_data(data)
        with table.update_schema() as update:
            update.union_by_name(data.schema)
        lake.replace_rows(table, data)
        _replaced.add(load_table_name)

    merge_iceberg_table.in_one_commit = True
    dlt_pyiceberg.merge_iceberg_table = merge_iceberg_table


def _stamp_rows_with_their_load() -> None:
    """`_dlt_load_id` on the rows of the tables that come as Arrow (job_info, trace, trace_usage, trace_text), as
    dlt gives it to mon_jdls_parsed's by itself (https://dlthub.com/docs/dlt-ecosystem/verified-sources/arrow-pandas,
    "add_dlt_load_id"). It is the id of the load that wrote the row as it stands, not the first one: the time that
    load began, in seconds since 1970, so also when the row reached the lake. NULL in rows of before."""
    dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True


# Any number, as long as nothing else on the landing database uses it.
_LOCK_KEY = 0x616C696365  # "alice"
# The history's own and the texts' own: they write other tables, so a load of them by hand need not wait
# for a nightly or a retention.
EVENTS_LOCK_KEY = _LOCK_KEY + 1
TEXTS_LOCK_KEY = _LOCK_KEY + 2


@contextlib.contextmanager
def exclusive_run(pg_url: str, key: int = _LOCK_KEY, busy: str = "another nightly or retention is running"):
    """One nightly or retention at a time, also when one is started by hand: two
    nightlies would both insert a new job into the lake, which has no unique
    key, and retention would then hold it back as ambiguous for ever.

    A PostgreSQL session lock, so it ends with the process, however it ends. The
    keepalives are for a node that disappears: without them the server would
    keep the dead session, and the lock, for two hours. (After a failover the
    new primary knows nothing of the lock. The run that held it has lost its
    connections, too.)"""
    import psycopg2

    keepalives = "-c tcp_keepalives_idle=60 -c tcp_keepalives_interval=15 -c tcp_keepalives_count=4"
    with contextlib.closing(psycopg2.connect(pg_url, options=keepalives)) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
            if not cur.fetchone()[0]:
                raise SystemExit(f"alice-ingest: {busy} on this landing database")
        yield


def run_nightly(env: Mapping[str, str] | None = None) -> int:
    env = env if env is not None else os.environ
    _check_required_env(env)
    configure_dlt(env)
    _load_job_tables_in_one_commit()
    _stamp_rows_with_their_load()
    with exclusive_run(env["PG_URL"]):
        _done_kept.clear()
        code = _load_all_tables(env)
        print(done_kept_line(len(_done_kept)))
        runs.add("job_info", "done_kept", len(_done_kept))
        return code


def run_events(env: Mapping[str, str] | None = None) -> int:
    """The tables of events (events.py), in a step of their own after the jobs' tables."""
    env = env if env is not None else os.environ
    _check_required_env(env)
    from alice_ingest import events  # it imports from here

    with exclusive_run(env["PG_URL"], EVENTS_LOCK_KEY, "another run of the history is going on"):
        return events.load_all(env)


def run_texts(env: Mapping[str, str] | None = None) -> int:
    """`trace_text` (texts.py), in a step of its own after the history's: it is the largest table, and anybody
    on the Grid writes into it. Loaded by a pipeline of dlt's of its own, so that its position and schema are
    apart from the nightly's in the same dataset: dlt keeps the position by the pipeline's name, and the
    schema by the schema's, which for a resource run by itself is that name too."""
    env = env if env is not None else os.environ
    _check_required_env(env)
    configure_dlt(env)
    # dlt keeps each slice's loaded files until the run ends: of 10 GB of texts 1.1 GB, and the step's disk is
    # 5 Gi. What the check of the merge reads of them, dlt has gathered before it removes them.
    dlt.config["load.delete_completed_jobs"] = True
    _load_job_tables_in_one_commit()
    _stamp_rows_with_their_load()
    from alice_ingest import texts  # it imports from here

    with exclusive_run(env["PG_URL"], TEXTS_LOCK_KEY, "another load of the texts is going on"):
        pipeline = dlt.pipeline(
            pipeline_name="alice_ingest_texts", destination="filesystem", dataset_name=DATASET_NAME,
            **tracing.dlt_hooks(),
        )
        _load_if_there(pipeline, TEXT_TABLE, texts.build_source, env["PG_URL"], env)
    return 0


def _load_if_there(pipeline, table: str, build, pg_url: str, env: Mapping[str, str]) -> None:
    """One of the tables that `landing` can be without."""
    import psycopg2

    with contextlib.closing(psycopg2.connect(pg_url)) as conn:
        there = has_table(conn, table)
    if there:
        _load_table(pipeline, build, pg_url, env)
    else:
        print(f"{table}: landing has no such table (yet), nothing to load")


def _load_all_tables(env: Mapping[str, str]) -> int:
    pg_url = env["PG_URL"]

    pipeline = dlt.pipeline(
        pipeline_name="alice_ingest_nightly",
        destination="filesystem",
        dataset_name=DATASET_NAME,
        **tracing.dlt_hooks(),
    )

    # Refuses a mon_jdls without `seq`, before anything is loaded.
    build_mon_jdls_resource(pg_url, env)
    with tracing.span("restore"):  # the state and schema, taken back from the lake
        _let_site_be_unknown(pipeline)

    for build in (build_job_info_source, build_trace_source, build_mon_jdls_resource):
        _load_table(pipeline, build, pg_url, env)
    # Asked only now: the three take long, and a table that appears meanwhile has to be in
    # the lake tonight, or the check that follows finds rows in landing that the lake lacks.
    _load_if_there(pipeline, USAGE_TABLE, build_trace_usage_source, pg_url, env)
    with tracing.span("remove old load records"):
        _remove_old_load_records(pipeline)
    return 0


def _let_site_be_unknown(pipeline) -> None:
    """For a lake from before 27 December 2026. dlt keeps a schema of its own beside the tables, copied
    from a `job_info.site` that was NOT NULL, and under `data_type: freeze` it takes the hint of
    `build_job_info_source` for a change of type: every load would fail, with or without such a job.
    The Iceberg table itself follows by `union_by_name`."""
    pipeline.sync_destination()
    if pipeline.default_schema_name is None:
        return  # a new lake: the hint is enough
    schema = pipeline.default_schema
    site = schema.tables.get("job_info", {}).get("columns", {}).get("site")
    if site is not None and not site.get("nullable", True):
        site["nullable"] = True
        pipeline.schemas.save_schema(schema)


def _remove_old_load_records(pipeline) -> None:
    """dlt writes one small object into `_dlt_loads` for every slice, reads none
    of them and removes none, thousands a year in a bucket that should not have
    more than 50,000 objects."""
    with pipeline.destination_client() as client:
        oldest = (_now() - timedelta(days=LOAD_RECORDS_DAYS)).timestamp()
        for path in client.list_table_files(client.schema.loads_table_name):
            # <schema>__<load id>.jsonl; the load id is the time it began.
            if float(path.rsplit("__", 1)[1].removesuffix(".jsonl")) < oldest:
                client.fs_client.rm_file(path)


def _check_the_merge_was_ours(info) -> None:
    """`_load_job_tables_in_one_commit` replaces a function of dlt's by its name. Should dlt
    call another one day, the load would go on with dlt's own: slow, and without an error."""
    loaded = {job.job_file_info.table_name for package in info.load_packages for job in package.jobs["completed_jobs"]}
    if missed := sorted((loaded & lake.PARTITION_WIDTH.keys()) - _replaced):
        raise RuntimeError(f"alice-ingest: dlt has loaded {', '.join(missed)} without lake.replace_rows")


def _load_table(pipeline, build, pg_url: str, env: Mapping[str, str]) -> None:
    """One pass, or two: what a killed run has left, then this one's own."""
    table = getattr(build, "lake_table", build.__name__)
    with tracing.span(table, table=table):
        first = True
        while True:
            through, first = _Pass(first), False
            while not through.done:
                _replaced.clear()
                with tracing.portion("slice", table=table):
                    # dlt looks the landing table up; the texts' resource (texts.py) asks nothing when it is made
                    asks = {"peer": None} if table == TEXT_TABLE else {}
                    with tracing.span("build", table="mon_jdls" if table == "mon_jdls_parsed" else table, **asks):
                        source = build(pg_url, env, through)
                    info = pipeline.run(source)
                    print(info)
                    _check_the_merge_was_ours(info)
                    through.loaded()
                runs.add(_lake_name(through.table), "slices", 1)
            if not through.resumed:
                return


build_job_info_source.lake_table = "job_info"
build_trace_source.lake_table = "trace"
build_mon_jdls_resource.lake_table = "mon_jdls_parsed"
build_trace_usage_source.lake_table = USAGE_TABLE


def run_sitesonar(env: Mapping[str, str] | None = None, limit: int | None = None) -> int:
    env = env if env is not None else os.environ
    try:
        from alice_ingest.sitesonar import run as _run
    except ModuleNotFoundError:
        print(
            "alice-ingest run-sitesonar: not implemented yet "
            "(lands in Plan 2 Task 4, ingest/src/alice_ingest/sitesonar.py)",
            file=sys.stderr,
        )
        return 1
    return _run(env, limit=limit)


def run_retention(env: Mapping[str, str] | None = None) -> int:
    env = env if env is not None else os.environ
    try:
        from alice_ingest.retention import run as _run
    except ModuleNotFoundError:
        print(
            "alice-ingest run-retention: not implemented yet "
            "(lands in Plan 2 Task 4, ingest/src/alice_ingest/retention.py); "
            f"RETENTION_DAYS={env.get('RETENTION_DAYS', DEFAULT_RETENTION_DAYS)}",
            file=sys.stderr,
        )
        return 1
    return _run(env)


def run_maintenance(env: Mapping[str, str] | None = None) -> int:
    env = env if env is not None else os.environ
    try:
        from alice_ingest.maintenance import run as _run
    except ModuleNotFoundError:
        print(
            "alice-ingest run-maintenance: not implemented yet "
            "(lands in Plan 2 Task 5, ingest/src/alice_ingest/maintenance.py)",
            file=sys.stderr,
        )
        return 1
    return _run(env)


def run_apply_views(env: Mapping[str, str] | None = None, strict: bool = False) -> int:
    """`strict=True` (CLI: `alice-ingest apply-views --strict`) is forwarded
    to `views.run()`'s drift-detection gate (views.py's module docstring,
    "Drift detection" -- Plan 4's cutover runs `apply-views --strict`)."""
    env = env if env is not None else os.environ
    try:
        from alice_ingest.views import run as _run
    except ModuleNotFoundError:
        print(
            "alice-ingest apply-views: not implemented yet "
            "(lands in Plan 3 Task 2, ingest/src/alice_ingest/views.py)",
            file=sys.stderr,
        )
        return 1
    return _run(env, strict=strict)


def run_trino_maintenance_command(env: Mapping[str, str] | None = None) -> int:
    """`run-trino-maintenance`: the weekly ingest-maintenance CronWorkflow's
    second DAG step (Plan 3 Task 3), after the existing pyiceberg
    `run-maintenance` step -- Trino `OPTIMIZE`/`expire_snapshots`/
    `remove_orphan_files` per `alice.*` table (alice_ingest.maintenance's
    module docstring)."""
    env = env if env is not None else os.environ
    try:
        from alice_ingest.maintenance import run_trino as _run
    except ModuleNotFoundError:
        print(
            "alice-ingest run-trino-maintenance: not implemented yet "
            "(lands in Plan 3 Task 3, ingest/src/alice_ingest/maintenance.py)",
            file=sys.stderr,
        )
        return 1
    return _run(env)


def run_check_freshness(env: Mapping[str, str] | None = None) -> int:
    """`check-freshness`: the ingest-nightly step that runs beside
    `run-retention` -- is the data young and complete (alice_ingest.maintenance's
    module docstring, "Data-layer freshness gate", and completeness.py)."""
    env = env if env is not None else os.environ
    try:
        from alice_ingest.maintenance import run_freshness_check as _run
    except ModuleNotFoundError:
        print(
            "alice-ingest check-freshness: not implemented yet "
            "(lands in Plan 3 Task 3, ingest/src/alice_ingest/maintenance.py)",
            file=sys.stderr,
        )
        return 1
    return _run(env)


_COMMANDS = {
    "run-nightly": run_nightly,
    "run-events": run_events,
    "run-texts": run_texts,
    "run-sitesonar": run_sitesonar,
    "run-retention": run_retention,
    "run-maintenance": run_maintenance,
    "apply-views": run_apply_views,
    "run-trino-maintenance": run_trino_maintenance_command,
    "check-freshness": run_check_freshness,
}


def name_connections(env: MutableMapping[str, str], step: str, trace: str | None) -> None:
    """`application_name` of what a step with a trace opens on `landing`, so that pg_stat_activity and the server's log
    say which step of which trace: `alice-ingest/<step>:<trace id>`. Put into the address, where psycopg2, SQLAlchemy
    and connectorx all read it. No space: on its way the address is written anew (`_with_work_mem`, dlt), and a space
    would arrive as `+`.

    Of the address only the query is touched, as text, and everything else stays byte for byte: written anew by
    SQLAlchemy, a space in an option came out as `+`, and an `@` in one could make another host of an address without
    a user. Without a trace nothing is touched, and what is no postgresql:// address stays as it is."""
    url = env.get("PG_URL", "")
    if not trace or not url.startswith(("postgresql://", "postgres://")):
        return
    name = f"{f'alice-ingest/{step}'[:62 - len(trace)]}:{trace}"  # cut at 63 bytes: the step gives way, never the id
    query = tracing.query_at(url)
    head, parts = (url, []) if query < 0 else (url[:query], url[query + 1 :].split("&"))
    parts = [part for part in parts if part and not part.startswith("application_name=")]
    env["PG_URL"] = f"{head}?{'&'.join([*parts, 'application_name=' + quote(name, safe='')])}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="alice-ingest")
    parser.add_argument("command", choices=sorted(_COMMANDS))
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help=(
            "run-sitesonar only: cap fetching to the N most-recent "
            "site-sonar .out.xz files (Plan 2 Task 4's bounded e2e probe: "
            "`alice-ingest run-sitesonar --limit 1`). Ignored by other commands."
        ),
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help=(
            "apply-views only: exit 2 if live jdl__ columns with no contract "
            "mapping are found (drift -- views.py's module docstring, "
            "'Drift detection') instead of only warning. Ignored by other "
            "commands. Plan 4's cutover gate: `apply-views --strict`."
        ),
    )
    args = parser.parse_args(argv)
    # The step's trace (tracing.py) and its row in the logbook (runs.py), whatever becomes of the step. The trace
    # first: the row has its id from the start, so that of a killed step, too, the spans can be found.
    tracing.begin(args.command, os.environ)
    try:
        name_connections(os.environ, args.command, tracing.trace_id())  # before the first connection, the logbook's
        with runs.book(args.command, os.environ, trace_id=tracing.trace_id()) as book:
            raised = None
            try:
                book.code = _run_command(args)
            except BaseException as exc:
                raised = exc
                raise
            finally:  # in the book: it notes the spans that were not sent
                ended = runs.how_it_ended(book.code, raised)
                tracing.end(ended["exit_code"], ended["error"])
    except BaseException as exc:  # raised before the step began, too: the streams go back (nothing, where ended)
        ended = runs.how_it_ended(None, exc)
        tracing.end(ended["exit_code"], ended["error"])
        raise
    return book.code


def _run_command(args: argparse.Namespace) -> int:
    if args.command == "run-sitesonar":
        return run_sitesonar(limit=args.limit)
    if args.command == "apply-views":
        return run_apply_views(strict=args.strict)
    return _COMMANDS[args.command]()


if __name__ == "__main__":
    sys.exit(main())
