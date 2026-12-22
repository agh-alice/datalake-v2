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
None of the three tables has a column that says when a row was written:

  - `job_info.last_update` moves with every monitoring event, but NOT when the
    collector fills in `status`, `job_submit_timestamp` and the two flags, from
    15 minutes to a day later. A cursor on it never saw the final status.
  - `trace` rows are inserted up to a day after the job's last event, carrying
    the source's own `laststatuschangetimestamp`, which may be older than ones
    already read, or NULL.
  - `mon_jdls` has no timestamp, and JDLs do not arrive in `job_id` order.

PostgreSQL itself does record it. Every inserted or updated row version carries
the transaction that wrote it (`xmin`), and transaction ids only go up. So a
nightly notes the oldest transaction still running when it starts, and the next
one reads every row version from that transaction on. That holds whatever the
collector's rules are or become, and an unchanged row is not read again (except
for the two small overlaps below). Re-reading the last two days by
`last_update` instead would also work, but triples the JDL leg, which already
takes hours.

The position is kept per table, in dlt's state, which is stored in the lake
only after that table's load has completed. A run that fails or is killed
changes nothing, and the next one starts from the same place.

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
  - Whatever is missed all the same stays in PostgreSQL: retention compares
    contents before it deletes. Rows it has refused for REREAD_GRACE_DAYS are
    read again by every nightly, so a miss repairs itself.

A crash or a failover can also leave PostgreSQL BEHIND the lake:
`lake_status_stands`, `_keep_what_the_lake_knows`.
"""

from __future__ import annotations

import argparse
import contextlib
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Mapping

import dlt
import sqlalchemy as sa
from dlt.sources.sql_database import sql_database, sql_table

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

# JAliEn's own list: alien.taskQueue.JobStatus.finalStates(), the range DONE to
# KILLED of that enum (read in its source at commit a28e0251, 2026-04-29).
# ZOMBIE is not in it.
FINAL_STATUSES = frozenset(
    "DONE DONE_WARN ERROR_A ERROR_I ERROR_E ERROR_IB ERROR_S ERROR_SV ERROR_V ERROR_VN ERROR_VT ERROR_EW "
    "ERROR_W ERROR_SPLT ERROR_VER FAULTY INCORRECT EXPIRED KILLED".split()
)


def lake_status_stands(status, last_update, lake_status, lake_last_update) -> bool:
    """Whether the lake's status of a job is worth more than PostgreSQL's, which
    is not always the last word: after a crash or a failover it can have an
    older version of a row that the lake has already loaded, and a job whose
    rows retention has deleted starts again with an empty one.

    - PostgreSQL has none.
    - The lake has DONE. The collector asks about a job until it is DONE, and
      never again. So whatever else PostgreSQL says, it is not news.
    - The lake has another final status, PostgreSQL one that is not final, and no
      later event. A job that really runs again sends events.
    """
    if status is None or lake_status == "DONE":
        return True
    if lake_status not in FINAL_STATUSES or status in FINAL_STATUSES:
        return False
    return last_update is None or (lake_last_update is not None and last_update <= lake_last_update)


def _now() -> datetime:
    """Seam for tests to move the clock, same as maintenance.py's."""
    return datetime.now(timezone.utc)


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
    return {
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
    return (
        f"age({table}.xmin) BETWEEN 0 AND "
        f"CAST(CAST(pg_snapshot_xmax(pg_current_snapshot()) AS text) AS bigint) - ({xid})"
    )


def _job_active_since(table: str, moment: datetime) -> str:
    """SQL condition: the row's job has had an event at or after `moment`."""
    return (
        f"EXISTS (SELECT 1 FROM job_info j WHERE j.job_id = {table}.job_id "
        f"AND (j.last_update IS NULL OR j.last_update >= TIMESTAMP '{moment.isoformat(sep=' ')}'))"
    )


def _rows_to_read(table: str, position: Mapping | None, current, env: Mapping[str, str]) -> str | None:
    """SQL condition for the rows this nightly has to read (module docstring);
    None for all of them."""
    if position is None:
        return None
    if position["system"] != current.system:
        logger.warning("%s: this is not the database of the last load, reading the whole table", table)
        return None

    conditions = []
    distance = current.next - position["xid"]
    # age() is a 32-bit distance: beyond that it says nothing any more.
    if comparable := 0 <= distance < 2**31 - XID_SAFETY_MARGIN:
        conditions.append(_written_since(table, position["xid"] - XID_SAFETY_MARGIN))
    if not comparable or position["timeline"] != current.timeline:
        since = datetime.fromisoformat(position["at"]) - timedelta(days=CATCH_UP_DAYS)
        logger.warning(
            "%s: transaction ids do not tell what was written since the last load (failover, restore or "
            "a very long pause; timeline %s, now %s), reading every job active since %s again",
            table,
            position["timeline"],
            current.timeline,
            since,
        )
        conditions.append(_job_active_since(table, since))

    # What retention keeps refusing, or cannot date because its job is gone.
    retention_days = int(env.get("RETENTION_DAYS", DEFAULT_RETENTION_DAYS))
    overdue = _now().replace(tzinfo=None) - timedelta(days=retention_days + REREAD_GRACE_DAYS)
    conditions.append(f"NOT {_job_active_since(table, overdue)}")
    if since := _reread_since(env):
        conditions.append(_job_active_since(table, since))
    return " OR ".join(conditions)


def _changed_rows(env: Mapping[str, str], shape=lambda query, table: query):
    """dlt `query_adapter_callback`: select what a nightly has to read (module
    docstring) and note the position for the next one. `shape` is the table's
    own adjustment of the query."""

    def adapt(query, table, incremental, engine):
        at = _now().replace(tzinfo=None)
        with engine.connect() as conn:
            # Before the rows are read, so whatever is written meanwhile is
            # read twice rather than never.
            current = conn.execute(_POSITION_SQL).one()
        state = dlt.current.resource_state()
        wanted = _rows_to_read(table.name, state.get("landing_position"), current, env)
        if wanted is not None:
            query = query.where(sa.text(f"({wanted})"))
        state["landing_position"] = {
            "system": current.system,
            "timeline": current.timeline,
            "xid": current.oldest_running,
            "at": at.isoformat(),
        }
        return shape(query, table)

    return adapt


def _keep_what_the_lake_knows(env: Mapping[str, str]):
    """Map over job_info batches: PostgreSQL's row is not always the last word
    (`lake_status_stands`). Three things only ever move forward in the lake:

    - the status, by the rule of that function;
    - `last_update`, which never goes back;
    - what the collector has fetched: the submit time and the two flags stay
      when PostgreSQL's row does not have them (yet).
    """
    empty = {"job_submit_timestamp": None, "jdl_set": False, "trace_set": False}

    def fill(batch):
        import pyarrow as pa

        from alice_ingest import retention

        lake = retention.open_lake_table(retention.load_iceberg_catalog(env), f"{DATASET_NAME}.job_info")
        if lake is None or not batch.num_rows:
            return batch
        columns = {name: batch.column(name).to_pylist() for name in ("job_id", "status", "last_update", *empty)}
        rows = range(batch.num_rows)

        # The lake cannot know more about a job that is DONE, complete, and has
        # had an event later than any in the lake: most jobs of a night.
        latest = retention.upper_bound(lake, "last_update")
        doubtful = [
            i
            for i in rows
            if columns["status"][i] != "DONE"
            or any(columns[name][i] in (None, blank) for name, blank in empty.items())
            or latest is None
            or columns["last_update"][i] is None
            or columns["last_update"][i] <= latest
        ]
        known = {
            row["job_id"]: row
            for row in retention.read_lake_rows(lake, [columns["job_id"][i] for i in doubtful], tuple(columns))
        }
        for i in doubtful:
            row = known.get(columns["job_id"][i])
            if row is None:
                continue
            ours, theirs = columns["last_update"][i], row["last_update"]
            if lake_status_stands(columns["status"][i], ours, row["status"], theirs):
                columns["status"][i] = row["status"]
            if theirs is not None and (ours is None or ours < theirs):
                columns["last_update"][i] = theirs
            for name, blank in empty.items():
                if row[name] is not None and columns[name][i] in (None, blank):
                    columns[name][i] = row[name]
        for name in ("status", "last_update", *empty):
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


_UPSERT_HINTS = dict(
    primary_key="job_id",
    write_disposition={"disposition": "merge", "strategy": "upsert"},
    schema_contract={"columns": "evolve", "data_type": "freeze"},
    table_format="iceberg",
)


def build_job_info_source(pg_url: str, env: Mapping[str, str] | None = None):
    """job_info: connectorx backend (fast, columnar)."""
    env = env if env is not None else os.environ
    source = sql_database(
        credentials=pg_url,
        backend="connectorx",
        chunk_size=100_000,
        query_adapter_callback=_changed_rows(env),
    ).with_resources("job_info")
    source.job_info.add_map(_keep_what_the_lake_knows(env))
    source.job_info.apply_hints(**_UPSERT_HINTS)
    return source


def build_trace_source(pg_url: str, env: Mapping[str, str] | None = None):
    """trace: connectorx backend. All 18 columns as production has them; there
    is no `last_update` among them (research/2026-07-12_ml-consumer-data-
    contract.md, "Production schema ground truth")."""
    env = env if env is not None else os.environ
    source = sql_database(
        credentials=pg_url,
        backend="connectorx",
        chunk_size=100_000,
        query_adapter_callback=_changed_rows(env, _storable_numbers),
    ).with_resources("trace")
    source.trace.apply_hints(**_UPSERT_HINTS)
    return source


def build_mon_jdls_resource(pg_url: str, env: Mapping[str, str] | None = None):
    """mon_jdls -> mon_jdls_parsed: MUST use the sqlalchemy backend.

    add_map(parse_jdl) requires row dicts; connectorx/pyarrow backends yield
    pyarrow.Table items and silently skip per-row maps (verified 2026-07-12,
    research doc).

    `max_table_nesting = 1` (final-review N3, controller decision): without
    it, dlt spins JDL list fields (e.g. `Packages`) off into a CHILD TABLE
    (`mon_jdls_parsed__jdl__packages`, one row per list item) instead of
    landing them as a VALUE column on `mon_jdls_parsed` -- the ML
    consumer's data contract expects Packages as a column. Verified
    empirically against the pinned dlt 1.28.2 (ingest/tests/test_pipeline.py,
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
    env = env if env is not None else os.environ
    resource = sql_table(
        credentials=pg_url,
        table="mon_jdls",
        backend="sqlalchemy",
        chunk_size=20_000,
        table_adapter_callback=_hide_seq,
        query_adapter_callback=_changed_rows(env, _last_copy_per_job),
    )
    resource.add_map(parse_jdl)
    resource.apply_hints(
        **_UPSERT_HINTS,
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


def _allow_updates_after_new_columns() -> None:
    """Work around pyiceberg (0.11.1; the code is the same in 0.12.0), whose
    `Table.upsert` can only update existing rows when the batch has exactly the
    columns, in the same order, of the table as of its last SNAPSHOT. JDLs bring
    new fields all the time, and then that does not hold:

      - dlt adds the new column to the table first, so the batch has a column
        that the last snapshot has not;
      - after a nightly that died in between, the lake has a column dlt does not
        know, or knows in another place.

    Either way the first batch that meets an existing row fails ("Target
    schema's field names are not matching"), on that night and every later one.
    So: commit the new columns with an empty append, and line the batch up with
    the table. dlt has no hook for it, so this wraps the function that its load
    job calls.
    """
    from dlt.common.libs import pyiceberg as dlt_pyiceberg

    merge = dlt_pyiceberg.merge_iceberg_table
    if getattr(merge, "lines_up_columns", False):
        return

    def merge_iceberg_table(table, data, schema, load_table_name):
        import pyarrow as pa

        with table.update_schema() as update:
            update.union_by_name(dlt_pyiceberg.ensure_iceberg_compatible_arrow_schema(data.schema))
        columns = table.schema().as_arrow()
        snapshot = table.current_snapshot()
        if snapshot is not None and snapshot.schema_id != table.schema().schema_id:
            table.append(columns.empty_table())
        fields = {field.name: field for field in data.schema}
        data = pa.table(
            [data[f.name] if f.name in fields else pa.nulls(len(data), f.type) for f in columns],
            schema=pa.schema([fields.get(f.name, f) for f in columns]),
        )
        merge(table=table, data=data, schema=schema, load_table_name=load_table_name)

    merge_iceberg_table.lines_up_columns = True
    dlt_pyiceberg.merge_iceberg_table = merge_iceberg_table


# Any number, as long as nothing else on the landing database uses it.
_LOCK_KEY = 0x616C696365  # "alice"


@contextlib.contextmanager
def exclusive_run(pg_url: str):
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
            cur.execute("SELECT pg_try_advisory_lock(%s)", (_LOCK_KEY,))
            if not cur.fetchone()[0]:
                raise SystemExit("alice-ingest: another nightly or retention is running on this landing database")
        yield


def run_nightly(env: Mapping[str, str] | None = None) -> int:
    env = env if env is not None else os.environ
    _check_required_env(env)
    configure_dlt(env)
    _allow_updates_after_new_columns()
    with exclusive_run(env["PG_URL"]):
        return _load_all_tables(env)


def _load_all_tables(env: Mapping[str, str]) -> int:
    pg_url = env["PG_URL"]

    pipeline = dlt.pipeline(
        pipeline_name="alice_ingest_nightly",
        destination="filesystem",
        dataset_name=DATASET_NAME,
    )

    # Built first: it refuses a mon_jdls without `seq` before anything is loaded.
    mon_jdls_resource = build_mon_jdls_resource(pg_url, env)

    job_info_source = build_job_info_source(pg_url, env)
    load_info = pipeline.run(job_info_source)
    print(load_info)

    trace_source = build_trace_source(pg_url, env)
    load_info = pipeline.run(trace_source)
    print(load_info)

    load_info = pipeline.run(mon_jdls_resource)
    print(load_info)

    return 0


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
    """`check-freshness`: the nightly ingest-nightly CronWorkflow's third DAG
    step (Plan 3 Task 3), after `run-retention` -- the data-layer staleness
    gate completing design D11 (alice_ingest.maintenance's module docstring,
    "Data-layer freshness gate")."""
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
    "run-sitesonar": run_sitesonar,
    "run-retention": run_retention,
    "run-maintenance": run_maintenance,
    "apply-views": run_apply_views,
    "run-trino-maintenance": run_trino_maintenance_command,
    "check-freshness": run_check_freshness,
}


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
    if args.command == "run-sitesonar":
        return run_sitesonar(limit=args.limit)
    if args.command == "apply-views":
        return run_apply_views(strict=args.strict)
    return _COMMANDS[args.command]()


if __name__ == "__main__":
    sys.exit(main())
