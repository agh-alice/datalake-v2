"""Tables of events: many rows to a job or none, added and never changed. The
other tables have one row a job, read by transaction and replaced by job_id
(pipeline.py); neither fits these.

The lake is cut by the day (UTC) of the column `landing` cuts by, and drops whole
days of. Each night the number of rows of each of `landing`'s days, and a sum
over it, are compared with the lake's, and the days that differ are replaced as a
whole, each in one commit. A run that is killed, a second run, rows that come
late and a failover all end the same, without a position to keep.

Where the lake has rows of a day that `landing` lacks, by their key, they stay:
after a failover `landing` can have lost rows, and gets new ones of the same day
later. The lake only ever grows.

The sum is over `seq` and `job_id`. `seq` alone would do if a number were never
given twice; `landing` commits without waiting for the disk, and after a crash
or a failover a sequence can give one again (PostgreSQL, "Sequence Manipulation
Functions").
"""

from __future__ import annotations

import contextlib
import itertools
import logging
import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Iterator, Mapping

from alice_ingest import lake
from alice_ingest.pipeline import DATASET_NAME, has_table

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Events:
    name: str
    #: the column whose day (UTC) a row belongs to
    day_column: str
    #: what tells one row from another
    key: tuple[str, ...]
    #: whole numbers summed over a day, beside the number of its rows
    checksum: tuple[str, ...]


TABLES = (Events("job_status_changes", "status_time", ("job_id", "status_time", "status_id"), ("seq", "job_id")),)

# A day is read from `landing` an hour at a time, and written in files of about this
# many rows: today's days have 2.4 million, a peak one five times that.
PORTION = timedelta(hours=1)
FILE_ROWS = 1_000_000


def _span(day: date) -> tuple[datetime, datetime]:
    start = datetime.combine(day, time(), timezone.utc)
    return start, start + timedelta(days=1)


def _of_day(events: Events, day: date):
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

    start, end = _span(day)
    return And(GreaterThanOrEqual(events.day_column, start.isoformat()), LessThan(events.day_column, end.isoformat()))


def landing_days(conn, events: Events) -> dict[date, tuple[int, int]]:
    """{day: (rows, sum)} of what `landing` has. `conn`: psycopg2."""
    total = " + ".join(events.checksum) or "0"
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT CAST(\"{events.day_column}\" AT TIME ZONE 'UTC' AS date), count(*), CAST(sum({total}) AS bigint) "
            f"FROM {events.name} GROUP BY 1 ORDER BY 1"
        )
        return {day: (rows, total) for day, rows, total in cur.fetchall()}


def lake_day(table, events: Events, day: date) -> tuple[int, int]:
    """(rows, sum) of the lake's day; (0, 0) without a table."""
    import pyarrow.compute as pc

    if table is None:
        return 0, 0
    scan = table.scan(row_filter=_of_day(events, day), selected_fields=events.checksum or (events.day_column,))
    rows = scan.to_arrow()
    return rows.num_rows, sum(pc.sum(rows[name]).as_py() or 0 for name in events.checksum)


def _read_landing(pg_url: str, events: Events, start: datetime, end: datetime):
    """The rows of `[start, end)` as one Arrow table."""
    import connectorx

    column = f'"{events.day_column}"'  # quoted: a day column can be called as a word of SQL is (`at`)
    query = f"SELECT * FROM {events.name} WHERE {column} >= '{start.isoformat()}' AND {column} < '{end.isoformat()}'"
    return connectorx.read_sql(pg_url, query, return_type="arrow", protocol="binary")


def _portions(pg_url: str, events: Events, day: date) -> Iterator:
    """`landing`'s rows of a day, in Arrow tables of about FILE_ROWS."""
    import pyarrow as pa

    at, end = _span(day)
    held: list = []
    while at < end:
        rows = _read_landing(pg_url, events, at, at + PORTION)
        at += PORTION
        if rows.num_rows:
            held.append(rows)
        if held and (at >= end or sum(part.num_rows for part in held) >= FILE_ROWS):
            yield pa.concat_tables(held)
            held = []
    if held:
        yield pa.concat_tables(held)


def _create(catalog, events: Events, schema):
    from pyiceberg.transforms import DayTransform

    name = f"{DATASET_NAME}.{events.name}"
    catalog.create_namespace_if_not_exists(DATASET_NAME)
    properties = {"commit.manifest-merge.enabled": "true"}
    with catalog.create_table_transaction(name, schema=schema, properties=properties) as transaction:
        with transaction.update_spec() as spec:
            spec.add_field(events.day_column, DayTransform(), f"{events.day_column}_day")
    return catalog.load_table(name)


def _replace_day(catalog, table, events: Events, day: date, pg_url: str):
    """One commit: the lake's day is now `landing`'s rows, and those of its own that
    `landing` lacks. Returns (the table, rows from landing, rows kept)."""
    import pyarrow as pa

    commit, numbers = uuid.uuid4(), itertools.count()
    new_files, keys, rows, kept = [], [], 0, 0
    old = list(table.scan(row_filter=_of_day(events, day)).plan_files()) if table is not None else []
    for part in _portions(pg_url, events, day):
        if table is None:
            table = _create(catalog, events, part.schema)
        if set(part.schema.names) - set(table.schema().column_names):  # a column that came later
            with table.update_schema() as update:
                update.union_by_name(part.schema)
        keys.append(part.select(list(events.key)))
        rows += part.num_rows
        new_files += lake._write_files(table, None, part, commit, numbers)
    if not keys:
        return table, 0, 0  # dropped since it was counted: the lake keeps what it has

    theirs = pa.concat_tables(keys)
    for task in old:
        mine = lake.read_file(table, task, events.key).select(list(events.key))
        lacking = mine.join(theirs.cast(mine.schema), keys=list(events.key), join_type="left anti")
        if lacking.num_rows:  # rare: the whole file is read for them
            stay = lake.read_file(table, task).join(lacking, keys=list(events.key), join_type="left semi")
            kept += stay.num_rows
            new_files += lake._write_files(table, None, stay, commit, numbers)
    lake.swap_files(table, [task.file for task in old], new_files)
    return table, rows, kept


def _load(env: Mapping[str, str], events: Events) -> None:
    import psycopg2

    from alice_ingest import retention

    pg_url = env["PG_URL"]
    with contextlib.closing(psycopg2.connect(pg_url)) as conn:
        if not has_table(conn, events.name):
            print(f"EVENTS table={events.name}: landing has no such table (yet)")
            return
        found = landing_days(conn, events)
    catalog = retention.load_iceberg_catalog(env)
    table = lake.open_table(catalog, f"{DATASET_NAME}.{events.name}")
    replaced = 0
    for day, theirs in found.items():
        if lake_day(table, events, day) != theirs:
            table, rows, kept = _replace_day(catalog, table, events, day, pg_url)
            print(f"EVENTS table={events.name} day={day} rows={rows} kept_from_lake={kept}")
            replaced += 1
    print(f"EVENTS table={events.name} days_in_landing={len(found)} days_replaced={replaced}")


def load_all(env: Mapping[str, str]) -> None:
    """After the jobs' tables. A fault here is a line in the log and the check's
    business (`check-freshness`), not a failed night: retention, the check and
    the views come after the load."""
    for events in TABLES:
        try:
            _load(env, events)
        except Exception as exc:  # whatever it is: it is said, and the night goes on
            logger.exception("EVENTS table=%s", events.name)
            print(f"EVENTS table={events.name} FAILED: {type(exc).__name__}: {str(exc)[:500]}")
