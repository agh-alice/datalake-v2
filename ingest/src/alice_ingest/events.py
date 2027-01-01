"""Tables of events: rows that are added and never changed, many to a job or none. The
other tables have one row a job, read by transaction and replaced by job_id
(pipeline.py); neither fits these.

The lake is cut by the day (UTC) of one column, the one `landing` cuts by where it
drops whole days. Each night the number of rows of `landing`'s days, and a sum over
each, are compared with the lake's, and the days that differ are replaced as a
whole, each in one commit. A run that is killed, a second run, rows that come
late and a failover all end the same, without a position to keep.

The load is a step of its own in the nightly (`run-events`), after the jobs' tables:
a kill for memory or a hang here stops neither retention nor the views, and the
step is tried again.

Where the lake has rows of a day that `landing` lacks, by their key, they stay:
after a failover `landing` can have lost rows, and gets new ones of the same day
later. The lake only ever grows.

`landing` drops the old days of `job_status_changes`, so all it has are compared.
It drops none of `job_counts`, so only the days from two before the lake's newest
are: rows are added there up to an hour back, after a start or a gap.
`pipeline_runs`, the pipeline's own logbook (runs.py), is compared from seven days
before the lake's newest: a row is written again when its step ends, and a run by
hand can take days. No consumer needs it, so it is loaded after everything else,
and what goes wrong with it turns neither the step nor the night red.
`site_names` is no table of events: a few rows, corrected by hand, taken over whole.

The sum is over `seq`, `job_id` and `status_id` (of `job_counts`, over the second
each row was written: as many rows of a day can be other ones; of `pipeline_runs`,
over the seconds a step started and ended, 0 while it has not). `seq` alone would do if a number
were never given twice; `landing` commits without waiting for the disk, and after
a crash or a failover a sequence can give one again (PostgreSQL, "Sequence
Manipulation Functions").
"""

from __future__ import annotations

import contextlib
import itertools
import logging
import math
import uuid
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Iterator, Mapping

import sqlalchemy as sa

from alice_ingest import lake, runs, tracing
from alice_ingest.pipeline import DATASET_NAME, has_table
from alice_ingest.views import CATALOG, SOURCE_SCHEMA, TrinoQueryError, _is_missing_table

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Events:
    name: str
    #: the column whose day (UTC) a row belongs to
    day_column: str
    #: what tells one row from another
    key: tuple[str, ...]
    #: whole numbers summed over a day, beside the number of its rows
    checksum: tuple[str, ...] = ()
    #: times summed with them, as whole seconds since 1970
    seconds: tuple[str, ...] = ()
    #: the days before the lake's newest that are still compared; None: every day `landing` has
    back: int | None = None
    #: when a row was written, or written again: the check asks about what was written before the night began
    written: str = "written_at"
    #: a load or a check of it that fails is said, and turns nothing red
    never_red: bool = False


TABLES = (
    Events("job_status_changes", "status_time", ("job_id", "status_time", "status_id"), ("seq", "job_id", "status_id")),
    Events("job_counts", "at", ("at", "site"), seconds=("written_at",), back=2),
    Events(
        "pipeline_runs", "started_at", ("pod", "started_at"), seconds=("started_at", "ended_at"), back=7,
        written="coalesce(ended_at, started_at)", never_red=True,
    ),
)
#: taken over as a whole every night
WHOLE = ("site_names",)

# A day is read from `landing` in pieces, and written in files, of about this many
# rows: today's days have up to 3.6 million, a peak one several times that.
FILE_ROWS = 1_000_000


# Connections that give up on a server that is gone, so that the step ends and is tried
# again. Both libpq and connectorx's client know these names.
_BOUNDS = {"connect_timeout": "10", "keepalives": "1", "keepalives_idle": "30", "keepalives_interval": "10"}


def _bounded(pg_url: str) -> str:
    return sa.make_url(pg_url).update_query_dict(_BOUNDS).render_as_string(hide_password=False)


def _span(day: date) -> tuple[datetime, datetime]:
    start = datetime.combine(day, time(), timezone.utc)
    return start, start + timedelta(days=1)


def _of_day(events: Events, day: date):
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

    start, end = _span(day)
    return And(GreaterThanOrEqual(events.day_column, start.isoformat()), LessThan(events.day_column, end.isoformat()))


def _summed(events: Events, seconds_of) -> str:
    """What is summed over a row, in the words of whoever counts."""
    terms = [f'"{name}"' for name in events.checksum]
    # A time that is not there yet counts as 0, in every row by itself: the lake's sum skips it too.
    terms += [f"coalesce(CAST(floor({seconds_of(name)}) AS bigint), 0)" for name in events.seconds]
    return " + ".join(terms) or "0"


def _pg_seconds(name: str) -> str:
    return f'extract(epoch FROM "{name}")'


def _trino_seconds(name: str) -> str:
    return f'to_unixtime("{name}")'


def landing_days(conn, events: Events, since: date | None = None) -> dict[date, tuple[int, int]]:
    """{day: (rows, sum)} of what `landing` has, from `since` on. `conn`: psycopg2."""
    total = _summed(events, _pg_seconds)
    column = f'"{events.day_column}"'
    where = "" if since is None else f" WHERE {column} >= '{_span(since)[0].isoformat()}'"
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT CAST({column} AT TIME ZONE 'UTC' AS date), count(*), CAST(sum({total}) AS bigint) "
            f"FROM {events.name}{where} GROUP BY 1 ORDER BY 1"
        )
        return {day: (rows, total) for day, rows, total in cur.fetchall()}


def newest_day(table, up_to: date) -> date | None:
    """The lake's newest day that is not after `up_to`, from the list of its files: one
    row stamped ahead would otherwise carry the window off the days that grow."""
    last = (up_to - date(1970, 1, 1)).days
    days = [day for task in table.scan().plan_files() if (day := task.file.partition[0]) <= last]
    return date(1970, 1, 1) + timedelta(days=max(days)) if days else None


def lake_day(table, events: Events, day: date) -> tuple[int, int]:
    """(rows, sum) of the lake's day; (0, 0) without a table."""
    import pyarrow.compute as pc

    if table is None:
        return 0, 0
    summed = events.checksum + events.seconds
    if not summed:
        return table.scan(row_filter=_of_day(events, day)).count(), 0
    rows = table.scan(row_filter=_of_day(events, day), selected_fields=summed).to_arrow()
    columns = [rows[name] for name in events.checksum]
    columns += [pc.divide(rows[name].cast("int64"), 1_000_000) for name in events.seconds]  # microseconds there
    return rows.num_rows, sum(pc.sum(column).as_py() or 0 for column in columns)


def _read_landing(pg_url: str, events: Events, start: datetime, end: datetime):
    """The rows of `[start, end)` as one Arrow table."""
    import connectorx

    column = f'"{events.day_column}"'  # quoted: a day column can be called as a word of SQL is (`at`)
    query = f"SELECT * FROM {events.name} WHERE {column} >= '{start.isoformat()}' AND {column} < '{end.isoformat()}'"
    return connectorx.read_sql(pg_url, query, return_type="arrow", protocol="binary")


def _cut(day: date, rows: int) -> list[tuple[datetime, datetime]]:
    """The day in as many equal times as its `rows` ask for, FILE_ROWS each in the mean,
    and no more: there is no index on the time, so each piece reads the whole day."""
    start, end = _span(day)
    pieces = max(1, math.ceil(rows / FILE_ROWS))
    return list(itertools.pairwise(start + (end - start) * i / pieces for i in range(pieces + 1)))


def _portions(pg_url: str, events: Events, day: date, rows: int) -> Iterator:
    """`landing`'s rows of a day, in Arrow tables of about FILE_ROWS."""
    import pyarrow as pa

    end = _span(day)[1]
    held: list = []
    for at, until in _cut(day, rows):
        found = _read_landing(pg_url, events, at, until)
        if found.num_rows:
            held.append(found)
        if held and (until == end or sum(part.num_rows for part in held) >= FILE_ROWS):
            # A column can be added while the day is read: the earlier rows lack it.
            yield pa.concat_tables(held, promote_options="default")
            held = []


def _create(catalog, events: Events, schema):
    from pyiceberg.transforms import DayTransform

    name = f"{DATASET_NAME}.{events.name}"
    catalog.create_namespace_if_not_exists(DATASET_NAME)
    properties = {"commit.manifest-merge.enabled": "true"}
    with catalog.create_table_transaction(name, schema=schema, properties=properties) as transaction:
        with transaction.update_spec() as spec:
            spec.add_field(events.day_column, DayTransform(), f"{events.day_column}_day")
    return catalog.load_table(name)


def _snapshot_id(table) -> int | None:
    snapshot = table.current_snapshot() if table is not None else None
    return snapshot.snapshot_id if snapshot else None


def _replace_day(catalog, table, events: Events, day: date, count: int, pg_url: str):
    """One commit: the lake's day is now `landing`'s rows, and those of its own that
    `landing` lacks. `count`: the rows `landing` had when they were counted. Returns
    (the table, rows from landing, rows kept)."""
    import pyarrow as pa
    from pyiceberg.exceptions import CommitFailedException

    commit, numbers = uuid.uuid4(), itertools.count()
    number = (day - date(1970, 1, 1)).days  # the partition's value
    new_files, keys, rows, kept = [], [], 0, 0
    planned = _snapshot_id(table)
    old = list(table.scan(row_filter=_of_day(events, day)).plan_files()) if table is not None else []
    for part in tracing.timed_each("read landing", _portions(pg_url, events, day, count)):
        if table is None:
            table = _create(catalog, events, part.schema)
        if set(part.schema.names) - set(table.schema().column_names):  # a column that came later
            with table.update_schema() as update:
                update.union_by_name(part.schema)
        if old:
            keys.append(part.select(list(events.key)))
        rows += part.num_rows
        with tracing.timed("write files"):
            new_files += lake._write_files(table, number, part, commit, numbers)
    if not rows:
        return table, 0, 0  # dropped since it was counted: the lake keeps what it has
    if _snapshot_id(table) != planned:
        # A schema update reads the table anew, and the swap would then go on top of what
        # another writer has committed since: with nothing to remove, the day would double.
        raise CommitFailedException("somebody else has changed the table since it was read")

    theirs = pa.concat_tables(keys) if old else None
    for task in old:
        with tracing.timed("read old files"):
            mine = lake.read_file(table, task, events.key).select(list(events.key))
        lacking = mine.join(theirs.cast(mine.schema), keys=list(events.key), join_type="left anti")
        if lacking.num_rows:  # rare: the whole file is read for them
            with tracing.timed("read old files"):
                stay = lake.read_file(table, task).join(lacking, keys=list(events.key), join_type="left semi")
            kept += stay.num_rows
            with tracing.timed("write files"):
                new_files += lake._write_files(table, number, stay, commit, numbers)
    lake.swap_files(table, [task.file for task in old], new_files)
    return table, rows, kept


def _load(env: Mapping[str, str], events: Events) -> None:
    import psycopg2

    from alice_ingest import pipeline, retention

    pg_url = _bounded(env["PG_URL"])
    with contextlib.closing(psycopg2.connect(pg_url)) as conn:
        conn.autocommit = True  # or a transaction stays open while the lake is read
        if not has_table(conn, events.name):
            print(f"EVENTS table={events.name}: landing has no such table (yet)")
            return
        catalog = retention.load_iceberg_catalog(env)
        table = lake.open_table(catalog, f"{DATASET_NAME}.{events.name}")
        since = None
        today = pipeline._now().date()
        if events.back is not None and table is not None and (newest := newest_day(table, today)) is not None:
            since = newest - timedelta(days=events.back)
        with tracing.span("read landing", table=events.name):  # the days it has, and what each holds
            found = landing_days(conn, events, since)
    replaced = 0
    runs.put(events.name, "days_in_landing", len(found))
    runs.add(events.name, "days_replaced", 0)
    for day, theirs in found.items():
        with tracing.timed("compare days"):
            differs = lake_day(table, events, day) != theirs
        if differs:
            with tracing.portion("day", table=events.name, day=str(day)), tracing.phases(table=events.name):
                table, rows, kept = _replace_day(catalog, table, events, day, theirs[0], pg_url)
                tracing.wrote(rows=rows + kept)  # what the day's files now hold
            if rows:
                print(f"EVENTS table={events.name} day={day} rows={rows} kept_from_lake={kept}")
                replaced += 1
                for name, number in (("rows", rows), ("kept_from_lake", kept), ("days_replaced", 1)):
                    runs.add(events.name, name, number)
    print(f"EVENTS table={events.name} days_in_landing={len(found)} days_replaced={replaced}")


def _says_the_same(table, rows) -> bool:
    """Whether the lake's table already has these rows and no others."""
    names = rows.schema.names
    if set(table.schema().column_names) != set(names):
        return False
    held = table.scan().to_arrow().select(names).cast(rows.schema)
    order = [(name, "ascending") for name in names]
    return held.sort_by(order).equals(rows.sort_by(order))


def _load_whole(env: Mapping[str, str], name: str) -> None:
    """The lake's table becomes `landing`'s, in one commit, when the two differ."""
    import connectorx
    import psycopg2

    from alice_ingest import retention

    pg_url = _bounded(env["PG_URL"])
    with contextlib.closing(psycopg2.connect(pg_url)) as conn:
        if not has_table(conn, name):
            print(f"EVENTS table={name}: landing has no such table (yet)")
            return
    with tracing.span("read landing", table=name):
        rows = connectorx.read_sql(pg_url, f"SELECT * FROM {name}", return_type="arrow", protocol="binary")
    if not rows.num_rows:  # as after a new beginning of the database: fewer rows are corrections, none are not
        print(f"EVENTS table={name}: landing has no rows, the lake keeps what it has")
        return
    catalog = retention.load_iceberg_catalog(env)
    catalog.create_namespace_if_not_exists(DATASET_NAME)
    table = catalog.create_table_if_not_exists(f"{DATASET_NAME}.{name}", schema=rows.schema)
    if set(rows.schema.names) - set(table.schema().column_names):
        with table.update_schema() as update:
            update.union_by_name(rows.schema)
    with tracing.span("read lake", table=name):
        same = _says_the_same(table, rows)
    if same:
        print(f"EVENTS table={name} rows={rows.num_rows} unchanged")
        return
    with tracing.span("write files", table=name):  # and one commit, to the catalogue
        table.overwrite(lake._plain(rows))
    runs.add(name, "rows", rows.num_rows)
    print(f"EVENTS table={name} rows={rows.num_rows}")


def _loads() -> list[tuple]:
    """(name, how, what, never_red) of everything the history's step loads, in order: the pipeline's own last, so
    that a load of it that hangs or kills the step costs no table of a consumer's."""
    loads = [(events.name, _load, events, events.never_red) for events in TABLES]
    loads += [(name, _load_whole, name, False) for name in WHOLE]
    return sorted(loads, key=lambda load: load[3])  # stable: otherwise in the order above


def load_all(env: Mapping[str, str]) -> int:
    """Every table is tried, and 1 comes back when one failed: the step is then red,
    and is tried again."""
    failed = 0
    for name, load, what, never_red in _loads():
        try:
            with tracing.span(name, table=name), tracing.phases(table=name):
                load(env, what)
        except Exception as exc:  # whatever it is: it is said, and the next table is tried
            logger.exception("EVENTS table=%s", name)
            print(f"EVENTS table={name} FAILED: {type(exc).__name__}: {str(exc)[:500]}")
            runs.add(name, "failed", 1)
            failed = failed if never_red else 1
    return failed


# --------------------------------------------------------------------------
# The check (`check-freshness`): through Trino, but what `landing` has is counted
# by its own PostgreSQL, so that no row crosses over for it.
# --------------------------------------------------------------------------


def _in_landing(sql: str) -> str:
    """Trino's pass-through: `sql` is PostgreSQL's, and runs there."""
    quoted = sql.replace("'", "''")
    return f"SELECT * FROM TABLE(landing.system.query(query => '{quoted}'))"


def _trino_time(moment: datetime) -> str:
    return f"TIMESTAMP '{moment:%Y-%m-%d %H:%M:%S.%f} UTC'"


def _landing_time(moment: datetime) -> str:
    return f"TIMESTAMP WITH TIME ZONE '{moment:%Y-%m-%d %H:%M:%S.%f}+00'"


def _day(value) -> date:
    return value if isinstance(value, date) else date.fromisoformat(value)


@dataclass(frozen=True)
class Checked:
    name: str
    days: int
    rows_landing: int
    rows_lake: int
    #: days of which the lake lacks rows: fewer of them, as many with another sum, or keys of landing's
    lacking: tuple[date, ...]
    #: (day, rows in landing, rows in the lake, keys of landing's that the lake lacks) where the lake has more
    more: tuple[tuple[date, int, int, int], ...] = ()

    def lines(self) -> list[str]:
        first = (
            f"EVENTS table={self.name} days={self.days} rows_landing={self.rows_landing} "
            f"rows_lake={self.rows_lake} days_lacking={len(self.lacking)}"
        )
        return [first] + [
            f"EVENTS table={self.name} day={day} rows_landing={ours} rows_lake={theirs} keys_lacking={keys}"
            for day, ours, theirs, keys in self.more
        ]


def there(events: Events) -> str:
    """One row where `landing` has the table."""
    return _in_landing(f"SELECT 1 AS there WHERE to_regclass('{events.name}') IS NOT NULL")


def ask(client, events: Events, before: datetime) -> Checked | None:
    """Every day of `landing`'s that is over, as far as it was written before `before`
    (naive UTC: what a night's load has to have seen), beside the lake's; with `back`,
    only so many days. None where `landing` does not have the table."""
    if not client.run(there(events)):
        return None
    before = before.replace(tzinfo=timezone.utc)
    running = _span(before.date())[0]
    column = f'"{events.day_column}"'
    lake_table = f"{CATALOG}.{SOURCE_SCHEMA}.{events.name}"
    day_of = f"CAST({column} AT TIME ZONE 'UTC' AS date)"
    first = None if events.back is None else running - timedelta(days=events.back)

    def over(as_time) -> str:
        """The condition on the day column: the days that are asked about."""
        since = "" if first is None else f" AND {column} >= {as_time(first)}"
        return f"{column} < {as_time(running)}{since}"

    summed = _summed(events, _pg_seconds)
    ours = client.run(
        _in_landing(
            f"SELECT {day_of} AS day, count(*) AS n, CAST(sum({summed}) AS bigint) AS total FROM {events.name} "
            f"WHERE {events.written} < {_landing_time(before)} AND {over(_landing_time)} GROUP BY 1"
        )
    )
    ours = {_day(day): (rows, total) for day, rows, total in ours}
    theirs = []
    if ours:
        since = _trino_time(_span(min(ours))[0])  # the history in the lake grows for good
        try:
            theirs = client.run(
                f"SELECT {day_of}, count(*), sum({_summed(events, _trino_seconds)}) FROM {lake_table} "
                f"WHERE {events.written} < {_trino_time(before)} "
                f"AND {over(_trino_time)} AND {column} >= {since} GROUP BY 1",
                missing_ok=True,
            )
        except TrinoQueryError as exc:
            if not _is_missing_table(exc):  # landing's is there, so it is the lake's
                raise
    theirs = {_day(day): (rows, total) for day, rows, total in theirs}

    lacking, more = [], []
    for day, (rows, total) in sorted(ours.items()):
        held, held_total = theirs.get(day, (0, 0))
        if held < rows or (held == rows and held_total != total):
            lacking.append(day)
        elif held > rows:  # as after a failover; the line must not hide a hole
            keys = _keys_lacking(client, events, day, before, rows)
            more.append((day, rows, held, keys))
            if keys:
                lacking.append(day)
    return Checked(
        events.name,
        len(ours),
        sum(rows for rows, _ in ours.values()),
        sum(theirs.get(day, (0, 0))[0] for day in ours),
        tuple(lacking),
        tuple(more),
    )


def _keys_lacking(client, events: Events, day: date, before: datetime, rows: int) -> int:
    """How many rows of `landing`'s day the lake lacks by their key. In pieces: Trino
    holds the lake's side of the join in memory."""
    column, keys = f'"{events.day_column}"', ", ".join(f'"{key}"' for key in events.key)
    same = " AND ".join(f'l."{key}" = p."{key}"' for key in events.key)
    lacking = 0
    for start, end in _cut(day, rows):
        landing = _in_landing(
            f"SELECT {keys} FROM {events.name} WHERE {column} >= {_landing_time(start)} "
            f"AND {column} < {_landing_time(end)} AND {events.written} < {_landing_time(before)}"
        )
        ((found,),) = client.run(
            f"SELECT count(*) FROM ({landing}) p LEFT JOIN {CATALOG}.{SOURCE_SCHEMA}.{events.name} l ON {same} "
            f"AND l.{column} >= {_trino_time(start)} AND l.{column} < {_trino_time(end)} "
            f'WHERE l."{events.key[0]}" IS NULL'
        )
        lacking += found
    return lacking
