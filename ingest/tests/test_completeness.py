"""`check-freshness`: is everything in the lake that has to be there? The real
nightly into a real lake, and the real statements, answered by the landing
PostgreSQL with a copy of the lake beside it in place of Trino (only the names
of the catalogues are changed; the Trino dialect itself is not tried here)."""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone

import psycopg2
import pytest
import requests
from pyiceberg.expressions import EqualTo
from test_ingest import JDL, NOW, add_jdl, add_job, clock, drop_from_lake, nightly  # noqa: F401

from alice_ingest import completeness, maintenance
from alice_ingest.views import TrinoQueryError

NIGHT = NOW.replace(tzinfo=timezone.utc)  # 02:00, when the workflow of a night is created
QUIET_BEFORE = NOW - timedelta(minutes=15)
ENV = {"TRINO_URI": "http://trino:8080", "NIGHT_BEGAN": "2026-11-20T02:00:00Z"}
# What the statements name of each lake table beside job_id. Each is copied where the lake table has it.
COLUMNS = {
    "job_info": [("last_update", "timestamp"), ("trace_read_at", "timestamptz")],
    "trace": [("laststatuschangetimestamp", "bigint")],
    "mon_jdls_parsed": [("jdl_parse_ok", "boolean"), ("jdl__ttl", "text"), ("jdl__executable", "text")],
    "trace_usage": [("run_seconds", "integer[]")],
    "trace_text": [("text", "text")],
    "job_status_changes": [
        ("status_id", "integer"), ("status_time", "timestamptz"), ("written_at", "timestamptz"), ("seq", "bigint"),
        ("status", "text"), ("host", "text"),
    ],
}
COLUMNS["job_counts"] = [("at", "timestamptz"), ("site", "text"), ("written_at", "timestamptz")]
COLUMNS["pipeline_runs"] = [("pod", "text"), ("started_at", "timestamptz"), ("ended_at", "timestamptz")]
NOT_ALWAYS_THERE = ("trace_usage", "trace_text", "job_status_changes", "job_counts", "pipeline_runs")


class Trino:
    def __init__(self, landing, lake):
        self.landing, self.lake, self.copied = landing, lake, None
        landing.execute(
            "CREATE OR REPLACE FUNCTION count_if_step(bigint, boolean) RETURNS bigint LANGUAGE sql IMMUTABLE "
            "AS 'SELECT $1 + CASE WHEN $2 THEN 1 ELSE 0 END'"
        )
        landing.execute("CREATE OR REPLACE AGGREGATE count_if(boolean) (SFUNC = count_if_step, STYPE = bigint, INITCOND = '0')")
        landing.execute(
            "CREATE OR REPLACE FUNCTION to_unixtime(timestamptz) RETURNS double precision LANGUAGE sql STABLE "
            "AS 'SELECT extract(epoch FROM $1)::double precision'"
        )

    def copy_the_lake(self):
        catalog = self.lake.catalog()
        tables = [t for t in COLUMNS if t not in NOT_ALWAYS_THERE or catalog.table_exists(f"alice.{t}")]
        # A table can be there and have no snapshot yet: made by a load that had no row for it.
        state = [getattr(catalog.load_table(f"alice.{t}").current_snapshot(), "snapshot_id", None) for t in tables]
        if state == self.copied:
            return
        self.copied = state
        self.landing.execute("DROP SCHEMA IF EXISTS lake_alice CASCADE; CREATE SCHEMA lake_alice")
        for table in tables:
            found = catalog.load_table(f"alice.{table}")
            columns = [(n, t) for n, t in [("job_id", "bigint"), *COLUMNS[table]] if n in found.schema().column_names]
            names = [n for n, _ in columns]
            types = [t for _, t in columns]
            self.landing.execute(
                f"CREATE TABLE lake_alice.{table} ({', '.join(f'{n} {t}' for n, t in zip(names, types))}); "
                f'CREATE TABLE lake_alice."{table}$snapshots" (committed_at timestamptz, operation text); '
                f'CREATE TABLE lake_alice."{table}$files" (content integer, record_count bigint, file_size_in_bytes bigint)'
            )
            for task in found.scan().plan_files():
                self.landing.execute(
                    f'INSERT INTO lake_alice."{table}$files" VALUES (0, %s, %s)',
                    (task.file.record_count, task.file.file_size_in_bytes),
                )
            for row in found.scan().to_arrow().to_pylist():
                values = [row[name] for name in names]
                values = [v.replace(tzinfo=None) if isinstance(v, datetime) and t == "timestamp" else v for v, t in zip(values, types)]
                self.landing.execute(f"INSERT INTO lake_alice.{table} VALUES ({', '.join(['%s'] * len(values))})", values)
            for snapshot in found.metadata.snapshots:
                committed = datetime.fromtimestamp(snapshot.timestamp_ms / 1000, timezone.utc)
                self.landing.execute(
                    f'INSERT INTO lake_alice."{table}$snapshots" VALUES (%s, %s)',
                    (committed, snapshot.summary.operation.value),
                )

    def run(self, sql, missing_ok=False):
        self.copy_the_lake()
        if sql == "SHOW TABLES FROM lake.alice":
            return [[name] for _, name in self.lake.catalog().list_tables("alice")]
        if sql.startswith("SHOW COLUMNS FROM lake.alice."):
            return [list(row) for row in self.landing.rows(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'lake_alice' AND table_name = %s",
                (sql.rsplit(".", 1)[1],),
            )]
        # Trino's pass-through: the statement inside is PostgreSQL's own, with its quotes doubled.
        sql = re.sub(
            r"SELECT \* FROM TABLE\(landing\.system\.query\(query => '((?:[^']|'')*)'\)\)",
            lambda found: "SELECT * FROM (" + found[1].replace("''", "'") + ") AS in_landing",
            sql,
        )
        sql = re.sub(r"TIMESTAMP '([^']*) UTC'", r"TIMESTAMPTZ '\1+00'", sql)
        sql = sql.replace("landing.public.", "public.").replace("landing.information_schema.", "information_schema.")
        try:
            rows = self.landing.rows(sql.replace("lake.alice.", "lake_alice."))
        except psycopg2.errors.UndefinedTable as exc:
            raise TrinoQueryError(f"TABLE_NOT_FOUND: {exc}") from exc
        return [[_as_trino_says_it(value) for value in row] for row in rows]


def _as_trino_says_it(value):
    if not isinstance(value, datetime):
        return value.isoformat() if isinstance(value, date) else value
    zone = " UTC" if value.tzinfo else ""
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f") + zone if zone else value.isoformat(sep=" ")


@pytest.fixture
def trino(landing, lake):
    return Trino(landing, lake)


def answer(trino, before=QUIET_BEFORE):
    return completeness.ask(trino, before)


def missing(found):
    return found.jobs_missing, found.jobs_older, found.traces_missing, found.jdls_missing


def check(trino, monkeypatch, env=ENV, now=NIGHT + timedelta(minutes=20)):
    monkeypatch.setattr(maintenance, "TrinoClient", lambda base_uri: trino)
    return maintenance.run_freshness_check(env, now=now)


def job(landing, job_id, last_update=NOW - timedelta(hours=1), **kwargs):
    """A finished job whose trace is as old as its last event."""
    add_job(landing, job_id, last_update=last_update, **kwargs)
    ms = int(last_update.replace(tzinfo=timezone.utc).timestamp() * 1000)
    landing.execute("UPDATE trace SET laststatuschangetimestamp = %s WHERE job_id = %s", (ms, job_id))


def old_job(landing, job_id, **kwargs):
    job(landing, job_id, last_update=NOW - timedelta(days=3), **kwargs)


def earlier_state(lake, table):
    """The table goes back to the snapshot before the last one, as after a restore."""
    found = lake.catalog().load_table(f"alice.{table}")
    before = found.current_snapshot().parent_snapshot_id
    found.manage_snapshots().rollback_to_snapshot(before).commit()


def test_after_a_night_everything_is_there(landing, lake, trino, monkeypatch, capsys):
    old_job(landing, 1)
    job(landing, 2)
    nightly(landing, lake)
    found = answer(trino)
    assert (found.jobs, found.traces, found.jdls) == (2, 1, 1)  # details: only jobs quiet for a day before
    assert missing(found) == (0, 0, 0, 0)

    assert check(trino, monkeypatch) == 0
    out = capsys.readouterr().out
    assert "COMPLETENESS quiet_before=2026-11-20T01:45:00 jobs=2 jobs_missing=0" in out
    assert "FRESHNESS CHECK OK" in out


def test_a_table_that_went_back_is_found_at_once_and_a_night_later(landing, lake, trino, monkeypatch, capsys):
    job(landing, 1, last_update=NOW - timedelta(hours=5), status="RUNNING")
    nightly(landing, lake)
    landing.execute("UPDATE job_info SET status = 'DONE', last_update = %s WHERE job_id = 1", (NOW - timedelta(hours=3),))
    job(landing, 2)
    nightly(landing, lake)
    assert missing(answer(trino)) == (0, 0, 0, 0)

    earlier_state(lake, "job_info")
    assert missing(answer(trino)) == (1, 1, 0, 0)  # job 2 is gone, job 1 is as it was before
    assert check(trino, monkeypatch) == 1
    out = capsys.readouterr().out
    assert "jobs_missing=1 jobs_older_in_lake=1" in out
    assert out.count("first_missing_job=2 first_older_job=1") == 1
    assert "first_missing_trace" not in out

    job(landing, 3)
    nightly(landing, lake)  # an ordinary night: it goes on from where the last one was
    assert missing(answer(trino)) == (1, 1, 0, 0)
    assert check(trino, monkeypatch) == 1


def test_what_appears_or_moves_after_the_load_is_not_missing(landing, lake, trino):
    old_job(landing, 1)
    job(landing, 2)  # quiet for an hour: its trace and JDL may still be on their way
    landing.execute("DELETE FROM trace WHERE job_id = 2; DELETE FROM mon_jdls WHERE job_id = 2")
    nightly(landing, lake)

    # A job at work while the load ran, one that began after it, and one on the edge.
    job(landing, 3, last_update=QUIET_BEFORE)
    job(landing, 4, last_update=NOW + timedelta(minutes=5))
    # Job 2's details arrive now; the trace with a time of its own from long ago.
    landing.execute("INSERT INTO trace (job_id, laststatuschangetimestamp) VALUES (2, 1000000000000)")
    add_jdl(landing, 2, JDL % "1")

    found = answer(trino)
    assert missing(found) == (0, 0, 0, 0)
    assert (found.jobs, found.traces, found.jdls) == (2, 1, 1)


def test_a_job_that_was_quiet_before_the_night_is_missing_if_it_is_not_there(landing, lake, trino):
    job(landing, 2)
    nightly(landing, lake)
    job(landing, 1, last_update=QUIET_BEFORE - timedelta(seconds=1))
    assert answer(trino).jobs_missing == 1


def test_what_retention_holds_back_is_asked_about(landing, lake, trino):
    old_job(landing, 1)
    old_job(landing, 2)
    old_job(landing, 3, status="RUNNING")
    job(landing, 4)
    nightly(landing, lake)
    for job_id in (1, 2):
        drop_from_lake(lake, job_id)
    # Job 2 is left without its job_info row: retention keeps its trace and JDL all the same.
    landing.execute("DELETE FROM job_info WHERE job_id = 2")
    landing.execute("UPDATE trace SET laststatuschangetimestamp = 1000000000000 WHERE job_id = 2")
    assert missing(answer(trino)) == (1, 0, 2, 2)


def test_rows_that_retention_takes_away_between_the_questions_are_not_missing(landing, lake, trino):
    for job_id in (1, 2, 3):
        old_job(landing, job_id)
    nightly(landing, lake)

    class Retention(Trino):
        def run(self, sql, missing_ok=False):
            rows = super().run(sql)
            if self.gone:
                job_id = self.gone.pop()
                for table in ("job_info", "trace", "mon_jdls"):
                    self.landing.execute(f"DELETE FROM {table} WHERE job_id = %s", (job_id,))
            return rows

    retention = Retention(landing, lake)
    retention.gone = [1, 2, 3]
    found = answer(retention)
    assert missing(found) == (0, 0, 0, 0)
    assert not retention.gone and found.jobs


def test_a_commit_without_new_data_is_not_fresh(landing, lake, trino, monkeypatch, capsys):
    job(landing, 1, last_update=NOW - timedelta(days=2))
    nightly(landing, lake)
    assert check(trino, monkeypatch) == 1
    out = capsys.readouterr().out
    assert "FRESHNESS table=job_info data=STALE" in out
    assert "no row of job_info is younger than 26 h" in out


def test_one_impossible_time_does_not_keep_a_table_young(landing, lake, trino, monkeypatch, capsys):
    job(landing, 1, last_update=NOW - timedelta(days=2))
    landing.execute("UPDATE trace SET laststatuschangetimestamp = 9999999999999")
    nightly(landing, lake)
    assert check(trino, monkeypatch) == 1
    assert "FRESHNESS table=trace data=STALE" in capsys.readouterr().out


@pytest.mark.parametrize(
    "away, error",
    [
        ("landing.", TrinoQueryError("{'errorName': 'GENERIC_JDBC_ERROR'}")),  # landing is away
        ("", requests.exceptions.ConnectionError("refused")),  # Trino is away
    ],
)
def test_what_cannot_be_asked_is_neither_fresh_nor_missing(landing, lake, trino, monkeypatch, capsys, away, error):
    job(landing, 1)
    nightly(landing, lake)
    run = trino.run

    def fails(sql, **told):
        if away in sql:
            raise error
        return run(sql)

    trino.run = fails
    assert check(trino, monkeypatch) == 3
    out = capsys.readouterr().out
    assert "COULD NOT BE MADE" in out
    assert "FAILED" not in out and "CHECK OK" not in out


def test_an_empty_landing_database_proves_nothing(landing, lake, trino, monkeypatch, capsys):
    job(landing, 1)
    nightly(landing, lake)
    landing.execute("DELETE FROM job_info; DELETE FROM trace; DELETE FROM mon_jdls")
    assert check(trino, monkeypatch) == 3
    assert "nothing was compared" in capsys.readouterr().out


def test_a_start_time_that_argo_did_not_fill_in_is_said(landing, lake, trino, monkeypatch, capsys):
    job(landing, 1)
    nightly(landing, lake)
    assert check(trino, monkeypatch, env={**ENV, "NIGHT_BEGAN": "{{workflow.creationTimestamp}}"}) == 3
    assert "CHECK NOT MADE, completeness" in capsys.readouterr().out


@pytest.mark.parametrize(
    "now, expected",
    [
        ("2026-12-25T08:00:00+00:00", "2026-12-25T01:45:00"),  # today's night is over
        ("2026-12-25T07:59:59+00:00", "2026-12-24T01:45:00"),  # it may still be running
        ("2026-12-26T01:00:00+00:00", "2026-12-25T01:45:00"),
    ],
)
def test_without_a_workflow_the_clock_tells_which_night_is_over(now, expected):
    assert completeness.quiet_before({}, datetime.fromisoformat(now)).isoformat() == expected


def test_a_workflow_tells_when_its_night_began():
    later = datetime.fromisoformat("2026-12-27T12:00:00+00:00")
    env = {"NIGHT_BEGAN": "2026-12-25T02:00:00Z"}
    assert completeness.quiet_before(env, later).isoformat() == "2026-12-25T01:45:00"
    with pytest.raises(ValueError):
        completeness.quiet_before({"NIGHT_BEGAN": "{{workflow.creationTimestamp}}"}, later)


def test_jobs_far_apart_are_asked_about_in_portions_and_added_up(landing, lake, trino):
    """Trino holds the lake's side of a join in memory. With bounds on job_id in every
    statement that side is a portion of the table, however large the lake grows."""
    near, far = 7, 5_000_000_007
    for job_id in (near, near + 1, far, far + 1):
        old_job(landing, job_id)
    nightly(landing, lake)
    for job_id in (near + 1, far + 1):
        drop_from_lake(lake, job_id)
    statements, run = [], trino.run

    def recorded(sql, **told):
        statements.append(sql)
        return run(sql)

    trino.run = recorded
    found = answer(trino)

    assert (found.jobs, found.jobs_missing, found.traces_missing, found.jdls_missing) == (4, 2, 2, 2)
    assert (found.first_missing_job, found.first_missing_trace, found.first_missing_jdl) == (near + 1,) * 3
    joins = [sql for sql in statements if " JOIN " in sql]
    assert len(joins) == 6  # two portions of each of the three tables
    for sql in joins:  # plain numbers: a product of two integers overflows in Trino
        assert re.search(r"AND p\.job_id >= \d+ AND p\.job_id < \d+$", sql), sql


def test_the_reference_is_never_taken_from_the_lake():
    statements = " ".join(completeness.questions(QUIET_BEFORE, 0).values())
    statements += " ".join(completeness.portions_query(table, QUIET_BEFORE) for table in completeness.TABLES)
    assert "$snapshots" not in statements and "committed_at" not in statements and "max(" not in statements
