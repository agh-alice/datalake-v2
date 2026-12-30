"""Tables of events in the lake: many rows to a job or none, added and never
changed, cut by day. `job_status_changes` is every change of status of every job;
`landing` keeps some days of it and drops a whole day at a time."""

from __future__ import annotations

import contextlib
import io
import logging
import socket
import struct
import threading
from datetime import date, datetime, timedelta, timezone

import pytest
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.expressions import EqualTo
from test_completeness import QUIET_BEFORE, Trino, check, job
from test_ingest import NOW, add_job, clock, nightly  # noqa: F401  (clock: autouse)

from alice_ingest import events, pipeline, runs

TODAY = NOW.replace(tzinfo=timezone.utc, hour=0)
# As the collector makes it (cern-jobs-collector, src/JobStatusTable.java).
DDL = """
CREATE SEQUENCE job_status_changes_seq;
CREATE TABLE job_status_changes (
  job_id bigint NOT NULL, status_id integer NOT NULL, status text NOT NULL, status_time timestamptz NOT NULL,
  host text, written_at timestamptz NOT NULL DEFAULT now(), seq bigint NOT NULL DEFAULT nextval('job_status_changes_seq'),
  PRIMARY KEY (job_id, status_time, status_id)
) PARTITION BY RANGE (status_time)
"""


def day(back: int) -> datetime:
    """The start of the day `back` days before the night's."""
    return TODAY - timedelta(days=back)


def partition(landing, start: datetime):
    end = start + timedelta(days=1)
    landing.execute(
        f"CREATE TABLE IF NOT EXISTS job_status_changes_{start:%Y%m%d} PARTITION OF job_status_changes "
        f"FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')"
    )


@pytest.fixture
def history(landing):
    landing.execute(DDL)
    for back in range(4):
        partition(landing, day(back))


def change(landing, job_id: int, when: datetime, status: str = "RUNNING", status_id: int = 10, host: str | None = "wn1"):
    landing.execute(  # written a second after the change, as by the collector
        "INSERT INTO job_status_changes (job_id, status_id, status, status_time, host, written_at) "
        "VALUES (%s, %s, %s, %s, %s, %s)",
        (job_id, status_id, status, when, host, when + timedelta(seconds=1)),
    )


def load(landing, lake, code=0):
    """A night: the jobs' tables, then the history's own step."""
    nightly(landing, lake)
    said = io.StringIO()
    with contextlib.redirect_stdout(said):
        got = pipeline.run_events(landing.env)
    print(said.getvalue(), end="")
    # With what failed in the message: once, on 29 December 2026, a table failed under load and nobody saw which.
    assert got == code, [line for line in said.getvalue().splitlines() if " FAILED: " in line]


def held(rows) -> set:
    """What tells two rows apart, and what they say."""
    return {(r["job_id"], r["status_time"].astimezone(timezone.utc), r["status_id"], r["status"], r["seq"]) for r in rows}


def in_landing(landing) -> set:
    return held(landing.dicts("SELECT * FROM job_status_changes"))


def in_lake(lake) -> set:
    return held(lake.rows("job_status_changes"))


def files(lake) -> dict[date, set[str]]:
    """{day: the data files that hold it}."""
    found: dict[date, set[str]] = {}
    for task in lake.catalog().load_table("alice.job_status_changes").scan().plan_files():
        found.setdefault(date(1970, 1, 1) + timedelta(days=task.file.partition[0]), set()).add(task.file.file_path)
    return found


class TestHistory:
    def test_every_change_reaches_the_lake_cut_by_day(self, history, landing, lake):
        add_job(landing, 1)
        for status, hour in (("WAITING", 1), ("STARTED", 2), ("DONE", 3)):
            change(landing, 1, day(1) + timedelta(hours=hour), status)
        change(landing, 2, day(2), "KILLED", 20, None)  # a job that never ran, at the very start of a day
        change(landing, 3, day(1) - timedelta(milliseconds=1), "WAITING")  # and one at the very end
        change(landing, 3, day(0) + timedelta(hours=1), "STARTED")
        load(landing, lake)
        assert in_lake(lake) == in_landing(landing)
        assert {found: len(paths) for found, paths in files(lake).items()} == {
            day(2).date(): 1, day(1).date(): 1, day(0).date(): 1
        }
        spec = lake.catalog().load_table("alice.job_status_changes").spec()
        assert [str(part.transform) for part in spec.fields] == ["day"]

    def test_a_day_that_has_not_changed_is_left_alone(self, history, landing, lake, capsys):
        change(landing, 1, day(2) + timedelta(hours=1))
        change(landing, 1, day(0) + timedelta(hours=1), "DONE")
        load(landing, lake)
        before = files(lake)
        capsys.readouterr()

        change(landing, 2, day(0) + timedelta(hours=2))
        load(landing, lake)
        out = capsys.readouterr().out
        assert "EVENTS table=job_status_changes days_in_landing=2 days_replaced=1\n" in out
        after = files(lake)
        assert after[day(2).date()] == before[day(2).date()]
        assert after[day(0).date()] != before[day(0).date()]
        assert in_lake(lake) == in_landing(landing)

    def test_a_row_that_comes_late_for_a_day_that_is_over(self, history, landing, lake):
        change(landing, 1, day(2) + timedelta(hours=1))
        load(landing, lake)
        change(landing, 2, day(2) + timedelta(hours=23))
        load(landing, lake)
        assert in_lake(lake) == in_landing(landing)
        assert len(lake.rows("job_status_changes")) == 2

    @pytest.mark.parametrize("new", [0, 1, 2, 3], ids=["fewer rows", "fewer", "as many", "more"])
    def test_what_landing_has_lost_stays_in_the_lake(self, history, landing, lake, capsys, new):
        """After a failover `landing` can lack rows that the lake has, and get new ones of the same day."""
        for job_id in (1, 2, 3):
            change(landing, job_id, day(1) + timedelta(hours=job_id))
        load(landing, lake)
        all_of_them = in_landing(landing)
        landing.execute("DELETE FROM job_status_changes WHERE job_id IN (2, 3)")
        for job_id in range(10, 10 + new):
            change(landing, job_id, day(1) + timedelta(hours=job_id))
        capsys.readouterr()
        load(landing, lake)
        assert in_lake(lake) == all_of_them | in_landing(landing)
        assert len(lake.rows("job_status_changes")) == 3 + new  # none twice
        assert f"day={day(1).date()} rows={1 + new} kept_from_lake=2\n" in capsys.readouterr().out

    def test_a_row_written_again_under_a_new_number_replaces_its_old_one(self, history, landing, lake):
        change(landing, 1, day(1))
        load(landing, lake)
        landing.execute("UPDATE job_status_changes SET seq = 1000")  # what a failover does, by inserting it anew
        load(landing, lake)
        assert in_lake(lake) == in_landing(landing)
        assert [r["seq"] for r in lake.rows("job_status_changes")] == [1000]

    def test_a_number_given_twice_does_not_hide_another_row(self, history, landing, lake):
        """`landing` commits without waiting for the disk: after a crash a sequence can give a number again."""
        change(landing, 1, day(1))
        load(landing, lake)
        landing.execute("UPDATE job_status_changes SET job_id = 2")  # as many rows, the same numbers
        load(landing, lake)
        assert {r["job_id"] for r in lake.rows("job_status_changes")} == {1, 2}

    def test_a_day_dropped_in_landing_stays_and_a_late_row_joins_it(self, history, landing, lake):
        for job_id in (1, 2):
            change(landing, job_id, day(3) + timedelta(hours=job_id))
        change(landing, 1, day(0))
        load(landing, lake)
        whole = in_lake(lake)
        landing.execute(f"DROP TABLE job_status_changes_{day(3):%Y%m%d}")
        load(landing, lake)
        assert in_lake(lake) == whole

        partition(landing, day(3))  # made anew by the collector for a row that comes late
        change(landing, 3, day(3) + timedelta(hours=5))
        load(landing, lake)
        assert {r["job_id"] for r in lake.rows("job_status_changes")} == {1, 2, 3}
        assert len(lake.rows("job_status_changes")) == 4

    def test_a_column_that_comes_later(self, history, landing, lake):
        change(landing, 1, day(2))
        load(landing, lake)
        before = files(lake)
        landing.execute("ALTER TABLE job_status_changes ADD COLUMN note text")
        change(landing, 2, day(0))
        landing.execute("UPDATE job_status_changes SET note = 'new' WHERE job_id = 2")
        load(landing, lake)
        assert {r["job_id"]: r["note"] for r in lake.rows("job_status_changes")} == {1: None, 2: "new"}
        assert files(lake)[day(2).date()] == before[day(2).date()]  # not different because of it

    def test_a_day_in_several_files(self, history, landing, lake, monkeypatch):
        monkeypatch.setattr(events, "FILE_ROWS", 2)
        for job_id in range(1, 8):
            change(landing, job_id, day(1) + timedelta(hours=3 * job_id))
        load(landing, lake)
        assert in_lake(lake) == in_landing(landing)
        assert len(files(lake)[day(1).date()]) == 3  # four stretches of the day; the first has one row and waits

    def test_a_run_that_dies_between_two_days_is_made_up(self, history, landing, lake, monkeypatch):
        change(landing, 1, day(2))
        change(landing, 2, day(1))
        replace, calls = events._replace_day, []

        def dies_at_the_second(*args):
            calls.append(args)
            if len(calls) == 2:
                raise OSError("the pod is gone")
            return replace(*args)

        monkeypatch.setattr(events, "_replace_day", dies_at_the_second)
        load(landing, lake, code=1)
        assert {r["job_id"] for r in lake.rows("job_status_changes")} == {1}
        monkeypatch.setattr(events, "_replace_day", replace)
        load(landing, lake)
        assert in_lake(lake) == in_landing(landing)

    def test_without_the_table_in_landing(self, landing, lake, capsys):
        add_job(landing, 1)
        load(landing, lake)
        assert "EVENTS table=job_status_changes: landing has no such table (yet)\n" in capsys.readouterr().out
        assert lake.rows("job_status_changes") == []

    def test_the_night_does_not_load_the_history(self, history, landing, lake, capsys):
        """Its own step: a kill for memory or a hang there cannot stop retention or the views."""
        add_job(landing, 1)
        change(landing, 1, day(0))
        nightly(landing, lake)
        assert lake.rows("job_status_changes") == []
        assert "EVENTS" not in capsys.readouterr().out

    def test_a_fault_turns_its_step_red(self, history, landing, lake, monkeypatch, capsys):
        def broken(*args):
            raise OSError("no such luck")

        monkeypatch.setattr(events, "_read_landing", broken)
        change(landing, 1, day(0))
        load(landing, lake, code=1)
        assert "EVENTS table=job_status_changes FAILED: OSError: no such luck" in capsys.readouterr().out

    def test_it_runs_beside_retention_and_never_twice(self, history, landing, lake):
        change(landing, 1, day(1))
        nightly(landing, lake)
        with pipeline.exclusive_run(landing.env["PG_URL"]):  # what a nightly and retention hold
            assert pipeline.run_events(landing.env) == 0
        with pipeline.exclusive_run(landing.env["PG_URL"], pipeline.EVENTS_LOCK_KEY):
            with pytest.raises(SystemExit):
                pipeline.run_events(landing.env)

    def test_its_connections_give_up_on_a_server_that_is_gone(self, history, landing, lake, monkeypatch):
        import connectorx
        import psycopg2

        change(landing, 1, day(1))
        nightly(landing, lake)
        seen, connect, read = [], psycopg2.connect, connectorx.read_sql
        monkeypatch.setattr(psycopg2, "connect", lambda *a, **kw: (seen.extend(a), connect(*a, **kw))[1])
        monkeypatch.setattr(connectorx, "read_sql", lambda url, *a, **kw: (seen.append(url), read(url, *a, **kw))[1])
        assert pipeline.run_events(landing.env) == 0
        assert len(seen) >= 3  # the lock, the count, the rows
        for url in seen[1:]:  # the lock's connection is retention's too, and has its own keepalives
            assert "connect_timeout=" in url and "keepalives_idle=" in url, url
        assert in_lake(lake) == in_landing(landing)

    def test_a_number_given_again_to_the_same_job_is_seen(self, history, landing, lake):
        change(landing, 1, day(1), "STARTED", 5)
        load(landing, lake)
        landing.execute("UPDATE job_status_changes SET status_id = 10, status = 'RUNNING', "
                        "status_time = status_time + interval '1 minute'")  # lost, and the number used again
        load(landing, lake)
        assert sorted(r["status"] for r in lake.rows("job_status_changes")) == ["RUNNING", "STARTED"]

    @pytest.mark.parametrize("in_the_lake", [False, True], ids=["a day new to the lake", "a day it has"])
    def test_a_second_writer_and_a_new_column_do_not_double_a_day(
        self, history, landing, lake, monkeypatch, in_the_lake
    ):
        """After a failover the new primary knows nothing of the lock, and two runs can write. For a day
        that the lake has, pyiceberg itself refuses to remove files that are gone; for a new one there is
        nothing to remove, and only the snapshot tells."""
        (kind,) = events.TABLES[:1]
        change(landing, 3, day(2))  # so that the table is there
        if in_the_lake:
            change(landing, 1, day(1))
        load(landing, lake)
        if not in_the_lake:
            change(landing, 1, day(1))
        change(landing, 2, day(1) + timedelta(hours=1))
        portions = events._portions

        def meanwhile(*args):
            monkeypatch.setattr(events, "_portions", portions)
            events._load(landing.env, kind)  # the other run commits after this one has planned
            landing.execute("ALTER TABLE job_status_changes ADD COLUMN note text")  # and the schema is refreshed
            yield from portions(*args)

        monkeypatch.setattr(events, "_portions", meanwhile)
        with pytest.raises(CommitFailedException):
            events._load(landing.env, kind)
        assert sorted(r["job_id"] for r in lake.rows("job_status_changes")) == [1, 2, 3]

    def test_a_column_added_while_a_day_is_read(self, history, landing, lake, monkeypatch):
        monkeypatch.setattr(events, "FILE_ROWS", 2)
        for job_id, hour in ((1, 1), (2, 13), (3, 14), (4, 15)):
            change(landing, job_id, day(1) + timedelta(hours=hour))
        read, added = events._read_landing, []

        def adds_a_column_after_the_first_rows(*args):
            rows = read(*args)
            if rows.num_rows and not added:
                landing.execute("ALTER TABLE job_status_changes ADD COLUMN note text")
                added.append(True)
            return rows

        monkeypatch.setattr(events, "_read_landing", adds_a_column_after_the_first_rows)
        load(landing, lake)
        assert in_lake(lake) == in_landing(landing)

    def test_a_day_dropped_between_counting_and_reading_is_not_counted(
        self, history, landing, lake, monkeypatch, capsys
    ):
        change(landing, 1, day(1))
        load(landing, lake)
        change(landing, 2, day(1) + timedelta(hours=1))
        monkeypatch.setattr(events, "_portions", lambda *args: iter(()))
        capsys.readouterr()
        load(landing, lake)
        out = capsys.readouterr().out
        assert "days_replaced=0\n" in out and " day=" not in out

    @pytest.mark.parametrize("file_rows, pieces", [(1_000_000, 1), (2, 2)])
    def test_a_day_is_read_in_as_many_pieces_as_its_rows_ask_for(
        self, history, landing, lake, monkeypatch, file_rows, pieces
    ):
        """There is no index on the time, so every piece reads the whole day."""
        monkeypatch.setattr(events, "FILE_ROWS", file_rows)
        for job_id, hour in ((1, 1), (2, 13), (3, 23)):
            change(landing, job_id, day(1) + timedelta(hours=hour))
        read, asked = events._read_landing, []
        monkeypatch.setattr(events, "_read_landing", lambda *args: (asked.append(args), read(*args))[1])
        load(landing, lake)
        assert len(asked) == pieces
        assert in_lake(lake) == in_landing(landing)

    def test_the_files_are_written_to_their_day_without_being_cut_again(self, history, landing, lake, monkeypatch):
        def cut(*args, **kwargs):
            raise AssertionError("pyiceberg splits the rows by partition again, with two more copies")

        monkeypatch.setattr("pyiceberg.io.pyarrow._dataframe_to_data_files", cut)
        change(landing, 1, day(2))
        change(landing, 2, day(1) + timedelta(hours=23, minutes=59))
        load(landing, lake)
        assert set(files(lake)) == {day(2).date(), day(1).date()}
        assert in_lake(lake) == in_landing(landing)


# As the collector makes them (cern-jobs-collector, src/JobCountsTable.java and files/job-tables.sql),
# `job_counts` with two of its counts.
COUNTS_DDL = """
CREATE TABLE job_counts (
  at timestamptz NOT NULL, site text NOT NULL, running integer, waiting integer,
  written_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (at, site)
)
"""
SITES_DDL = "CREATE TABLE site_names (trace_site text PRIMARY KEY, site text NOT NULL)"


def count(landing, when: datetime, site: str = "CERN", running: int = 5):
    landing.execute(
        "INSERT INTO job_counts (at, site, running, waiting, written_at) VALUES (%s, %s, %s, 0, %s)",
        (when, site, running, when + timedelta(seconds=1)),
    )


def counted(rows) -> set:
    return {(r["at"].astimezone(timezone.utc), r["site"], r["running"]) for r in rows}


class TestCounts:
    """`job_counts`: CERN's counts of jobs, minute by minute and site by site. `landing` drops none of them."""

    @pytest.fixture
    def counts(self, landing):
        landing.execute(COUNTS_DDL)

    def everything(self, landing, lake) -> bool:
        return counted(lake.rows("job_counts")) == counted(landing.dicts("SELECT * FROM job_counts"))

    def test_every_count_reaches_the_lake_cut_by_day(self, counts, landing, lake):
        for back in (3, 1, 0):
            count(landing, day(back) + timedelta(hours=1))
            count(landing, day(back) + timedelta(hours=1), "FZK")
        load(landing, lake)
        assert self.everything(landing, lake)
        spec = lake.catalog().load_table("alice.job_counts").spec()
        assert [str(part.transform) for part in spec.fields] == ["day"]

    def test_days_are_compared_from_two_before_the_newest_in_the_lake(self, counts, landing, lake, capsys):
        """Rows are added up to an hour back, after a start or a gap. Older days are over for good."""
        for back in (5, 2, 0):
            count(landing, day(back) + timedelta(hours=1))
        load(landing, lake)
        for back in (5, 2, 1):
            count(landing, day(back) + timedelta(hours=2))
        capsys.readouterr()
        load(landing, lake)
        assert "EVENTS table=job_counts days_in_landing=3 days_replaced=2\n" in capsys.readouterr().out
        missing = counted(landing.dicts("SELECT * FROM job_counts")) - counted(lake.rows("job_counts"))
        assert [when for when, *_ in missing] == [day(5) + timedelta(hours=2)]

    def test_a_count_stamped_ahead_does_not_carry_the_window_off(self, counts, landing, lake):
        count(landing, day(0) + timedelta(hours=1))
        count(landing, day(0) + timedelta(days=30), "a wild one")
        load(landing, lake)
        count(landing, day(1) + timedelta(hours=1), "late")
        load(landing, lake)
        assert self.everything(landing, lake)

    def test_nights_that_were_missed_are_made_up(self, counts, landing, lake):
        count(landing, day(9))
        load(landing, lake)
        for back in (8, 6, 4, 2):
            count(landing, day(back))
        load(landing, lake)
        assert self.everything(landing, lake)


    def test_as_many_counts_of_other_sites_are_seen(self, counts, landing, lake):
        """A failover loses some of a day, and as many are written after it."""
        count(landing, day(1) + timedelta(hours=1), "A")
        count(landing, day(1) + timedelta(hours=2), "B")
        load(landing, lake)
        landing.execute("DELETE FROM job_counts WHERE site = 'B'")
        count(landing, day(1) + timedelta(hours=2), "C")
        landing.execute("UPDATE job_counts SET written_at = written_at + interval '1 hour' WHERE site = 'C'")
        load(landing, lake)
        assert {r["site"] for r in lake.rows("job_counts")} == {"A", "B", "C"}

    def test_a_count_stamped_ahead_does_not_hide_the_nights_that_were_missed(self, counts, landing, lake):
        count(landing, day(6) + timedelta(hours=1))
        count(landing, day(0) + timedelta(days=30), "a wild one")
        load(landing, lake)
        for back in (5, 4, 3):
            count(landing, day(back) + timedelta(hours=1), f"missed {back}")
        load(landing, lake)
        assert self.everything(landing, lake)

    def test_no_transaction_stays_open_while_the_lake_is_read(self, counts, landing, lake, monkeypatch):
        from alice_ingest import retention

        count(landing, day(1))
        load(landing, lake)
        load_catalog, idle = retention.load_iceberg_catalog, []

        def looking(env):
            idle.extend(landing.rows("SELECT pid FROM pg_stat_activity WHERE datname = current_database() "
                                     "AND state = 'idle in transaction'"))
            return load_catalog(env)

        monkeypatch.setattr(retention, "load_iceberg_catalog", looking)
        load(landing, lake)
        assert idle == []


class TestSiteNames:
    """`site_names`: a small table that is corrected by hand, taken over as a whole."""

    def test_the_lake_has_what_landing_has(self, landing, lake):
        landing.execute(SITES_DDL)
        landing.execute("INSERT INTO site_names VALUES ('ALICE::FZK::HTC', 'FZK'), ('ALICE::CERN::X', 'CERM')")
        load(landing, lake)
        landing.execute("UPDATE site_names SET site = 'CERN' WHERE site = 'CERM'")
        landing.execute("DELETE FROM site_names WHERE site = 'FZK'")
        landing.execute("INSERT INTO site_names VALUES ('ALICE::GSI::GSI', 'GSI')")
        load(landing, lake)
        assert {(r["trace_site"], r["site"]) for r in lake.rows("site_names")} == {
            ("ALICE::CERN::X", "CERN"), ("ALICE::GSI::GSI", "GSI")
        }

    def test_an_empty_table_in_landing_leaves_the_lake_as_it_is(self, landing, lake, capsys):
        """As after a new beginning of the database. The names are corrected by hand, never emptied."""
        landing.execute(SITES_DDL)
        landing.execute("INSERT INTO site_names VALUES ('ALICE::FZK::HTC', 'FZK')")
        load(landing, lake)
        landing.execute("DELETE FROM site_names")
        capsys.readouterr()
        load(landing, lake)
        assert "EVENTS table=site_names: landing has no rows, the lake keeps what it has\n" in capsys.readouterr().out
        assert {r["site"] for r in lake.rows("site_names")} == {"FZK"}

    def test_it_is_written_only_when_it_differs(self, landing, lake):
        landing.execute(SITES_DDL)
        landing.execute("INSERT INTO site_names VALUES ('ALICE::FZK::HTC', 'FZK'), ('ALICE::CERN::X', 'CERN')")
        load(landing, lake)
        written = lambda: len(lake.catalog().load_table("alice.site_names").metadata.snapshots)
        first = written()
        load(landing, lake)
        assert written() == first
        landing.execute("UPDATE site_names SET site = 'GSI' WHERE site = 'FZK'")
        load(landing, lake)
        assert written() > first
        assert {r["site"] for r in lake.rows("site_names")} == {"GSI", "CERN"}

    def test_its_fault_turns_the_step_red_and_the_others_are_loaded(
        self, history, landing, lake, monkeypatch, capsys
    ):
        def broken(*args):
            raise OSError("no such luck")

        monkeypatch.setattr(events, "_load_whole", broken)
        change(landing, 1, day(1))
        load(landing, lake, code=1)
        assert "EVENTS table=site_names FAILED: OSError: no such luck" in capsys.readouterr().out
        assert in_lake(lake) == in_landing(landing)

    def test_without_the_table(self, landing, lake, capsys):
        load(landing, lake)
        out = capsys.readouterr().out
        assert "EVENTS table=site_names: landing has no such table (yet)\n" in out
        assert lake.rows("site_names") == []


class TestCheck:
    """`check-freshness`: each day of `landing`'s that is over, beside the lake's."""

    @pytest.fixture
    def trino(self, landing, lake):
        return Trino(landing, lake)

    @pytest.fixture
    def night(self, history, landing, lake):
        """Two days that are over with three changes each, the running one with one; loaded."""
        for job_id in (1, 2, 3):
            change(landing, job_id, day(2) + timedelta(hours=job_id))
            change(landing, job_id, day(1) + timedelta(hours=job_id), "DONE", 15)
        change(landing, 4, day(0) + timedelta(hours=1))
        job(landing, 1)  # for the rest of the check to be content
        load(landing, lake)

    def remove(self, lake, job_id):
        lake.catalog().load_table("alice.job_status_changes").delete(EqualTo("job_id", job_id))

    def test_after_a_night_the_days_that_are_over_are_all_there(self, night, trino, monkeypatch, capsys):
        assert check(trino, monkeypatch) == 0
        out = capsys.readouterr().out
        assert "EVENTS table=job_status_changes days=2 rows_landing=6 rows_lake=6 days_lacking=0\n" in out

    def test_what_is_written_after_the_night_began_is_not_missed(self, night, landing, trino, monkeypatch):
        landing.execute(
            "INSERT INTO job_status_changes (job_id, status_id, status, status_time, written_at) "
            "VALUES (9, 1, 'INSERTING', %s, %s)",
            (day(1), TODAY + timedelta(hours=2)),
        )
        assert check(trino, monkeypatch) == 0

    def test_a_row_that_the_lake_lacks(self, night, lake, trino, monkeypatch, capsys):
        self.remove(lake, 2)
        assert check(trino, monkeypatch) == 1
        out = capsys.readouterr().out
        assert "rows_landing=6 rows_lake=4 days_lacking=2\n" in out
        assert f"the lake lacks rows of job_status_changes for 2 day(s), the first {day(2).date()} (" in out

    def test_as_many_rows_but_other_ones(self, night, landing, trino, monkeypatch):
        landing.execute("UPDATE job_status_changes SET seq = seq + 100 WHERE job_id = 1 AND status_id = 10")
        assert check(trino, monkeypatch) == 1

    def test_more_rows_in_the_lake_are_a_line(self, night, landing, trino, monkeypatch, capsys):
        landing.execute("DELETE FROM job_status_changes WHERE job_id = 3 AND status_id = 10")
        assert check(trino, monkeypatch) == 0
        out = capsys.readouterr().out
        assert f"day={day(2).date()} rows_landing=2 rows_lake=3 keys_lacking=0\n" in out

    @pytest.mark.parametrize("file_rows, joins", [(1_000_000, 1), (1, 2)])
    def test_more_rows_in_the_lake_and_a_hole_all_the_same(
        self, night, landing, trino, monkeypatch, capsys, file_rows, joins
    ):
        """The keys are compared in pieces: a day of millions of rows in one join takes Trino's memory."""
        monkeypatch.setattr(events, "FILE_ROWS", file_rows)
        asked, run = [], trino.run
        trino.run = lambda sql, **told: (asked.append(sql), run(sql))[1]
        landing.execute("DELETE FROM job_status_changes WHERE job_id IN (2, 3) AND status_id = 10")
        change(landing, 5, day(2) + timedelta(hours=5))  # of before the night, and not in the lake
        assert check(trino, monkeypatch) == 1
        assert f"day={day(2).date()} rows_landing=2 rows_lake=3 keys_lacking=1\n" in capsys.readouterr().out
        assert len([sql for sql in asked if "LEFT JOIN lake.alice.job_status_changes" in sql]) == joins

    def test_the_lake_is_asked_only_about_the_days_landing_has(self, night, landing, trino, monkeypatch):
        """The history in the lake grows for good."""
        asked, run = [], trino.run
        trino.run = lambda sql, **told: (asked.append(sql), run(sql))[1]
        def of_the_comparison():  # beside it, the jobs that ended yesterday are counted (completeness.ask_ended)
            return [sql for sql in asked if "lake.alice.job_status_changes" in sql and "status = 'DONE'" not in sql]

        assert check(trino, monkeypatch) == 0
        (of_the_lake,) = of_the_comparison()
        assert f"""AND "status_time" >= TIMESTAMP '{day(2):%Y-%m-%d %H:%M:%S.%f} UTC'""" in of_the_lake
        assert all("status_time >= " in sql for sql in asked if "status = 'DONE'" in sql)  # bounded, too

        asked.clear()
        landing.execute("DELETE FROM job_status_changes")
        check(trino, monkeypatch)
        assert not of_the_comparison()

    def test_without_the_table_in_landing(self, landing, lake, trino, monkeypatch, capsys):
        job(landing, 1)
        load(landing, lake)
        assert check(trino, monkeypatch) == 0
        assert "EVENTS table=job_status_changes: landing has no such table (yet)\n" in capsys.readouterr().out

    def test_a_lake_without_the_table_lacks_every_day(self, history, landing, lake, trino, monkeypatch, capsys):
        job(landing, 1)
        load(landing, lake)
        change(landing, 1, day(2))  # the load of the history has never run
        assert check(trino, monkeypatch) == 1
        assert "rows_landing=1 rows_lake=0 days_lacking=1\n" in capsys.readouterr().out

    def test_counts_are_checked_by_their_number_from_two_days_before(self, landing, lake, trino, monkeypatch, capsys):
        landing.execute(COUNTS_DDL)
        for back in (5, 2, 1, 0):
            count(landing, day(back) + timedelta(hours=1), f"site {back}")
        job(landing, 1)
        load(landing, lake)
        assert check(trino, monkeypatch) == 0
        assert "EVENTS table=job_counts days=2 rows_landing=2 rows_lake=2 days_lacking=0\n" in capsys.readouterr().out

        counted_in = lake.catalog().load_table("alice.job_counts")
        counted_in.delete(EqualTo("site", "site 5"))  # an older day is not asked about
        assert check(trino, monkeypatch) == 0
        counted_in.delete(EqualTo("site", "site 1"))
        assert check(trino, monkeypatch) == 1
        assert "the lake lacks rows of job_counts for 1 day(s)" in capsys.readouterr().out


SECRET = "Planted-7x9Q"  # the password in the address of a connection that fails


@pytest.fixture
def refusing_server():
    """A port that speaks just enough PostgreSQL to refuse any password."""
    server = socket.create_server(("127.0.0.1", 0))

    def serve():
        while True:
            try:
                client, _ = server.accept()
            except OSError:  # closed
                return
            with client, contextlib.suppress(OSError, struct.error):
                length, code = struct.unpack("!II", client.recv(8))
                client.recv(length - 8)
                if code in (80877103, 80877104):  # asks for encryption first: there is none
                    client.sendall(b"N")
                    (length,) = struct.unpack("!I", client.recv(4))
                    client.recv(length - 4)
                message = b"SFATAL\0VFATAL\0C28P01\0Mpassword authentication failed\0\0"
                client.sendall(b"E" + struct.pack("!I", len(message) + 4) + message)

    threading.Thread(target=serve, daemon=True).start()
    yield server.getsockname()[1]
    server.close()


class TestThePasswordStaysOut:
    """The step prints exceptions and tracebacks, and the password is in the address it connects with. Its
    first connection is always libpq's. connectorx was tried by hand (2026-12-27): it takes 60 s to give up."""

    FAILS = {
        "no such host": "nowhere.invalid:5432",
        "refused password": "127.0.0.1:{port}",
        "port that is no number": "127.0.0.1:54x2",
    }

    def address(self, case, port=5432):
        return f"postgresql://mon_user:{SECRET}@{self.FAILS[case].format(port=port)}/mon_data"

    def heard(self, capfd, caplog) -> str:
        """Everything a pod's log would get, and what is logged below its level too."""
        written = capfd.readouterr()
        return written.out + written.err + caplog.text

    @pytest.mark.parametrize("case", FAILS)
    def test_of_a_connection_that_fails(self, case, refusing_server, capfd, caplog):
        caplog.set_level(logging.DEBUG)
        assert events.load_all({"PG_URL": self.address(case, refusing_server)}) == 1
        heard = self.heard(capfd, caplog)
        assert "EVENTS table=job_status_changes FAILED" in heard
        assert SECRET not in heard

    def test_the_net_would_catch_it(self, monkeypatch, capfd, caplog):
        def leaks(env, kind):
            raise RuntimeError(f"cannot connect to {env['PG_URL']}")

        monkeypatch.setattr(events, "_load", leaks)
        events.load_all({"PG_URL": self.address("refused password")})
        assert SECRET in capfd.readouterr().out  # the line that is printed
        assert SECRET in caplog.text  # and the traceback in the log


class TestTheLogbook:
    """`pipeline_runs` (runs.py) goes into the lake as the history does: by the day a step started, a row again
    once it is closed."""

    @pytest.fixture
    def logbook(self, landing):
        landing.execute(runs.SCHEMA)

    @pytest.fixture
    def trino(self, landing, lake):
        return Trino(landing, lake)

    @staticmethod
    def entry(landing, pod: str, started: datetime, ended: datetime | None = None):
        landing.execute(
            "INSERT INTO pipeline_runs (pod, started_at, run, step, scheduled, ended_at, numbers) "
            "VALUES (%s, %s, 'ingest-nightly-1', 'run-nightly', true, %s, '{\"job_info\": {\"rows\": 1}}')",
            (pod, started, ended),
        )

    @staticmethod
    def of_the_lake(lake) -> dict[str, datetime | None]:
        return {row["pod"]: row["ended_at"] for row in lake.rows("pipeline_runs")}

    @staticmethod
    def events_of_the_logbook():
        (kind,) = [kind for kind in events.TABLES if kind.name == "pipeline_runs"]
        return kind

    def test_a_row_closed_after_it_was_loaded_is_right_the_night_after(self, logbook, landing, lake, trino, monkeypatch):
        job(landing, 1)
        self.entry(landing, "ended", day(1) + timedelta(hours=1), day(1) + timedelta(hours=2))
        self.entry(landing, "open", day(1) + timedelta(hours=3))
        load(landing, lake)
        assert self.of_the_lake(lake) == {"ended": day(1) + timedelta(hours=2), "open": None}
        (row,) = [row for row in lake.rows("pipeline_runs") if row["pod"] == "ended"]
        assert row["numbers"].replace(" ", "") == '{"job_info":{"rows":1}}'

        landing.execute("UPDATE pipeline_runs SET ended_at = %s WHERE pod = 'open'", (day(1) + timedelta(hours=4),))
        load(landing, lake)
        assert self.of_the_lake(lake)["open"] == day(1) + timedelta(hours=4)
        assert len(lake.rows("pipeline_runs")) == 2
        assert check(trino, monkeypatch) == 0

    def test_a_day_of_open_rows_only(self, logbook, landing, lake, trino, capsys):
        """Killed steps stay open for good: their day is compared as any other, and written once."""
        job(landing, 1)
        for hour, pod in enumerate(("killed", "killed too")):
            self.entry(landing, pod, day(2) + timedelta(hours=hour))
        load(landing, lake)
        capsys.readouterr()
        load(landing, lake)
        assert "EVENTS table=pipeline_runs days_in_landing=1 days_replaced=0\n" in capsys.readouterr().out
        found = events.ask(trino, self.events_of_the_logbook(), QUIET_BEFORE)
        assert (found.rows_landing, found.rows_lake, found.lacking) == (2, 2, ())

    def test_a_step_that_ends_after_the_night_began_is_not_missed(self, logbook, landing, lake, trino):
        """A load by hand that runs into the night: loaded open, closed before the check asks."""
        job(landing, 1)
        self.entry(landing, "by hand", day(1) + timedelta(hours=23))
        load(landing, lake)
        landing.execute("UPDATE pipeline_runs SET ended_at = %s", (TODAY + timedelta(hours=2, minutes=30),))
        found = events.ask(trino, self.events_of_the_logbook(), QUIET_BEFORE)
        assert found.lacking == ()

    def test_the_logbook_never_turns_a_step_or_a_night_red(
        self, logbook, landing, lake, trino, monkeypatch, capsys
    ):
        job(landing, 1)
        self.entry(landing, "a", day(1), day(1))
        real = events._read_landing

        def broken(pg_url, kind, start, end):
            if kind.name == "pipeline_runs":
                raise RuntimeError("no")
            return real(pg_url, kind, start, end)

        monkeypatch.setattr(events, "_read_landing", broken)
        load(landing, lake, code=0)
        assert "EVENTS table=pipeline_runs FAILED: RuntimeError" in capsys.readouterr().out
        assert lake.rows("pipeline_runs") == []
        assert check(trino, monkeypatch) == 0  # and says what the lake lacks
        assert "EVENTS table=pipeline_runs days=1 rows_landing=1 rows_lake=0 days_lacking=1" in capsys.readouterr().out

    def test_it_is_loaded_after_everything_else(self, history, logbook, landing, lake, capsys):
        """A load of it that hangs or kills the step costs no table of a consumer's."""
        landing.execute(DDL.replace("job_status_changes", "other"))
        self.entry(landing, "a", day(1))
        change(landing, 1, day(0))
        load(landing, lake)
        said = [line for line in capsys.readouterr().out.splitlines() if line.startswith("EVENTS table=")]
        assert said[-1].startswith("EVENTS table=pipeline_runs"), said
        assert [name for name, *_ in events._loads()][-2:] == ["site_names", "pipeline_runs"]

    def test_whatever_its_check_meets_is_said_and_no_more(
        self, logbook, landing, lake, trino, monkeypatch, capsys
    ):
        job(landing, 1)
        self.entry(landing, "a", day(1), day(1))
        load(landing, lake)
        ask = events.ask

        def broken(client, kind, before):
            if kind.name == "pipeline_runs":
                raise KeyError("a surprise")
            return ask(client, kind, before)

        monkeypatch.setattr(events, "ask", broken)
        assert check(trino, monkeypatch) == 0
        assert "CHECK NOT MADE, pipeline_runs: KeyError" in capsys.readouterr().out

    def test_a_row_closed_days_later_is_still_taken_over(self, logbook, landing, lake):
        """A run by hand of days: the last seven are compared."""
        self.entry(landing, "long", day(6))
        self.entry(landing, "new", day(0))
        load(landing, lake)
        landing.execute("UPDATE pipeline_runs SET ended_at = %s WHERE pod = 'long'", (day(0),))
        load(landing, lake)
        assert self.of_the_lake(lake)["long"] == day(0)
