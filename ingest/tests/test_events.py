"""Tables of events in the lake: many rows to a job or none, added and never
changed, cut by day. `job_status_changes` is every change of status of every job;
`landing` keeps some days of it and drops a whole day at a time."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest
from pyiceberg.exceptions import CommitFailedException
from test_ingest import NOW, add_job, clock, nightly  # noqa: F401  (clock: autouse)

from alice_ingest import events, pipeline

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
    landing.execute(
        "INSERT INTO job_status_changes (job_id, status_id, status, status_time, host) VALUES (%s, %s, %s, %s, %s)",
        (job_id, status_id, status, when, host),
    )


def load(landing, lake, code=0):
    """A night: the jobs' tables, then the history's own step."""
    nightly(landing, lake)
    assert pipeline.run_events(landing.env) == code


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

