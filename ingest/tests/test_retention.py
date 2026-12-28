"""alice_ingest.retention against a real PostgreSQL with the collector's real
tables. Only the lake is a stand-in (`FakeLake`), so that a test can make it
hold anything; the real one is exercised by test_ingest.py and by the
simulation.

These tests used to run on mocked cursors, and on SQLite with the SQL rewritten
to fit. Every guarantee they covered is still covered here, by the statement
that production runs.
"""

from __future__ import annotations

import contextlib
import json
import logging
import random
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from hostile import hostile_jdls

from alice_ingest import retention
from alice_ingest.jdl import column_name, parse_jdl
from alice_ingest.retention import (
    PLAUSIBLE_MAX,
    PLAUSIBLE_MIN,
    RetentionAbortError,
    TableResult,
    exit_code,
    format_summary,
    jdl_differences,
    job_info_differences,
    run_retention_pass,
    select_old_job_ids,
    trace_differences,
)

NOW = datetime(2026, 11, 20, 2, 0)
CUTOFF = NOW - timedelta(days=14)
CUTOFFS = {"naive": CUTOFF, "aware": CUTOFF.replace(tzinfo=timezone.utc)}
OLD, YOUNG = CUTOFF - timedelta(days=1), CUTOFF + timedelta(days=1)
JDL = '{\\"TTL\\": \\"3600\\", \\"Packages\\": [\\"a\\", \\"b\\"], \\"LPMPASSNAME\\": \\"pass1\\"}'


def ms(moment: datetime) -> int:
    return int(moment.replace(tzinfo=timezone.utc).timestamp() * 1000)


def add_job(landing, job_id, last_update=OLD, *, status="DONE", trace_time="same", jdls=(JDL,)):
    """A job with everything fetched. trace_time: "same" as last_update, a
    datetime, None (NULL in the column) or False (no trace)."""
    landing.execute(
        "INSERT INTO job_info VALUES (%s, true, true, %s, 1790000000, %s, 'CERN')", (job_id, status, last_update)
    )
    if trace_time is not False:
        add_trace(landing, job_id, last_update if trace_time == "same" else trace_time)
    for jdl in jdls:
        add_jdl(landing, job_id, jdl)


def add_trace(landing, job_id, moment):
    landing.execute(
        "INSERT INTO trace (job_id, cputime, host, laststatuschangetimestamp) VALUES (%s, 12.5, 'wn1', %s)",
        (job_id, None if moment is None else ms(moment)),
    )


def add_jdl(landing, job_id, jdl=JDL):
    landing.execute("INSERT INTO mon_jdls (job_id, LPMJobTypeID, full_jdl) VALUES (%s, '33022', %s)", (job_id, jdl))


def served_jdl(row: dict) -> dict:
    parsed = parse_jdl({name: value for name, value in row.items() if name != "seq"})
    fields = parsed.pop("jdl", {})
    return {"full_jdl": None, "full_jdl_raw": None, **parsed, **{column_name(k): v for k, v in fields.items()}}


class FakeLake:
    """Starts as a faithful copy of the landing database (`copy_of`); `tables`
    can then be changed at will. `meanwhile` runs once, between the comparison
    and the delete: the window in which production keeps writing."""

    def __init__(self, tables, meanwhile=None):
        self.tables = tables
        self.meanwhile = meanwhile
        self.calls: list[tuple[str, list[int]]] = []

    @classmethod
    def copy_of(cls, landing, meanwhile=None):
        by_job = lambda rows: {row["job_id"]: [row] for row in rows}  # noqa: E731
        return cls(
            {
                "job_info": by_job(landing.dicts("SELECT * FROM job_info")),
                "trace": by_job(landing.dicts("SELECT * FROM trace")),
                "mon_jdls": by_job(served_jdl(r) for r in landing.dicts("SELECT * FROM mon_jdls ORDER BY seq")),
            },
            meanwhile,
        )

    def expect(self, job_ids):
        self.expected = list(job_ids)

    def rows(self, landing_table, job_ids):
        assert set(job_ids) <= set(self.expected)
        self.calls.append((landing_table, list(job_ids)))
        if landing_table == "mon_jdls" and self.meanwhile:
            meanwhile, self.meanwhile = self.meanwhile, None
            meanwhile()
        return {j: self.tables[landing_table][j] for j in job_ids if j in self.tables[landing_table]}


@pytest.fixture
def conn(landing):
    """What run() uses: an ordinary connection, NOT in autocommit mode."""
    connection = landing.connect()
    connection.autocommit = False
    yield connection
    connection.close()


def left(landing) -> dict[str, list[int]]:
    return {
        table: [r[0] for r in landing.rows(f"SELECT job_id FROM {table} ORDER BY job_id")]
        for table in ("job_info", "trace", "mon_jdls")
    }


def everywhere(*job_ids) -> dict[str, list[int]]:
    return {table: list(job_ids) for table in ("job_info", "trace", "mon_jdls")}


class TestWhatTheLakeHoldsIsDeleted:
    def test_old_and_identical_in_the_lake_is_deleted(self, landing, conn):
        for job_id in (1, 2, 3):
            add_job(landing, job_id)

        results = run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert results == {t: TableResult(kept=0, deleted=3, unverified=0) for t in results}
        assert left(landing) == everywhere()

    def test_young_jobs_are_untouched_and_the_lake_is_not_even_asked(self, landing, conn):
        add_job(landing, 1, YOUNG)
        lake = FakeLake.copy_of(landing)

        results = run_retention_pass(conn, lake, CUTOFFS)

        assert results == {t: TableResult(kept=0, deleted=0, unverified=0) for t in results}
        assert left(landing) == everywhere(1)
        assert lake.calls == []

    @pytest.mark.parametrize("table", ["job_info", "trace", "mon_jdls"])
    def test_a_row_missing_from_the_lake_keeps_the_whole_job(self, landing, conn, caplog, table):
        add_job(landing, 1)
        add_job(landing, 2)
        lake = FakeLake.copy_of(landing)
        del lake.tables[table][1]

        with caplog.at_level(logging.WARNING):
            results = run_retention_pass(conn, lake, CUTOFFS)

        assert left(landing) == everywhere(1)  # and job 2 is gone
        assert {t: r.unverified for t, r in results.items()} == {
            t: int(t == table) for t in ("job_info", "trace", "mon_jdls")
        }
        assert all((r.kept, r.deleted) == (1, 1) for r in results.values())
        assert "1 not in the lake" in caplog.text and "unverified" in caplog.text

    def test_final_status_that_never_reached_the_lake_keeps_the_job(self, landing, conn, caplog):
        # The bug this module had: the ID was in the lake, so the row with the
        # final status was deleted while the lake said RUNNING.
        add_job(landing, 1, status="RUNNING")
        lake = FakeLake.copy_of(landing)
        landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1")

        with caplog.at_level(logging.WARNING):
            results = run_retention_pass(conn, lake, CUTOFFS)

        assert left(landing) == everywhere(1)
        assert results["job_info"].unverified == 1
        assert "1 differs in status" in caplog.text

    def test_two_lake_rows_for_one_job_prove_nothing(self, landing, conn):
        add_job(landing, 1)
        lake = FakeLake.copy_of(landing)
        lake.tables["job_info"][1] *= 2

        run_retention_pass(conn, lake, CUTOFFS)

        assert left(landing) == everywhere(1)

    def test_jobs_without_a_trace_or_a_jdl_are_deleted_too(self, landing, conn):
        add_job(landing, 1, trace_time=False)
        add_job(landing, 2, jdls=())

        run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing) == everywhere()

    def test_log_names_columns_never_values(self, landing, conn, caplog):
        add_job(landing, 1, jdls=('{\\"User\\": \\"somebody\\"}',))
        lake = FakeLake.copy_of(landing)
        lake.tables["mon_jdls"][1][0]["jdl__user"] = "somebody else"

        with caplog.at_level(logging.DEBUG):
            run_retention_pass(conn, lake, CUTOFFS)

        assert "differs in jdl__user" in caplog.text
        assert "somebody" not in caplog.text


class TestAge:
    def test_trace_timestamp_is_epoch_milliseconds(self, landing, conn):
        add_job(landing, 1, trace_time=CUTOFF - timedelta(minutes=1))
        add_job(landing, 2, trace_time=CUTOFF + timedelta(minutes=1))

        assert select_old_job_ids(conn, CUTOFFS) == [1]

    def test_boundary_is_strict(self, landing, conn):
        add_job(landing, 1, CUTOFF)
        add_job(landing, 2, CUTOFF - timedelta(microseconds=1), trace_time=False)

        assert select_old_job_ids(conn, CUTOFFS) == [2]

    def test_trace_without_a_timestamp_goes_by_its_job(self, landing, conn):
        add_job(landing, 1, trace_time=None)
        add_job(landing, 2, YOUNG, trace_time=None)

        run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing) == everywhere(2)

    def test_old_trace_of_a_job_that_is_active_again_stays(self, landing, conn):
        add_job(landing, 1, YOUNG, trace_time=OLD)

        run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing) == everywhere(1)

    def test_job_ids_need_not_follow_time(self, landing, conn):
        # Found live in July: with old jobs in the MIDDLE of the job_id range,
        # deleting job_info first made mon_jdls lose sight of its own rows.
        old, young = (10, 11, 12, 13, 14), (1, 2, 20, 21, 22)
        for job_id in old:
            add_job(landing, job_id)
        for job_id in young:
            add_job(landing, job_id, YOUNG)

        results = run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert results == {t: TableResult(kept=0, deleted=5, unverified=0) for t in results}
        assert left(landing) == everywhere(*young)


class TestRowsWithoutAJob:
    """A JDL (or an undated trace) without a job_info row: old only below every
    job_id still there (final-review N2)."""

    def test_jdl_whose_job_was_retained_away_is_deleted(self, landing, conn):
        add_job(landing, 100, YOUNG)
        add_jdl(landing, 50)
        add_trace(landing, 51, None)

        run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing) == everywhere(100)

    def test_jdl_whose_job_has_not_arrived_yet_stays(self, landing, conn):
        add_job(landing, 100, YOUNG)
        add_jdl(landing, 150)
        add_trace(landing, 151, None)
        # an old trace does not make the JDL beside it old
        add_jdl(landing, 152)
        add_trace(landing, 152, OLD)

        assert select_old_job_ids(conn, CUTOFFS) == []

    def test_empty_job_info_makes_nothing_old(self, landing, conn):
        add_jdl(landing, 1)

        assert select_old_job_ids(conn, CUTOFFS) == []

    def test_a_job_that_is_held_for_ever_does_not_hold_the_orphans(self, landing, conn):
        add_job(landing, 10)
        add_job(landing, 100, YOUNG)
        add_jdl(landing, 50)
        lake = FakeLake.copy_of(landing)
        lake.tables["job_info"][10][0]["status"] = "other"

        run_retention_pass(conn, lake, CUTOFFS)

        assert left(landing) == {"job_info": [10, 100], "trace": [10, 100], "mon_jdls": [10, 100]}

    def test_trace_goes_by_its_own_timestamp(self, landing, conn):
        add_job(landing, 100, YOUNG)
        add_trace(landing, 150, OLD)
        add_trace(landing, 151, YOUNG)

        assert select_old_job_ids(conn, CUTOFFS) == [150]


class TestWrittenBetweenComparisonAndDelete:
    """final-review N1 (TOCTOU): what changes after it was compared is not what
    was compared, and stays."""

    def run(self, landing, conn, meanwhile):
        return run_retention_pass(conn, FakeLake.copy_of(landing, meanwhile), CUTOFFS)

    def test_job_that_comes_back_keeps_all_its_rows(self, landing, conn):
        add_job(landing, 1)
        add_job(landing, 2)

        self.run(landing, conn, lambda: landing.execute(
            "insert into job_info (job_id, site) values (1, 'CERN') "
            "on conflict (job_id) do update set last_update=now()"
        ))

        assert left(landing) == everywhere(1)

    def test_status_that_arrives_late_keeps_all_rows(self, landing, conn):
        # last_update does not move, so the age alone would not notice.
        add_job(landing, 1, status="RUNNING")

        self.run(landing, conn, lambda: landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1"))

        assert left(landing) == everywhere(1)
        assert landing.rows("SELECT status FROM job_info") == [("DONE",)]

    def test_changed_trace_keeps_the_whole_job(self, landing, conn):
        add_job(landing, 1)
        add_job(landing, 2)

        self.run(landing, conn, lambda: landing.execute("UPDATE trace SET host = 'other' WHERE job_id = 1"))

        assert left(landing) == everywhere(1)

    def test_another_jdl_copy_keeps_the_whole_job(self, landing, conn):
        add_job(landing, 1)
        add_job(landing, 2)

        self.run(landing, conn, lambda: add_jdl(landing, 1, '{\\"TTL\\": \\"7\\"}'))

        assert left(landing) == {"job_info": [1], "trace": [1], "mon_jdls": [1, 1]}

    def test_job_that_comes_back_while_its_rows_are_read_is_not_a_complaint(self, landing, conn, monkeypatch):
        """Its job_info row is read as old, and its new JDL a moment later."""
        add_job(landing, 1)
        add_job(landing, 2, jdls=())
        lake = FakeLake.copy_of(landing)
        read = retention._landing_rows

        def comes_back_after_job_info(conn_, table, job_ids):
            rows = read(conn_, table, job_ids)
            if table == "job_info":
                landing.execute("UPDATE job_info SET last_update = %s WHERE job_id = 2", (NOW,))
                add_jdl(landing, 2)
            return rows

        monkeypatch.setattr(retention, "_landing_rows", comes_back_after_job_info)
        results = run_retention_pass(conn, lake, CUTOFFS)

        assert sum(r.unverified for r in results.values()) == 0
        assert left(landing) == everywhere(2)

    def test_a_collector_that_does_not_stop_writing(self, landing, conn, monkeypatch):
        """Real concurrency: old jobs come back, at any moment of any batch, in
        a transaction of their own. Each one either keeps all its rows or had
        lost all of them before it came back, and no event is ever lost."""
        monkeypatch.setattr(retention, "BATCH_SIZE", 10)
        jobs = range(1, 601)
        for job_id in jobs:
            add_job(landing, job_id)
        lake = FakeLake.copy_of(landing)
        came_back, stop = [], threading.Event()

        def collector():
            rng = random.Random(5)
            with contextlib.closing(landing.connect()) as writer, writer.cursor() as cur:
                while not stop.is_set():
                    job_id = rng.choice(jobs)
                    cur.execute(
                        "insert into job_info (job_id, site) values (%s, 'CERN') "
                        "on conflict (job_id) do update set last_update=now()",
                        (job_id,),
                    )
                    came_back.append(job_id)

        writer = threading.Thread(target=collector)
        writer.start()
        try:
            results = run_retention_pass(conn, lake, CUTOFFS)
        finally:
            stop.set()
            writer.join()

        assert sum(r.unverified for r in results.values()) == 0
        rows = left(landing)
        assert set(rows["job_info"]) == set(came_back)
        assert rows["trace"] == rows["mon_jdls"]  # together or not at all
        kept, lost = set(rows["trace"]), set(came_back) - set(rows["trace"])
        assert kept and lost  # both happened, or this test proves nothing
        bare = landing.rows("SELECT job_id FROM job_info WHERE status IS NULL")
        assert {job_id for (job_id,) in bare} == lost

    def test_job_that_comes_back_before_its_batch_is_not_a_complaint(self, landing, conn, monkeypatch):
        """Selected as old, active again by the time its batch is read: it is
        no longer old, and there is nothing to verify or to alert about."""
        for job_id in (1, 2, 3):
            add_job(landing, job_id)
        add_job(landing, 4, trace_time=False)
        lake = FakeLake.copy_of(landing)
        select = retention.select_old_job_ids

        def then_two_come_back(*args):
            selected = select(*args)
            landing.execute("UPDATE job_info SET last_update = %s WHERE job_id = 2", (NOW,))
            landing.execute("DELETE FROM job_info WHERE job_id = 3")
            landing.execute("INSERT INTO job_info (job_id, site) VALUES (3, 'CERN')")
            add_trace(landing, 4, NOW)
            return selected

        monkeypatch.setattr(retention, "select_old_job_ids", then_two_come_back)
        results = run_retention_pass(conn, lake, CUTOFFS)

        assert sum(r.unverified for r in results.values()) == 0
        assert left(landing)["job_info"] == [2, 3, 4]

    def test_job_row_that_appears_for_an_orphan_keeps_it(self, landing, conn):
        add_job(landing, 100, YOUNG)
        add_jdl(landing, 50)
        add_trace(landing, 50, OLD)

        self.run(landing, conn, lambda: landing.execute("INSERT INTO job_info (job_id, site) VALUES (50, 'CERN')"))

        assert left(landing) == everywhere(50, 100)


class TestSeveralJdlsOfOneJob:
    FIRST, LAST = '{\\"TTL\\": \\"1\\"}', '{\\"TTL\\": \\"2\\"}'

    def test_the_last_one_counts_and_all_are_deleted(self, landing, conn, caplog):
        add_job(landing, 1, jdls=(self.FIRST, self.LAST))
        lake = FakeLake.copy_of(landing)
        assert lake.tables["mon_jdls"][1][0]["jdl__ttl"] == "2"

        with caplog.at_level(logging.WARNING):
            results = run_retention_pass(conn, lake, CUTOFFS)

        assert left(landing) == everywhere()
        assert results["mon_jdls"] == TableResult(kept=0, deleted=2, unverified=0)
        assert "older, different JDL" in caplog.text

    def test_a_lake_that_holds_the_first_one_keeps_the_job(self, landing, conn):
        add_job(landing, 1, jdls=(self.FIRST, self.LAST))
        lake = FakeLake.copy_of(landing)
        lake.tables["mon_jdls"][1][0]["jdl__ttl"] = "1"

        run_retention_pass(conn, lake, CUTOFFS)

        assert left(landing) == {"job_info": [1], "trace": [1], "mon_jdls": [1, 1]}

    def test_last_means_written_last_not_stored_last(self, landing, conn):
        # Space freed by a delete is reused: the newer copy can sit in front.
        for job_id in range(1000, 1200):
            add_jdl(landing, job_id)
        add_job(landing, 1, jdls=(self.FIRST,))
        landing.execute("DELETE FROM mon_jdls WHERE job_id >= 1000")
        landing.execute("VACUUM (TRUNCATE false) mon_jdls")
        add_jdl(landing, 1, self.LAST)
        in_storage_order = [r[0] for r in landing.rows("SELECT full_jdl FROM mon_jdls ORDER BY ctid")]
        assert in_storage_order == [self.LAST, self.FIRST]  # or this test proves nothing

        rows = retention._landing_rows(conn, "mon_jdls", [1])[1]

        assert [r["full_jdl"] for r in rows] == [self.LAST, self.FIRST]


class TestBatches:
    def test_batches_are_small_enough_for_the_pods_memory(self):
        # Measured with 8 KB JDLs: see BATCH_SIZE.
        assert retention.BATCH_SIZE == 2_000

    def test_each_batch_is_its_own_transaction(self, landing, conn, monkeypatch):
        monkeypatch.setattr(retention, "BATCH_SIZE", 2)
        for job_id in (1, 2, 3, 4, 5):
            add_job(landing, job_id)
        lake = FakeLake.copy_of(landing)
        rows = lake.rows

        def fails_in_the_second_batch(table, job_ids):
            if 3 in job_ids:
                raise ConnectionError("lake gone")
            return rows(table, job_ids)

        lake.rows = fails_in_the_second_batch
        with pytest.raises(ConnectionError):
            run_retention_pass(conn, lake, CUTOFFS)

        assert left(landing) == everywhere(3, 4, 5)


class TestTracePlausibilityGuard:
    """review Fix 1c: seconds read as milliseconds decode to 1970, and every
    trace would look old. One bad row must not stop retention, and must not be
    deleted either; a change of unit must stop it."""

    def to_seconds(self, landing, *job_ids):
        landing.execute(
            "UPDATE trace SET laststatuschangetimestamp = laststatuschangetimestamp / 1000 WHERE job_id = ANY(%s)",
            (list(job_ids),),
        )

    @pytest.mark.parametrize("timestamp", [0, -1, 1_790_000_000, 1_790_000_000_000_000, 2**63 - 1])
    def test_one_bad_timestamp_holds_its_own_job_only(self, landing, conn, caplog, timestamp):
        for job_id in (1, 2, 3):
            add_job(landing, job_id)
        landing.execute("UPDATE trace SET laststatuschangetimestamp = %s WHERE job_id = 2", (timestamp,))

        with caplog.at_level(logging.WARNING):
            results = run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing) == everywhere(2)
        assert results["trace"] == TableResult(kept=1, deleted=2, unverified=1)
        assert "2 implausible timestamp" in caplog.text

    def test_a_few_bad_ones_never_become_an_abort(self, landing, conn):
        for job_id in range(1, 41):
            add_job(landing, job_id, OLD if job_id < 10 else YOUNG)
        self.to_seconds(landing, *range(1, 10))  # 9 of 40: many, but fewer than 10

        run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing)["trace"] == list(range(1, 41))

    def test_change_of_unit_aborts_before_anything_is_deleted(self, landing, conn):
        """It shows in the young jobs first, days before one of them is old."""
        for job_id in range(1, 101):
            add_job(landing, job_id, OLD if job_id < 50 else YOUNG)
        for job_id in range(101, 111):
            add_job(landing, job_id, YOUNG)
        self.to_seconds(landing, *range(101, 111))

        with pytest.raises(RetentionAbortError, match="RETENTION ABORT: implausible trace timestamps"):
            run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing) == everywhere(*range(1, 111))

    def test_before_it_shows_in_the_numbers_nothing_wrong_is_deleted(self, landing, conn):
        """First hours after a change of unit: too few rows to abort, each one
        held by itself, whatever its real age."""
        for job_id in range(1, 301):
            add_job(landing, job_id)
        self.to_seconds(landing, *range(1, 11))

        run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing) == everywhere(*range(1, 11))

    def test_held_jobs_never_add_up_to_an_abort(self, landing, conn):
        """Bad rows that nobody has decided about, collected over months, next
        to little traffic."""
        for job_id in range(1, 41):
            add_job(landing, job_id, OLD if job_id <= 30 else YOUNG)
        self.to_seconds(landing, *range(1, 21))

        run_retention_pass(conn, FakeLake.copy_of(landing), CUTOFFS)

        assert left(landing) == everywhere(*range(1, 21), *range(31, 41))

    def test_no_traces_nothing_to_check(self, conn):
        retention.check_trace_plausibility(conn, CUTOFFS)  # must not raise

    def test_lower_bound_is_plausible_upper_bound_is_not(self):
        inside = [PLAUSIBLE_MIN, PLAUSIBLE_MAX - timedelta(milliseconds=1)]
        outside = [PLAUSIBLE_MIN - timedelta(milliseconds=1), PLAUSIBLE_MAX]
        assert all(retention.is_plausible(ms(m.replace(tzinfo=None))) for m in inside)
        assert not any(retention.is_plausible(ms(m.replace(tzinfo=None))) for m in outside)

    def test_run_prints_the_abort_and_exits_1(self, landing, monkeypatch, capsys):
        for job_id in range(20):
            add_job(landing, job_id, YOUNG)
        self.to_seconds(landing, *range(20))
        monkeypatch.setattr(retention, "load_iceberg_catalog", lambda env: None)
        monkeypatch.setattr(retention, "_now", lambda: NOW.replace(tzinfo=timezone.utc))

        assert retention.run(landing.env) == 1
        assert "RETENTION ABORT: implausible trace timestamps" in capsys.readouterr().out


class TestAFewOddJobsAreNoRedNight:
    """One job that can never be verified would turn every night red for good, and a red
    night would mean nothing any more. The held back rows stay all the same."""

    def night(self, landing, monkeypatch, odd: int) -> int:
        """`run-retention` with `odd` old jobs that the lake lacks and three that it has."""
        for job_id in range(1, odd + 4):
            add_job(landing, job_id)
        lake = FakeLake.copy_of(landing)
        for table in lake.tables.values():
            for job_id in range(1, odd + 1):
                del table[job_id]
        monkeypatch.setattr(retention, "IcebergLake", lambda catalog: lake)
        monkeypatch.setattr(retention, "load_iceberg_catalog", lambda env: None)
        monkeypatch.setattr(retention, "_now", lambda: NOW.replace(tzinfo=timezone.utc))
        return retention.run(landing.env)

    @pytest.mark.parametrize("odd, code", [(0, 0), (1, 0), (100, 0), (101, 1)])
    def test_only_more_than_a_hundred_held_back_jobs_fail_the_night(self, landing, monkeypatch, capsys, odd, code):
        assert self.night(landing, monkeypatch, odd) == code
        assert left(landing) == everywhere(*range(1, odd + 1))
        # one line, jobs and not their rows in three tables, a few of them to look at
        first = " job_ids=" + ",".join(str(job_id) for job_id in range(1, min(odd, 10) + 1)) if odd else ""
        assert f"RETENTION held_back={odd} allowed=100{first}\n" in capsys.readouterr().out


class TestSqlDiscipline:
    """No value is ever formatted into SQL ("that's a gen-1 disease")."""

    @pytest.mark.parametrize(
        "sql",
        [
            retention._old_jobs_sql(()),
            retention._old_jobs_sql(("trace_usage", "trace_text")),
            *retention._ROWS_SQL.values(),
            *retention._DELETE_SQL.values(),
        ],
    )
    def test_statements_are_fixed_and_parameterized(self, sql):
        assert "%" in sql and "{" not in sql and "}" not in sql

    @pytest.mark.parametrize("table", ["job_info", "trace", "mon_jdls", "trace_usage", "trace_text"])
    def test_every_delete_names_the_row_version_it_compared(self, table):
        assert "d.ctid = v.c AND d.xmin = v.x" in retention._DELETE_SQL[table]


class TestJobInfoDifferences:
    ROW = dict(
        job_id=1, jdl_set=True, trace_set=True, status="DONE", job_submit_timestamp=5, last_update=OLD, site="CERN"
    )

    @pytest.mark.parametrize(
        "column, lake_value",
        [
            ("status", "RUNNING"),
            ("status", None),
            ("job_submit_timestamp", None),
            ("jdl_set", False),
            ("trace_set", None),
            ("last_update", OLD - timedelta(microseconds=1)),
            ("last_update", None),
            ("site", "GSI"),
        ],
    )
    def test_any_difference_counts(self, column, lake_value):
        assert job_info_differences(self.ROW, {**self.ROW, column: lake_value}) == [column]

    def test_what_was_not_fetched_again_may_be_filled_in_the_lake(self):
        bare = {**self.ROW, "status": None, "job_submit_timestamp": None, "jdl_set": False, "trace_set": False}
        assert job_info_differences(bare, self.ROW) == []
        assert job_info_differences(self.ROW, bare) != []

    EARLIER, LATER = OLD - timedelta(minutes=1), OLD + timedelta(minutes=1)

    @pytest.mark.parametrize(
        "landing, lake, differences",
        [
            # DONE is the end, whatever PostgreSQL says and whenever.
            (("RUNNING", OLD), ("DONE", OLD), []),
            (("RUNNING", EARLIER), ("DONE", OLD), []),
            (("KILLED", OLD), ("DONE", OLD), []),
            (("RUNNING", LATER), ("DONE", OLD), ["last_update"]),
            (("DONE", OLD), ("RUNNING", OLD), ["status"]),
            (("DONE", OLD), ("KILLED", OLD), ["status"]),
            # No status is no news.
            ((None, OLD), ("ERROR_E", OLD), []),
            ((None, EARLIER), ("DONE", OLD), []),
            # Between any two others nothing shows which one is later.
            (("ZOMBIE", OLD), ("ERROR_E", OLD), ["status"]),
            (("RUNNING", EARLIER), ("KILLED", OLD), ["status"]),
            (("RUNNING", LATER), ("KILLED", OLD), ["status", "last_update"]),
            (("ERROR_V", OLD), ("KILLED", OLD), ["status"]),
            (("DONE_WARN", OLD), (None, OLD), ["status"]),
        ],
    )
    def test_when_the_lake_knows_more(self, landing, lake, differences):
        ours = {**self.ROW, "status": landing[0], "last_update": landing[1]}
        theirs = {**self.ROW, "status": lake[0], "last_update": lake[1]}
        assert job_info_differences(ours, theirs) == differences

    def test_a_column_the_lake_does_not_have(self):
        assert job_info_differences({**self.ROW, "new_column": 1}, self.ROW) == ["new_column"]


class TestTraceDifferences:
    ROW = dict(job_id=1, cputime=Decimal("97.531250"), host="wn1", maxrss=None)

    def test_equal(self):
        assert trace_differences(self.ROW, {**self.ROW, "cputime": Decimal("97.5312500000")}) == []

    @pytest.mark.parametrize("column, value", [("host", None), ("maxrss", 5), ("cputime", Decimal("97.53125001"))])
    def test_any_difference_counts_nulls_included(self, column, value):
        assert trace_differences(self.ROW, {**self.ROW, column: value}) == [column]

    @pytest.mark.parametrize(
        "number, served, wrong",
        [
            ("0.12345678901234567", "0.1234567890", "0.1234567891"),
            ("-0.00000000005", "-0.0000000001", "0"),  # rounds away from zero, as PostgreSQL does
            ("99999999999999999.99999999994", "99999999999999999.9999999999", "100000000000000000"),
        ],
    )
    def test_digits_beyond_the_lakes_ten_are_rounded(self, number, served, wrong):
        assert trace_differences({"cputime": Decimal(number)}, {"cputime": Decimal(served)}) == []
        assert trace_differences({"cputime": Decimal(number)}, {"cputime": Decimal(wrong)}) == ["cputime"]

    @pytest.mark.parametrize("mangled", [1, 1.0, True, "1"])
    def test_a_number_that_is_no_longer_a_decimal(self, mangled):
        assert trace_differences({"cputime": Decimal("1")}, {"cputime": mangled}) == ["cputime"]

    def test_numbers_the_lake_cannot_hold(self):
        # NaN is NULL for the consumer; anything else would be a loss.
        assert trace_differences({"cputime": Decimal("NaN")}, {"cputime": None}) == []
        assert trace_differences({"cputime": Decimal("Infinity")}, {"cputime": None}) == ["cputime"]
        assert trace_differences({"cputime": Decimal("1e20")}, {"cputime": None}) == ["cputime"]


class TestJdlDifferences:
    def row(self, jdl):
        return {"job_id": 1, "lpmjobtypeid": "33022", "full_jdl": jdl}

    def test_what_the_pipeline_serves_is_accepted(self):
        landing = self.row(
            '{\\"TTL\\": \\"3600\\", \\"CPUCores\\": 8, \\"Packages\\": [\\"a\\/b\\"], \\"X\\": null, '
            '\\"Nested\\": {\\"k\\": [1, 2.5]}, \\"LPMPASSNAME\\": \\"p\\"}'
        )
        assert jdl_differences(landing, served_jdl(landing)) == []

    @pytest.mark.parametrize(
        "column, value",
        [
            ("jdl__ttl", "3601"),
            ("jdl__ttl", None),
            ("jdl__packages", '["a"]'),
            ("jdl__packages", "not json"),
            ("jdl__lpm_pass_name", None),
            ("lpmjobtypeid", "1"),
            ("lpmjobtypeid", 33022),
            ("lpmjobtypeid", None),
            ("jdl__left_over_from_another_jdl", "x"),
        ],
    )
    def test_any_difference_counts(self, column, value):
        landing = self.row(JDL)
        assert jdl_differences(landing, {**served_jdl(landing), column: value}) == [column]

    @pytest.mark.parametrize(
        "field, served, mangled",
        [
            ("true", "true", "1"),
            ("0", "0", "false"),
            ("1", "1", "1.0"),
            ("[true, 0]", "[true,0]", "[1,false]"),
            ('{\\"a\\": {\\"b\\": [1.5, null]}}', '{"a":{"b":[1.5,null]}}', '{"a":{"b":[1.5,0]}}'),
            ("NaN", "NaN", None),
            ("[NaN, 1]", "[NaN,1]", "[null,1]"),
            ("5", "5", 5),
            ('\\"2026-12-01T10:00:00Z\\"', "2026-12-01T10:00:00Z", datetime(2026, 12, 1, 10)),
            ("[1]", "[1]", datetime(2026, 12, 1, 10)),
        ],
    )
    def test_values_keep_their_type(self, field, served, mangled):
        landing = self.row(f'{{\\"F\\": {field}}}')
        lake = served_jdl(landing)
        assert lake["jdl__f"] == served and jdl_differences(landing, lake) == []
        assert jdl_differences(landing, {**lake, "jdl__f": mangled}) == ["jdl__f"]

    @pytest.mark.parametrize("jdl", ['{"A": 0.12345678901234567890}', '{"A": 1e400}', '{"A": 1, "A": 2}'])
    def test_what_python_cannot_hold_needs_the_original_text(self, jdl):
        landing = self.row(jdl)
        served = served_jdl(landing)
        assert (served["jdl_parse_ok"], served["full_jdl_raw"]) == (True, jdl)
        assert jdl_differences(landing, {**served, "full_jdl_raw": None}) != []

    def test_unparseable_jdl_must_be_there_as_text(self):
        landing = self.row('{\\"TTL\\": oops')
        assert jdl_differences(landing, served_jdl(landing)) == []
        assert jdl_differences(landing, {**served_jdl(landing), "full_jdl_raw": None}) == ["full_jdl_raw"]

    def test_fields_that_share_a_column_need_the_original_text(self):
        landing = self.row('{"CPUCores": "1", "cpuCores": "2"}')
        served = served_jdl(landing)
        assert served["full_jdl_raw"] == landing["full_jdl"]
        assert jdl_differences(landing, served) == []
        assert jdl_differences(landing, {**served, "full_jdl_raw": None}) == ["full_jdl_raw"]

    def test_a_null_does_not_hide_the_value_of_a_field_it_shares_a_column_with(self):
        landing = self.row('{"CPUCores": "1", "cpuCores": null}')
        assert served_jdl(landing)["full_jdl_raw"] == landing["full_jdl"]

    @pytest.mark.parametrize("jdl", ['{"CPUCores": "1", "cpuCores": "2", "TTL": "5"}', '{"TTL": "5", "TTL": "5"}'])
    @pytest.mark.parametrize(
        "column, value",
        [("jdl_parse_ok", False), ("jdl__ttl", None), ("jdl__ttl", "6"), ("jdl__cpu_cores", "3"), ("jdl__other", "x")],
    )
    def test_the_original_text_does_not_excuse_wrong_columns(self, jdl, column, value):
        landing = self.row(jdl)
        served = served_jdl(landing)
        assert served["full_jdl_raw"] == jdl and jdl_differences(landing, served) == []
        assert jdl_differences(landing, {**served, column: value}) == [column]

    def test_columns_next_to_a_jdl_that_does_not_parse(self):
        landing = self.row("{oops")
        served = served_jdl(landing)
        assert jdl_differences(landing, {**served, "jdl__ttl": "5"}) == ["jdl__ttl"]
        assert jdl_differences(landing, {**served, "jdl_parse_ok": True}) == ["jdl_parse_ok"]

    def test_text_left_over_from_another_jdl(self):
        landing = self.row(JDL)
        assert jdl_differences(landing, {**served_jdl(landing), "full_jdl_raw": "{oops"}) == ["full_jdl_raw"]

    @pytest.mark.parametrize("seed", range(5))
    def test_hostile_jdls_are_parsed_and_verified_without_an_exception(self, seed):
        """What the pipeline makes of any text is recognized, and any single
        change of it is noticed."""
        rng = random.Random(seed)
        for jdl in hostile_jdls(seed, 1500):
            landing = self.row(jdl)
            served = served_jdl(landing)
            assert all(value is None or type(value) in (str, bool, int) for value in served.values())
            json.dumps(served, ensure_ascii=False).encode()  # can be written
            assert jdl_differences(landing, served) == []
            column = rng.choice([name for name in served if name not in ("job_id", "full_jdl")])
            assert jdl_differences(landing, {**served, column: "something else"}) == [column]
            if served["full_jdl_raw"] is None and served[column] is not None:
                assert jdl_differences(landing, {**served, column: None}) == [column]


def test_lake_rows_as_dictionaries():
    import pyarrow as pa

    texts = [None, "", "a", "a", "é \x00", None, "b"] * 200
    rows = pa.table(
        {
            "job_id": pa.array(range(1400), pa.int64()),
            "text": pa.array(texts, pa.string()),
            "large": pa.array(texts[::-1], pa.large_string()),
            "same": pa.array(["x"] * 1400),
            "none": pa.nulls(1400, pa.string()),
            "number": pa.array([None, Decimal("1.5")] * 700, pa.decimal128(38, 10)),
        }
    )
    for part in (rows, rows.slice(3, 11), pa.concat_tables([rows.slice(700, 5), rows.slice(1, 2)]), rows.slice(0, 0)):
        assert list(retention._as_dicts(part)) == part.to_pylist()


class TestTableResultAndSummary:
    def test_table_result_addition_sums_fields(self):
        a = TableResult(kept=1, deleted=2, unverified=1)
        b = TableResult(kept=3, deleted=4, unverified=3)
        assert a + b == TableResult(kept=4, deleted=6, unverified=4)

    def test_format_summary_matches_brief_format(self):
        total = TableResult(kept=3, deleted=7, unverified=3)
        assert format_summary(total) == "RETENTION kept=3 deleted=7 unverified=3"

    def test_exit_code_zero_when_no_unverified(self):
        assert exit_code(TableResult(kept=0, deleted=5, unverified=0)) == 0

    def test_exit_code_goes_by_the_number_of_jobs_held_back(self):
        held = lambda n: TableResult(kept=n, deleted=5, unverified=n, held=frozenset(range(n)))  # noqa: E731
        assert exit_code(held(100)) == 0
        assert exit_code(held(101)) == 1

    def test_tables_map_to_the_names_dlt_writes(self):
        assert retention.LAKE_TABLES == {
            "job_info": "alice.job_info",
            "trace": "alice.trace",
            "mon_jdls": "alice.mon_jdls_parsed",
            "trace_usage": "alice.trace_usage",
            "trace_text": "alice.trace_text",
        }
