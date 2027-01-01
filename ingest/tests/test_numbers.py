"""The numbers each step writes into its row of the logbook (runs.py): what they are called and what they count,
on loads, a retention and a check that run for real."""

from __future__ import annotations

import contextlib
from datetime import timedelta

import pytest
import requests
from test_completeness import NIGHT, Trino, check, job, old_job  # noqa: F401
from test_events import change, day, history  # noqa: F401  (history: a fixture)
from test_ingest import JDL, NOW, add_jdl, add_job, clock, nightly  # noqa: F401  (clock: autouse)
from test_retention import CUTOFFS, FakeLake
from test_trace_text import OLD, add_row, add_text, old_jobs, text_table  # noqa: F401  (text_table: a fixture)
from test_trace_usage import add_usage, usage_table  # noqa: F401  (usage_table: a fixture)

from alice_ingest import events, maintenance, pipeline, retention, runs, views
from alice_ingest import lake as lake_tables

JOB_TABLES = ("job_info", "trace", "mon_jdls_parsed")


def counted(landing, call) -> dict:
    """The numbers of one step, from its row: what `call` has counted."""
    with runs.book("a-step", landing.env) as book:
        book.code = call()
    (stored,) = landing.rows("SELECT numbers FROM pipeline_runs ORDER BY started_at DESC LIMIT 1")
    assert stored[0] == book.numbers
    return book.numbers


def loaded(landing, lake, **env) -> dict:
    return counted(landing, lambda: nightly(landing, lake, **env) or 0)


def files_of(lake, table) -> list:
    return [task.file for task in lake.catalog().load_table(f"alice.{table}").scan().plan_files()]


class TestLoad:
    def test_a_first_load_and_a_second_reading_of_the_same(self, landing, lake):
        for job_id in (1, 2, 3):
            add_job(landing, job_id)
        first = loaded(landing, lake)
        for table in JOB_TABLES:
            found = first[table]
            assert (found["rows"], found["there_already"], found["slices"]) == (3, 0, 1), table
            files = files_of(lake, table)
            assert found["files_written"] == len(files)
            assert found["bytes_written"] == sum(file.file_size_in_bytes for file in files)
            assert (found["files_replaced"], found["bytes_replaced"]) == (0, 0)
        assert first["mon_jdls_parsed"]["unparsed"] == 0

        replaced = {table: sum(file.file_size_in_bytes for file in files_of(lake, table)) for table in JOB_TABLES}
        again = loaded(landing, lake, INGEST_REREAD_SINCE=str(NOW - timedelta(days=2)))
        for table in JOB_TABLES:
            found = again[table]
            assert (found["rows"], found["there_already"]) == (3, 3), table
            assert found["files_replaced"] >= 1
            assert found["bytes_replaced"] == replaced[table]

    def test_a_status_of_the_lake_that_is_kept(self, landing, lake):
        add_job(landing, 1)
        loaded(landing, lake)
        landing.execute("UPDATE job_info SET status = 'RUNNING' WHERE job_id = 1")
        assert loaded(landing, lake)["job_info"]["done_kept"] == 1

    def test_a_description_that_does_not_parse(self, landing, lake):
        add_job(landing, 1)
        add_job(landing, 2)
        landing.execute("UPDATE mon_jdls SET full_jdl = '{' WHERE job_id = 2")
        assert loaded(landing, lake)["mon_jdls_parsed"]["unparsed"] == 1

    def test_slices(self, landing, lake, monkeypatch):
        monkeypatch.setattr(pipeline, "SLICE_ROWS", dict.fromkeys(pipeline.SLICE_ROWS, 2))
        for job_id in range(1, 6):
            add_job(landing, job_id)
        found = loaded(landing, lake)
        for table in JOB_TABLES:
            assert (found[table]["slices"], found[table]["rows"]) == (3, 5), table

    def test_a_killed_slice_counts_once(self, landing, lake):
        for job_id in (1, 2, 3):
            add_job(landing, job_id)
        assert lake.killed(landing.env, NOW, "files", 1, "job_info") is None
        found = loaded(landing, lake)
        assert (found["job_info"]["rows"], found["job_info"]["there_already"]) == (3, 0)

    def test_a_pass_that_goes_on_where_a_killed_one_stopped(self, landing, lake, monkeypatch):
        monkeypatch.setattr(pipeline, "SLICE_ROWS", dict.fromkeys(pipeline.SLICE_ROWS, 2))
        for job_id in range(1, 6):
            add_job(landing, job_id)
        assert lake.killed(landing.env, NOW, "slice", 1, "job_info") is None
        found = loaded(landing, lake)
        assert found["job_info"]["resumed"] == 1
        assert found["job_info"]["rows"] == 3  # the first two are in the lake already
        assert "resumed" not in found["trace"]

    def test_the_transactions_are_noted_once_a_table(self, landing, lake, monkeypatch):
        """At the first slice of the run, not of each slice or of the pass after a killed run's."""
        monkeypatch.setattr(pipeline, "SLICE_ROWS", dict.fromkeys(pipeline.SLICE_ROWS, 2))
        add_job(landing, 1)
        loaded(landing, lake)
        for job_id in range(2, 7):
            add_job(landing, job_id)
        assert lake.killed(landing.env, NOW, "slice", 1, "job_info") is None
        noted, put = [], runs.put
        monkeypatch.setattr(runs, "put", lambda table, name, value: noted.append((table, name)) or put(table, name, value))
        loaded(landing, lake)
        for table in JOB_TABLES:
            assert noted.count((table, "xids_since_last_load")) == 1, table

    def test_the_transactions_since_the_last_load(self, landing, lake):
        add_job(landing, 1)
        loaded(landing, lake)
        add_job(landing, 2)
        found = loaded(landing, lake)
        assert found["job_info"]["xids_since_last_load"] > 0
        assert "caught_up" not in found["job_info"]

    def test_a_read_again_after_a_failover(self, landing, lake, postgres):
        add_job(landing, 1)
        loaded(landing, lake)
        landing.close()
        postgres.copy_to_replica()
        postgres.fail_over()
        found = loaded(landing, lake)
        assert found["job_info"]["caught_up"] == 1
        assert "xids_since_last_load" not in found["job_info"]  # after a failover they say nothing


def test_a_count_that_fails_after_the_commit_fails_nothing(landing, lake, monkeypatch):
    """The rows are in the lake when they are counted: a column of another type than expected must not turn
    the load red."""
    import pyarrow as pa
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, StringType

    monkeypatch.setattr(runs, "STRICT", False)
    lake.catalog().create_namespace_if_not_exists("alice")
    fields = (NestedField(1, "job_id", LongType()), NestedField(2, "jdl_parse_ok", StringType()))
    table = lake.catalog().create_table("alice.mon_jdls_parsed", schema=Schema(*fields))
    data = pa.table({"job_id": pa.array([1], pa.int64()), "jdl_parse_ok": ["yes"]})
    found = counted(landing, lambda: lake_tables.replace_rows(table, data) or 0)
    assert len(lake.rows("mon_jdls_parsed")) == 1
    assert found["mon_jdls_parsed"]["rows"] == 1 and "unparsed" not in found["mon_jdls_parsed"]


def test_nothing_is_reckoned_between_a_commit_and_what_follows_it(landing, lake, monkeypatch):
    order = []
    reckon, snapshot = runs.reckon, lake_tables._snapshot
    monkeypatch.setattr(runs, "reckon", lambda what: order.append("reckoned") or reckon(what))
    monkeypatch.setattr(lake_tables, "_snapshot", lambda *a, **kw: order.append("commit") or snapshot(*a, **kw))
    add_job(landing, 1)
    nightly(landing, lake)
    add_job(landing, 2)
    order.clear()
    with runs.book("run-nightly", landing.env):
        nightly(landing, lake, INGEST_REREAD_SINCE=str(NOW - timedelta(days=2)))
    # for each of the three tables: the descriptions that do not parse (one), the bytes written and replaced
    commits = [i for i, what in enumerate(order) if what == "commit"]
    assert len(commits) == 3 and order.count("reckoned") == 7, order
    assert order[-1] == "commit", order


class TestRetention:
    def run(self, landing) -> dict:
        return counted(landing, lambda: pipeline.run_retention(landing.env))

    def test_kept_deleted_and_held_back(self, landing, lake):
        old_jobs(landing, 1, 2, 3)
        add_jdl(landing, 1, JDL % "2")  # two of one job: the older one is superseded
        nightly(landing, lake)
        landing.execute("UPDATE job_info SET status = 'ERROR_V' WHERE job_id = 3")  # the lake's DONE stands
        landing.execute("UPDATE trace SET host = 'another' WHERE job_id = 2")  # not what the lake has
        found = self.run(landing)
        assert found["trace"] == {"kept": 1, "deleted": 2, "unverified": 1}
        assert found["job_info"] == {"kept": 1, "deleted": 2, "unverified": 0, "done_kept": 1}
        assert found["mon_jdls"]["superseded"] == 1
        assert found[""] == {"old_jobs": 3, "held_back": 1}

    def test_a_job_that_changes_while_it_is_compared(self, landing, monkeypatch):
        old_jobs(landing, 1, 2)

        def write():
            landing.execute("UPDATE job_info SET site = site WHERE job_id = 1")  # a new row version

        lake = FakeLake.copy_of(landing, write)

        def go():
            with contextlib.closing(landing.connect()) as conn:
                conn.autocommit = False
                retention.run_retention_pass(conn, lake, CUTOFFS)
            return 0

        found = counted(landing, go)
        assert found[""]["changed_meanwhile"] == 1
        assert found["job_info"]["deleted"] == 1

    def test_an_abort(self, landing, lake):
        for job_id in range(1, 21):
            add_job(landing, job_id)
        landing.execute("UPDATE trace SET laststatuschangetimestamp = 1790000000")  # seconds, not milliseconds
        assert self.run(landing)[""] == {"aborted": 1}


class TestHistory:
    def test_rows_days_and_what_stays_in_the_lake(self, history, landing, lake):
        for job_id in (1, 2):
            change(landing, job_id, day(1) + timedelta(hours=job_id))
        change(landing, 1, day(0))
        found = counted(landing, lambda: pipeline.run_events(landing.env))
        assert found["job_status_changes"] == {
            "rows": 3, "kept_from_lake": 0, "days_replaced": 2, "days_in_landing": 2,
            "files_written": 2, "files_replaced": 0,
            "bytes_written": sum(file.file_size_in_bytes for file in files_of(lake, "job_status_changes")),
            "bytes_replaced": 0,
        }  # fmt: skip
        found = counted(landing, lambda: pipeline.run_events(landing.env))["job_status_changes"]
        assert found == {"days_replaced": 0, "days_in_landing": 2}  # nothing new: nothing written

        landing.execute("DELETE FROM job_status_changes WHERE job_id = 2")
        change(landing, 3, day(1) + timedelta(hours=3))
        found = counted(landing, lambda: pipeline.run_events(landing.env))["job_status_changes"]
        assert (found["rows"], found["kept_from_lake"], found["days_replaced"]) == (2, 1, 1)

    def test_a_table_that_fails(self, history, landing, lake, monkeypatch):
        change(landing, 1, day(0))

        def broken(*args):
            raise RuntimeError("no")

        monkeypatch.setattr(events, "_read_landing", broken)
        found = counted(landing, lambda: pipeline.run_events(landing.env))
        assert found["job_status_changes"]["failed"] == 1


def test_texts_that_are_not_loaded(text_table, landing, lake):
    add_job(landing, 1)
    add_job(landing, 2)
    add_text(landing, 1)
    add_row(landing, 2, b"not packed", "0" * 32)
    found = counted(landing, lambda: lake.fresh_pod() or pipeline.run_texts(landing.env))
    assert found["trace_text"]["not_loaded"] == 1
    assert (found["trace_text"]["rows"], found["trace_text"]["slices"]) == (1, 1)


class TestCheck:
    @pytest.fixture
    def trino(self, landing, lake):
        return Trino(landing, lake)

    def checked(self, landing, trino, monkeypatch, now=NIGHT + timedelta(minutes=20)) -> tuple[int, dict]:
        code = []
        found = counted(landing, lambda: code.append(check(trino, monkeypatch, now=now)) or code[0])
        return code[0], found

    def test_what_is_asked_missing_and_old(self, text_table, landing, lake, trino, monkeypatch):
        """Jobs 1 and 2 had their last event days ago, job 3 an hour before the night; job 4 is not loaded. A trace
        and a JDL are asked for only a day after their job's last event."""
        for job_id in (1, 2):
            old_job(landing, job_id)
            add_text(landing, job_id)
        job(landing, 3)
        nightly(landing, lake)
        lake.fresh_pod()
        assert pipeline.run_texts(landing.env) == 0
        old_job(landing, 4)
        code, found = self.checked(landing, trino, monkeypatch)
        assert code == maintenance.EXIT_BAD
        assert (found["job_info"]["asked"], found["job_info"]["missing"]) == (4, 1)
        for table in ("trace", "mon_jdls_parsed"):
            assert (found[table]["asked"], found[table]["missing"]) == (3, 1), table
        assert "mon_jdls" not in found
        assert found["job_info"]["older_in_lake"] == 0
        assert (found["trace_text"]["asked"], found["trace_text"]["missing"]) == (2, 0)
        judged = found["mon_jdls_parsed"]
        assert (judged["judged"], judged["unreadable"], judged["empty"]) == (3, 0, 0)
        assert (found["trace_text"]["withheld"], found["trace_text"]["not_made"]) == (0, 0)
        # job 1 had its last event an hour before the night, and the check is 20 minutes into it
        assert found["job_info"]["newest_row_age_seconds"] == 80 * 60
        assert found["trace"]["newest_row_age_seconds"] == 80 * 60
        assert "committed_age_seconds" in found["job_info"]

        for table in ("job_info", "trace", "mon_jdls_parsed", "trace_text"):
            files = files_of(lake, table)
            assert found[table]["lake_rows"] == len(lake.rows(table)) == (2 if table == "trace_text" else 3)
            assert found[table]["lake_files"] == len(files)
            assert found[table]["lake_bytes"] == sum(file.file_size_in_bytes for file in files)
            assert found[table]["lake_snapshots"] == len(lake.catalog().load_table(f"alice.{table}").metadata.snapshots)

    def test_the_history(self, history, landing, lake, trino, monkeypatch):
        add_job(landing, 1)
        change(landing, 1, day(1) + timedelta(hours=1), "DONE")
        nightly(landing, lake)
        assert pipeline.run_events(landing.env) == 0
        landing.execute("UPDATE job_status_changes SET written_at = %s", (day(1),))
        _, found = self.checked(landing, trino, monkeypatch)
        history_ = found["job_status_changes"]
        assert (history_["rows_landing"], history_["rows_lake"], history_["days_lacking"]) == (1, 1, 0)

    def test_complete_against_cern(self, history, landing, lake, trino, monkeypatch, capsys):
        """Of the jobs that ended DONE on the last whole day, one of each kind: one that ran and is in the lake,
        a master by its status, a master split before the history began (neither a host nor STARTED), one that
        ran and is not there, and one that is in the lake though neither a host nor STARTED is in its history
        (it ran before the history began)."""
        yesterday = day(1) + timedelta(hours=5)
        for job_id in (1, 4):
            change(landing, job_id, yesterday, "STARTED", host="wn1")
            change(landing, job_id, yesterday + timedelta(hours=1), "DONE", 5, host="wn1")
        change(landing, 2, day(2), "SPLIT", 2, host=None)
        change(landing, 2, yesterday, "DONE", 5, host="wn1")
        change(landing, 3, yesterday, "DONE", 5, host=None)
        change(landing, 8, yesterday, "DONE", 5, host=None)
        change(landing, 5, yesterday, "STARTED", host="wn1")  # not ended
        change(landing, 6, day(2), "DONE", 5)  # ended the day before
        change(landing, 7, day(0) + timedelta(hours=1), "DONE", 5)  # and after the day
        add_job(landing, 1)
        add_job(landing, 8)
        nightly(landing, lake)
        assert pipeline.run_events(landing.env) == 0
        capsys.readouterr()

        code, found = self.checked(landing, trino, monkeypatch)
        # ended = with a row (1 and 8) + masters (2 and 3) + without a row (4)
        of_cern = found["job_info"]
        assert (of_cern["done"], of_cern["done_masters"], of_cern["done_without_a_row"]) == (5, 2, 1)
        assert f"CERN day={day(1).date()} done=5 done_masters=2 done_without_a_row=1" in capsys.readouterr().out

    def test_the_numbers_alone_never_turn_it_red(self, landing, lake, trino, monkeypatch, capsys):
        job(landing, 1)
        nightly(landing, lake)
        asked = trino.run

        def run(sql, **told):
            if "$files" in sql or "job_status_changes" in sql and "SPLIT" in sql:
                raise requests.exceptions.ConnectionError("refused")
            return asked(sql)

        trino.run = run
        code, found = self.checked(landing, trino, monkeypatch)
        assert code == 0
        assert "lake_rows" not in found["job_info"]
        assert "SIZE" in capsys.readouterr().out  # said, at the least


class TestCompanions:
    """Of the traces asked for on the last whole day, those without their row of the course or of the text."""

    YESTERDAY = day(1) + timedelta(hours=12)

    @pytest.fixture
    def read_at(self, landing):
        landing.execute("ALTER TABLE job_info ADD COLUMN trace_read_at timestamptz")

    def trace(self, landing, job_id, at=YESTERDAY, usage: int | None = 2, text: bool = True):
        job(landing, job_id)
        landing.execute("UPDATE job_info SET trace_read_at = %s WHERE job_id = %s", (at, job_id))
        if usage is not None:
            add_usage(landing, job_id, lines=usage)
        if text:
            add_text(landing, job_id)

    def load(self, landing, lake):
        nightly(landing, lake)
        lake.fresh_pod()
        assert pipeline.run_texts(landing.env) == 0

    def counted_by_the_check(self, landing, lake, monkeypatch) -> dict:
        trino = Trino(landing, lake)
        found = counted(landing, lambda: check(trino, monkeypatch) and 0)
        return found.get("trace", {})

    def of_companions(self, found: dict) -> dict:
        names = ("traces", "without_usage", "usage_without_lines", "without_text")
        return {name: found[name] for name in names if name in found}

    def test_as_the_collectors_own_queries_count_them(
        self, read_at, usage_table, text_table, landing, lake, monkeypatch, capsys
    ):
        for job_id in (1, 5_000_000_007):  # far apart: two portions, added up
            self.trace(landing, job_id)
        self.trace(landing, 2, usage=0)  # never measured: a row with empty lists
        self.trace(landing, 3, usage=None)
        self.trace(landing, 4, text=False)
        self.trace(landing, 5, at=day(2) + timedelta(hours=23), usage=None, text=False)  # asked for the day before
        self.trace(landing, 6, at=day(0) + timedelta(hours=1), usage=None, text=False)  # and after the day
        self.trace(landing, 7, usage=None, text=False)
        landing.execute("DELETE FROM trace WHERE job_id = 7")  # asked for, and no row of trace
        self.load(landing, lake)
        capsys.readouterr()
        found = self.counted_by_the_check(landing, lake, monkeypatch)
        assert self.of_companions(found) == {
            "traces": 5, "without_usage": 1, "usage_without_lines": 1, "without_text": 1,
        }  # fmt: skip
        line = f"COMPANIONS day={day(1).date()} traces=5 without_usage=1 (20.0%) usage_without_lines=1 (25.0%) without_text=1 (20.0%)"
        assert line in capsys.readouterr().out

    def test_a_table_that_the_lake_lacks_costs_only_its_own_numbers(
        self, read_at, usage_table, landing, lake, monkeypatch
    ):
        self.trace(landing, 1, text=False)
        nightly(landing, lake)
        found = self.counted_by_the_check(landing, lake, monkeypatch)
        assert self.of_companions(found) == {"traces": 1, "without_usage": 0, "usage_without_lines": 0}

    def test_a_lake_that_does_not_say_when_they_were_read(self, landing, lake, monkeypatch, capsys):
        job(landing, 1)
        nightly(landing, lake)
        trino = Trino(landing, lake)
        assert check(trino, monkeypatch) == 0  # never red
        assert "COMPANIONS NOT COUNTED" in capsys.readouterr().out

    def test_no_trace_read_that_day(self, read_at, landing, lake, monkeypatch, capsys):
        job(landing, 1)
        nightly(landing, lake)
        found = self.counted_by_the_check(landing, lake, monkeypatch)
        assert found["traces"] == 0
        assert f"COMPANIONS day={day(1).date()} traces=0\n" in capsys.readouterr().out


class TestMaintenance:
    def test_the_sizes_before_and_after(self, landing, monkeypatch):
        from test_maintenance import ScriptedTrinoClient, _NotCut

        size = maintenance.size_query("job_info")
        keep = "retention_threshold => '7d'"
        client = ScriptedTrinoClient(
            {
                "SHOW TABLES FROM lake.alice": [[["job_info"]]],
                size: [[[10, 5, 1000, 7]], [[10, 1, 900, 3]]],
                "ALTER TABLE lake.alice.job_info EXECUTE optimize": [[]],
                f"ALTER TABLE lake.alice.job_info EXECUTE expire_snapshots({keep})": [[]],
                f"ALTER TABLE lake.alice.job_info EXECUTE remove_orphan_files({keep})": [[]],
            }
        )
        monkeypatch.setattr(maintenance, "TrinoClient", lambda base_uri: client)
        monkeypatch.setattr(maintenance, "load_iceberg_catalog", lambda env: _NotCut())
        monkeypatch.setenv("MAINTENANCE_FORCE", "1")
        found = counted(
            landing, lambda: maintenance.run_trino({"TRINO_URI": "http://trino", "MAINTENANCE_FORCE": "1"})
        )
        assert not [sql for sql in client.statements if sql.startswith("SELECT count(*)")]  # asked once, not twice
        assert found["job_info"] == {
            "lake_rows_before": 10, "lake_files_before": 5, "lake_bytes_before": 1000, "lake_snapshots_before": 7,
            "lake_rows": 10, "lake_files": 1, "lake_bytes": 900, "lake_snapshots": 3,
        }  # fmt: skip

    def test_snapshots_expired(self, landing, lake, monkeypatch):
        monkeypatch.setattr(maintenance, "load_iceberg_catalog", lambda env: lake.catalog())
        add_job(landing, 1)
        nightly(landing, lake)
        add_job(landing, 2)
        nightly(landing, lake)
        found = counted(landing, lambda: maintenance.run({**landing.env, "MAINTENANCE_OLDER_THAN_DAYS": "-1000"}))
        assert found["job_info"]["snapshots_expired"] == 1


class TestViews:
    def test_unmapped_unseen_and_how_many(self, landing, monkeypatch):
        from test_views import _known_live_rows

        columns = {table: _known_live_rows(spec) for table, spec in views.TABLE_SPECS.items()}
        columns["mon_jdls_parsed"] = [r for r in columns["mon_jdls_parsed"] if r[0] != "jdl__hy_train"]
        columns["mon_jdls_parsed"] += [["jdl__new_field", "varchar", "", None], ["surprise", "varchar", "", None]]

        class Client:
            def __init__(self, base_uri=None):
                pass

            def run(self, sql, poll_interval=1.0, missing_ok=False):
                return next((rows for table, rows in columns.items() if sql == f"SHOW COLUMNS FROM lake.alice.{table}"), [])

        monkeypatch.setattr(views, "TrinoClient", Client)
        env = {"TRINO_URI": "http://trino:8080", "APPLY_VIEWS_ALLOW_UNSEEN": "true"}
        found = counted(landing, lambda: views.run(env))
        assert found["mon_jdls_parsed"] == {"unmapped": 2, "unseen": 1}
        assert found["job_info"] == {"unmapped": 0, "unseen": 0}
        assert found[""] == {"views": len(views.TABLE_SPECS)}

        columns["mon_jdls_parsed"] = _known_live_rows(views.TABLE_SPECS["mon_jdls_parsed"])
        found = counted(landing, lambda: views.run({"TRINO_URI": "http://trino:8080"}))
        assert found["mon_jdls_parsed"] == {"unmapped": 0, "unseen": 0}
        assert found[""] == {"views": len(views.TABLE_SPECS)}

    @pytest.mark.parametrize("env", [{}, {"APPLY_VIEWS_ALLOW_UNSEEN": "true"}], ids=["strict columns", "unseen allowed"])
    def test_what_was_applied_and_what_no_job_has_had(self, landing, monkeypatch, env):
        from test_views import _known_live_rows

        columns = {table: _known_live_rows(spec) for table, spec in views.TABLE_SPECS.items()}
        passthrough = views.TABLE_SPECS["mon_jdls_parsed"].passthrough
        gone = next(name for name in passthrough if name.startswith("jdl__"))
        columns["mon_jdls_parsed"] = [r for r in columns["mon_jdls_parsed"] if r[0] not in ("jdl__hy_train", gone)]
        applied = []

        class Client:
            def __init__(self, base_uri=None):
                pass

            def run(self, sql, poll_interval=1.0, missing_ok=False):
                if sql.startswith("CREATE OR REPLACE VIEW"):
                    if len(applied) == 2:
                        raise views.TrinoQueryError("no more")
                    applied.append(sql)
                return next((rows for t, rows in columns.items() if sql == f"SHOW COLUMNS FROM lake.alice.{t}"), [])

        monkeypatch.setattr(views, "TrinoClient", Client)
        failed = []

        def apply():
            try:
                views.run({"TRINO_URI": "http://trino:8080", **env})
            except views.TrinoQueryError:
                failed.append(True)
            return 1

        found = counted(landing, apply)
        assert found["mon_jdls_parsed"]["unseen"] == 2  # a contract field and a column beside the contract
        # without APPLY_VIEWS_ALLOW_UNSEEN a column that is missing stops every view before the first
        assert found[""] == {"views": 2 if env else 0}
        assert bool(failed) == bool(env)
