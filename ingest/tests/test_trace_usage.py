"""`trace_usage`: the course of each job's CPU, memory and disk, lists of one value
for each line of its trace. The fetcher makes the table and writes a row with
every row of `trace`; `landing` can be without it."""

from __future__ import annotations

import contextlib
import logging
import math
from ctypes import c_float
from datetime import timedelta

import pytest
from test_completeness import QUIET_BEFORE, Trino, check, job, old_job
from test_ingest import NOW, add_job, clock, nightly  # noqa: F401  (clock: autouse)
from test_retention import CUTOFFS, FakeLake

from alice_ingest import completeness, pipeline, retention
from alice_ingest.contract_columns import TRACE_USAGE_LATER
from alice_ingest.views import TrinoQueryError

# As the collector makes it (cern-jobs-collector, files/job-tables.sql).
DDL = """CREATE TABLE trace_usage (
  job_id bigint PRIMARY KEY,
  run_seconds integer[] NOT NULL,
  core_seconds integer[] NOT NULL,
  cpu_percent real[] NOT NULL,
  cpu_seconds real[] NOT NULL,
  memory_percent real[] NOT NULL,
  rss_mb real[] NOT NULL,
  virtual_mb real[] NOT NULL,
  disk_mb integer[] NOT NULL
)"""


@pytest.fixture
def usage_table(landing):
    landing.execute(DDL)


def add_usage(landing, job_id, lines=2):
    """A row as the fetcher writes it: empty lists where a trace has no line of the course."""
    run = [600 * (line + 1) for line in range(lines)]
    landing.execute(
        "INSERT INTO trace_usage VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (job_id, run, [8 * seconds for seconds in run], [99.7] * lines, [100.1] * lines, [1.1] * lines,
         [2048.3] * lines, [4000.7] * lines, [12] * lines),
    )


def usage(lake):
    return {row["job_id"]: row for row in lake.rows("trace_usage")}


OLD = NOW - timedelta(days=20)  # past retention
# What a list can hold beside ordinary numbers: (a list of integers, a list of reals).
ODD = {
    "NULL among integers": ("{600,NULL}", "{99.7,1}"),
    "NULL among reals": ("{600,1200}", "{99.7,NULL}"),
    "NaN": ("{600,1200}", "{NaN,1}"),
    "infinity": ("{600,1200}", "{Infinity,-Infinity}"),
    "minus zero": ("{600,1200}", "{-0.0,1}"),
    "the smallest and the largest": ("{600,2147483647}", "{1e-45,3.4028235e38}"),
}


def add_odd_jobs(landing):
    """An old job for each of ODD, with its lists in every column."""
    for job_id, (integers, reals) in enumerate(ODD.values(), start=1):
        add_job(landing, job_id, last_update=OLD)
        landing.execute(
            "INSERT INTO trace_usage VALUES (%(job_id)s, %(i)s, %(i)s, %(r)s, %(r)s, %(r)s, %(r)s, %(r)s, %(i)s)",
            {"job_id": job_id, "i": integers, "r": reals},
        )


def as_real(values):
    """A list of reals as 32 bits have it; NaN as a word, which equals itself."""
    return [v if v is None else "NaN" if math.isnan(v) else c_float(v).value for v in values]


class TestLoad:
    def test_lists_reach_the_lake_and_a_replaced_row_is_replaced(self, usage_table, landing, lake, monkeypatch):
        monkeypatch.setitem(pipeline.SLICE_ROWS, "trace_usage", 2)
        for job_id, lines in ((1, 2), (2, 1), (3, 0), (4, 3), (5, 2)):
            add_job(landing, job_id)
            add_usage(landing, job_id, lines)
        nightly(landing, lake)
        rows = usage(lake)
        assert {job_id: row["run_seconds"] for job_id, row in rows.items()} == {
            1: [600, 1200], 2: [600], 3: [], 4: [600, 1200, 1800], 5: [600, 1200]
        }
        assert rows[1]["core_seconds"] == [4800, 9600]
        assert rows[1]["rss_mb"] == pytest.approx([2048.3, 2048.3])

        landing.execute("DELETE FROM trace_usage WHERE job_id = 1")  # to write the row anew, as a whole
        add_usage(landing, 1, 4)
        nightly(landing, lake)
        assert len(lake.rows("trace_usage")) == 5
        assert usage(lake)[1]["run_seconds"] == [600, 1200, 1800, 2400]

    def test_odd_values_in_the_lists_reach_the_lake(self, usage_table, landing, lake):
        """One that could not be loaded would stop the night's load, and every one after it."""
        add_odd_jobs(landing)
        nightly(landing, lake)
        served = usage(lake)
        for row in landing.dicts("SELECT * FROM trace_usage"):
            lists = served[row["job_id"]]
            assert lists["run_seconds"] == row["run_seconds"]
            assert as_real(lists["cpu_percent"]) == as_real(row["cpu_percent"])

    def test_a_table_that_appears_during_the_load_is_read_that_night(self, landing, lake, monkeypatch):
        """Or `check-freshness`, right after, would find its rows in landing and not in the lake."""
        load = pipeline._load_table

        def then_the_collector_comes(pipe, build, pg_url, env):
            load(pipe, build, pg_url, env)
            if build is pipeline.build_mon_jdls_resource:
                landing.execute(DDL)
                add_usage(landing, 1)

        monkeypatch.setattr(pipeline, "_load_table", then_the_collector_comes)
        add_job(landing, 1)
        nightly(landing, lake)
        assert set(usage(lake)) == {1}

    def test_the_table_in_the_lake(self, usage_table, landing, lake):
        add_job(landing, 1)
        add_usage(landing, 1)
        nightly(landing, lake)
        table = lake.catalog().load_table("alice.trace_usage")
        assert {field.name: str(field.field_type) for field in table.schema().fields} == {
            "job_id": "long",
            "run_seconds": "list<int>",
            "core_seconds": "list<int>",
            "cpu_percent": "list<float>",
            "cpu_seconds": "list<float>",
            "memory_percent": "list<float>",
            "rss_mb": "list<float>",
            "virtual_mb": "list<float>",
            "disk_mb": "list<int>",
            "_dlt_load_id": "string",
        }
        assert [field.name for field in table.schema().fields if field.required] == ["job_id"]
        assert [str(part.transform) for part in table.spec().fields] == ["truncate[500000]"]

    def test_a_not_null_dropped_in_landing_does_not_stop_the_load(self, usage_table, landing, lake):
        add_job(landing, 1)
        add_usage(landing, 1)
        nightly(landing, lake)
        landing.execute("ALTER TABLE trace_usage ALTER COLUMN rss_mb DROP NOT NULL, ALTER COLUMN disk_mb DROP NOT NULL")
        add_job(landing, 2)
        add_usage(landing, 2)
        nightly(landing, lake)
        assert set(usage(lake)) == {1, 2}

    def test_without_the_table_in_landing_the_rest_is_loaded(self, landing, lake, capsys):
        add_job(landing, 1)
        nightly(landing, lake)
        assert capsys.readouterr().out.count("trace_usage: landing has no such table (yet)") == 1
        assert {row["job_id"] for row in lake.rows("trace")} == {1}

        landing.execute(DDL)  # the collector is deployed, and writes
        add_usage(landing, 1)
        nightly(landing, lake)
        assert set(usage(lake)) == {1}
        assert "trace_usage: landing has no such table" not in capsys.readouterr().out

    def test_an_empty_table(self, usage_table, landing, lake):
        add_job(landing, 1)
        nightly(landing, lake)
        assert lake.rows("trace_usage") == []
        add_usage(landing, 1)
        nightly(landing, lake)
        assert set(usage(lake)) == {1}

TABLES = ("job_info", "trace", "mon_jdls", "trace_usage")


def left(landing):
    """{table: its job_ids} of what is still in landing."""
    return {table: [r[0] for r in landing.rows(f"SELECT job_id FROM {table} ORDER BY job_id")] for table in TABLES}


def everywhere(*job_ids):
    return {table: list(job_ids) for table in TABLES}


class TestRetention:
    def old_jobs(self, landing, *job_ids):
        for job_id in job_ids:
            add_job(landing, job_id, last_update=OLD)
            landing.execute("UPDATE trace SET laststatuschangetimestamp = NULL WHERE job_id = %s", (job_id,))

    def test_a_job_goes_with_its_course(self, usage_table, landing, lake, capsys):
        self.old_jobs(landing, 1, 2, 3)
        add_usage(landing, 1)
        add_usage(landing, 2, lines=0)
        nightly(landing, lake)  # job 3 has no row, which is fine
        assert retention.run(landing.env) == 0
        assert left(landing) == everywhere()
        out = capsys.readouterr().out
        assert "RETENTION table=trace_usage kept=0 deleted=2 unverified=0\n" in out

    @pytest.mark.parametrize(
        "change",
        ["rss_mb = '{100.1,100.2}'", "rss_mb = '{2048.3}'", "disk_mb = '{12,13}'", "cpu_percent = '{99.7,NULL}'",
         "run_seconds = '{}'"],
    )
    def test_a_course_that_the_lake_does_not_have_keeps_the_whole_job(
        self, usage_table, landing, lake, caplog, change
    ):
        self.old_jobs(landing, 1, 2)
        add_usage(landing, 1)
        add_usage(landing, 2)
        nightly(landing, lake)
        landing.execute(f"UPDATE trace_usage SET {change} WHERE job_id = 1")
        with caplog.at_level(logging.WARNING):
            assert retention.run(landing.env) == 0
        assert left(landing) == everywhere(1)
        assert f"1 differs in {change.split()[0]}" in caplog.text

    def test_odd_values_are_equal_to_themselves(self, usage_table, landing, lake):
        add_odd_jobs(landing)
        nightly(landing, lake)
        assert retention.run(landing.env) == 0
        assert left(landing) == everywhere()

    def test_a_wider_column_than_real_is_compared_as_it_is(self, usage_table, landing, lake):
        """Taken for `real`, 100.1 would never equal itself, and 1e39 would equal infinity."""
        self.old_jobs(landing, 1, 2, 3)
        landing.execute("ALTER TABLE trace_usage ADD COLUMN wide double precision[]")
        for job_id, wide in ((1, "{100.1}"), (2, "{Infinity}"), (3, "{1}")):
            add_usage(landing, job_id)
            landing.execute("UPDATE trace_usage SET wide = %s WHERE job_id = %s", (wide, job_id))
        nightly(landing, lake)
        landing.execute("UPDATE trace_usage SET wide = '{1e39}' WHERE job_id = 2")
        landing.execute("UPDATE trace_usage SET wide = '{1.00000001}' WHERE job_id = 3")
        assert retention.run(landing.env) == 0
        assert left(landing) == everywhere(2, 3)

    @pytest.mark.parametrize(
        "margin, new_row",
        [(0, True), (1_000_000, True), (1_000_000, False)],
        ids=["only new rows are read", "old and new rows in one slice", "no new row: every value NULL"],
    )
    def test_lists_added_after_the_first_load(self, usage_table, landing, lake, monkeypatch, margin, new_row):
        """The greatest values so far, from the collector. NULL in the rows from before, on both sides."""
        monkeypatch.setattr(pipeline, "XID_SAFETY_MARGIN", margin)
        added = ("rss_max_mb", "virtual_max_mb", "disk_max_mb")
        recent = NOW - timedelta(days=15)  # old for retention, and not yet read again as overdue

        def old_job(job_id):
            add_job(landing, job_id, last_update=recent)
            landing.execute("UPDATE trace SET laststatuschangetimestamp = NULL WHERE job_id = %s", (job_id,))

        old_job(1)
        add_usage(landing, 1)
        nightly(landing, lake)
        landing.execute(
            "ALTER TABLE trace_usage ADD COLUMN rss_max_mb real[], ADD COLUMN virtual_max_mb real[], "
            "ADD COLUMN disk_max_mb integer[]"
        )
        if new_row:
            old_job(2)
            landing.execute(
                "INSERT INTO trace_usage VALUES (2, '{600}', '{600}', '{1}', '{1}', '{1}', '{1}', '{1}', '{1}', "
                "'{100.1}', '{2.5}', '{7}')"
            )
        nightly(landing, lake)
        rows = usage(lake)
        assert [rows[1].get(name) for name in added] == [None, None, None]
        if new_row:
            assert rows[2]["rss_max_mb"] == pytest.approx([100.1]) and rows[2]["disk_max_mb"] == [7]
            fields = lake.catalog().load_table("alice.trace_usage").schema().fields
            in_trino = {"list<float>": "ARRAY(REAL)", "list<int>": "ARRAY(INTEGER)"}
            assert {f.name: in_trino[str(f.field_type)] for f in fields if f.name in added} == TRACE_USAGE_LATER
        assert retention.run(landing.env) == 0
        assert left(landing) == everywhere()

    def test_a_table_that_the_lake_has_not_loaded_holds_back(self, landing, lake, caplog):
        self.old_jobs(landing, 1, 2)
        nightly(landing, lake)
        landing.execute(DDL)
        add_usage(landing, 1)  # no nightly since
        with caplog.at_level(logging.WARNING):
            assert retention.run(landing.env) == 0
        assert left(landing) == {"job_info": [1], "trace": [1], "mon_jdls": [1], "trace_usage": [1]}
        assert "1 not in the lake" in caplog.text

    def test_without_the_table_in_landing_it_does_as_before(self, landing, lake, capsys):
        self.old_jobs(landing, 1)
        nightly(landing, lake)
        capsys.readouterr()
        assert retention.run(landing.env) == 0
        assert landing.rows("SELECT job_id FROM job_info") == []
        out = capsys.readouterr().out
        assert out.count("trace_usage: landing has no such table (yet)") == 1
        assert "table=trace_usage" not in out

    def test_a_course_left_alone_is_deleted_as_a_jdl_is(self, usage_table, landing, lake):
        """Its job and trace were deleted without it: by a retention that did not know the table, or by hand."""
        self.old_jobs(landing, 1)
        add_usage(landing, 1)
        nightly(landing, lake)
        landing.execute("DELETE FROM job_info; DELETE FROM trace; DELETE FROM mon_jdls")
        add_job(landing, 2)  # a young job with a higher job_id
        assert retention.run(landing.env) == 0
        assert [r[0] for r in landing.rows("SELECT job_id FROM trace_usage")] == []

    @pytest.mark.parametrize(
        "meanwhile",
        ["UPDATE trace_usage SET disk_mb = '{1,2}' WHERE job_id = 1", "a row appears"],
    )
    def test_written_between_comparison_and_delete(self, usage_table, landing, meanwhile):
        self.old_jobs(landing, 1, 2)
        add_usage(landing, 2)
        if meanwhile != "a row appears":
            add_usage(landing, 1)

        def write():
            if meanwhile == "a row appears":
                add_usage(landing, 1)
            else:
                landing.execute(meanwhile)

        lake = FakeLake.copy_of(landing, write)
        lake.tables["trace_usage"] = {row["job_id"]: [row] for row in landing.dicts("SELECT * FROM trace_usage")}
        for row, in lake.tables["trace_usage"].values():  # as the lake's float32 has them
            for name, value in row.items():
                if name in ("cpu_percent", "cpu_seconds", "memory_percent", "rss_mb", "virtual_mb"):
                    row[name] = [c_float(item).value for item in value]
        with contextlib.closing(landing.connect()) as conn:
            conn.autocommit = False
            results = retention.run_retention_pass(conn, lake, CUTOFFS)
        assert left(landing) == everywhere(1)
        assert results["trace_usage"].unverified == 0

    @pytest.mark.parametrize(
        "ours, theirs, same",
        [
            ([100.5, 0.5], [100.5, 0.5], True),
            ([math.nan, None, math.inf], [math.nan, None, math.inf], True),
            ([-0.0], [0.0], True),
            ([], [], True),
            ([600, 1200], [600, 1200], True),
            ([600], [601], False),
            ([100.1], [c_float(100.1).value], False),  # a `real` is read as 32 bits before it gets here
            ([1e39], [math.inf], False),
            ([100.5], [], False),
            ([100.5], None, False),
            ([None], [0.0], False),
            ([1.0], [None], False),
            ([math.nan], [0.0], False),
        ],
    )
    def test_lists_are_compared_value_by_value(self, ours, theirs, same):
        assert retention.trace_differences({"lines": ours}, {"lines": theirs}) == ([] if same else ["lines"])


class TestCheckFreshness:
    """`check-freshness` asks for trace_usage as it does for trace: dated by the job, a day longer."""

    @pytest.fixture
    def trino(self, landing, lake):
        return Trino(landing, lake)

    def test_what_is_there_is_counted(self, usage_table, landing, lake, trino, monkeypatch, capsys):
        old_job(landing, 1)
        add_usage(landing, 1, lines=0)
        job(landing, 2)  # quiet for less than a day: not asked about
        add_usage(landing, 2)
        nightly(landing, lake)
        assert check(trino, monkeypatch) == 0
        out = capsys.readouterr().out
        assert "COMPLETENESS table=trace_usage rows=1 rows_missing=0\n" in out

    def test_a_row_that_the_lake_lacks_fails_the_check(self, usage_table, landing, lake, trino, monkeypatch, capsys):
        for job_id in (1, 2, 3):
            old_job(landing, job_id)
            add_usage(landing, job_id)
        job(landing, 4)
        nightly(landing, lake)
        lake.catalog().load_table("alice.trace_usage").delete("job_id = 2")
        lake.catalog().load_table("alice.trace_usage").delete("job_id = 3")
        landing.execute("DELETE FROM job_info WHERE job_id = 3")  # without a job: by the trace's own time
        assert check(trino, monkeypatch) == 1
        out = capsys.readouterr().out
        assert "COMPLETENESS table=trace_usage rows=3 rows_missing=2 first_missing=2\n" in out
        assert "FRESHNESS CHECK FAILED: the lake does not have what landing has" in out

    def test_a_lake_without_the_table_lacks_every_row(self, landing, lake, trino, monkeypatch, capsys):
        """A nightly killed before its fourth table, or a table that appeared after the load."""
        old_job(landing, 1)
        old_job(landing, 2)
        job(landing, 3)
        nightly(landing, lake)
        landing.execute(DDL)
        for job_id in (1, 2, 3):
            add_usage(landing, job_id)
        asked, run = [], trino.run
        trino.run = lambda sql, **told: (asked.append(sql), run(sql))[1]
        assert check(trino, monkeypatch) == 1
        out = capsys.readouterr().out
        assert "COMPLETENESS table=trace_usage rows=2 rows_missing=2 first_missing=1\n" in out
        assert "FRESHNESS CHECK FAILED" in out
        assert asked.count(completeness.portions_query("trace_usage", QUIET_BEFORE)) == 1

    def test_without_the_table_nothing_is_asked_and_nothing_is_wrong(self, landing, lake, trino, monkeypatch, capsys):
        old_job(landing, 1)
        job(landing, 2)
        nightly(landing, lake)
        capsys.readouterr()
        assert check(trino, monkeypatch) == 0
        out = capsys.readouterr().out
        assert "table=trace_usage" not in out
        assert "trace_usage: landing has no such table (yet)" in out

    @pytest.mark.parametrize("lacking, code", [(False, 3), (True, 1)])
    def test_a_read_right_that_is_not_there(
        self, usage_table, landing, lake, trino, monkeypatch, capsys, lacking, code
    ):
        """It could not be asked, and says nothing about what the other three show."""
        old_job(landing, 1)
        add_usage(landing, 1)
        job(landing, 2)
        nightly(landing, lake)
        if lacking:
            lake.catalog().load_table("alice.job_info").delete("job_id = 1")
        run = trino.run

        def denied(sql, **told):
            if "landing.public.trace_usage" in sql:
                raise TrinoQueryError("{'errorName': 'PERMISSION_DENIED', 'message': 'permission denied for table trace_usage'}")
            return run(sql)

        trino.run = denied
        assert check(trino, monkeypatch) == code
        out = capsys.readouterr().out
        assert "CHECK NOT MADE, completeness: " in out and "trace_usage" in out
        assert f"jobs=2 jobs_missing={int(lacking)}" in out
