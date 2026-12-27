"""`trace_usage`: the course of each job's CPU, memory and disk, lists of one value
for each line of its trace. The fetcher makes the table and writes a row with
every row of `trace`; `landing` can be without it."""

from __future__ import annotations

import math
from ctypes import c_float
from datetime import timedelta

import pytest
from test_ingest import NOW, add_job, clock, nightly  # noqa: F401  (clock: autouse)

from alice_ingest import pipeline

# As the collector's chart makes it (cern-jobs-collector, files/job-tables.sql).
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
        assert "no such table" not in capsys.readouterr().out

    def test_an_empty_table(self, usage_table, landing, lake):
        add_job(landing, 1)
        nightly(landing, lake)
        assert lake.rows("trace_usage") == []
        add_usage(landing, 1)
        nightly(landing, lake)
        assert set(usage(lake)) == {1}
