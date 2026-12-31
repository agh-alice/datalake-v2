"""When a row reached the lake: `_dlt_load_id`, the id of the dlt load that wrote the row, which is the time the
load began in seconds since 1970. It says when the row as it stands now was written, not the first one of its job."""

from __future__ import annotations

import time
from datetime import timedelta, timezone

import pytest

from test_ingest import NOW, add_job, clock  # noqa: F401  (clock: autouse)
from test_trace_text import add_text, night, rewrite_text, text_table  # noqa: F401  (text_table: a fixture)
from test_trace_usage import add_usage, usage_table  # noqa: F401  (usage_table: a fixture)

from alice_ingest import pipeline, retention, views

TABLES = ("job_info", "trace", "mon_jdls_parsed", "trace_usage", "trace_text")
ADDED_TO = ("job_info", "trace", "trace_usage", "trace_text")  # mon_jdls_parsed has had the column from the start


def add_whole_job(landing, job_id):
    add_job(landing, job_id)
    add_usage(landing, job_id)
    add_text(landing, job_id)


def loads(lake, table) -> dict[int, str | None]:
    return {row["job_id"]: row.get("_dlt_load_id") for row in lake.rows(table)}


def columns(lake, table) -> list[str]:
    return lake.catalog().load_table(f"alice.{table}").schema().column_names


def test_every_row_says_which_load_wrote_it(usage_table, text_table, landing, lake):
    add_whole_job(landing, 1)
    before = time.time()
    night(landing, lake)
    between = time.time()
    first = {table: loads(lake, table) for table in TABLES}
    for table in TABLES:
        assert before - 1 <= float(first[table][1]) <= between + 1, table

    add_whole_job(landing, 2)
    night(landing, lake)
    for table in TABLES:
        found = loads(lake, table)
        assert found[1] == first[table][1], table  # not written again, so not stamped again
        assert float(found[2]) >= between - 1, table

    landing.execute("UPDATE job_info SET site = 'elsewhere' WHERE job_id = 1")
    landing.execute("UPDATE trace SET host = 'another' WHERE job_id = 1")
    rewrite_text(landing, 1, "Job started again")
    night(landing, lake)
    for table in ("job_info", "trace", "trace_text"):
        assert float(loads(lake, table)[1]) > float(first[table][1]), table  # the row as it stands


@pytest.fixture
def from_before(usage_table, text_table, landing, lake, monkeypatch):
    """A lake as production's: jobs 1 and 2 loaded into tables that were made WITHOUT the column (and a dlt schema
    in the lake that does not know it)."""
    import dlt

    def without():
        dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = False

    with monkeypatch.context() as before:
        before.setattr(pipeline, "_stamp_rows_with_their_load", without)
        before.setattr(pipeline, "LOAD_ID_HINT", {})
        for job_id in (1, 2):
            add_whole_job(landing, job_id)
        night(landing, lake)
    for table in ADDED_TO:
        assert "_dlt_load_id" not in columns(lake, table), table


def next_night(landing, lake):
    """With the column: job 3 is new, job 2 has changed, job 1 has not (it lies in the same files as job 2)."""
    add_whole_job(landing, 3)
    landing.execute("UPDATE job_info SET site = 'elsewhere' WHERE job_id = 2")
    landing.execute("UPDATE trace SET host = 'another' WHERE job_id = 2")
    rewrite_text(landing, 2, "Job started again")
    night(landing, lake)


def test_a_load_into_a_table_made_without_the_column(from_before, landing, lake):
    next_night(landing, lake)
    for table in ADDED_TO:
        assert "_dlt_load_id" in columns(lake, table), table
        field = lake.catalog().load_table(f"alice.{table}").schema().find_field("_dlt_load_id")
        assert not field.required, table  # or it could not have been added
        found = loads(lake, table)
        assert found[1] is None and found[3], (table, found)  # as it was, and new
    for table in ("job_info", "trace", "trace_text"):
        assert loads(lake, table)[2], table  # rewritten
    assert {row["job_id"] for row in lake.rows("job_info")} == {1, 2, 3}
    # and the night after that one, over tables that have rows with and without
    landing.execute("UPDATE job_info SET site = 'again' WHERE job_id = 1")
    night(landing, lake)
    assert loads(lake, "job_info")[1]


def test_retention_takes_rows_with_and_without(from_before, landing, lake, monkeypatch, capsys):
    next_night(landing, lake)
    assert loads(lake, "job_info")[1] is None and loads(lake, "job_info")[3]
    # twenty days later, when all three are old
    monkeypatch.setattr(retention, "_now", lambda: (NOW + timedelta(days=20)).replace(tzinfo=timezone.utc))
    assert pipeline.run_retention(landing.env) == 0
    assert "RETENTION kept=0 deleted=15 unverified=0" in capsys.readouterr().out  # three jobs, five tables
    for table in ("job_info", "trace", "mon_jdls", "trace_usage", "trace_text"):
        assert landing.rows(f"SELECT job_id FROM {table}") == [], table


def test_no_view_but_the_descriptions_serves_it():
    """The descriptions' has had it from the start (MON_JDLS_PARSED_PASSTHROUGH)."""
    for table, spec in views.TABLE_SPECS.items():
        served = set(spec.columns.values()) | set(spec.passthrough)
        assert ("_dlt_load_id" in served) == (table == "mon_jdls_parsed"), table
