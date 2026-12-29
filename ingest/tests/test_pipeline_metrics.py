"""The queries that make metrics of the pipeline's logbook (envs/prod/storage/files/pipeline-metrics.yaml, part of
the ConfigMap landing-metrics), run as CloudNativePG 1.31 runs them: as `cnpg_metrics_exporter`, a member of
pg_monitor, in a read-only transaction with its search_path, each after its predicate_query."""

from __future__ import annotations

import contextlib
import json
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

from alice_ingest import runs

QUERIES = yaml.safe_load(
    (Path(__file__).resolve().parents[2] / "envs/prod/storage/files/pipeline-metrics.yaml").read_text()
)

NOW = datetime.now(timezone.utc).replace(microsecond=0)


@pytest.fixture
def exporter(landing):
    admin = landing.server.connect(landing.name, "postgres")
    with contextlib.closing(admin):
        admin.cursor().execute("CREATE ROLE cnpg_metrics_exporter LOGIN; GRANT pg_monitor TO cnpg_metrics_exporter")
        try:
            with contextlib.closing(landing.server.connect(landing.name, "cnpg_metrics_exporter")) as conn:
                conn.autocommit = False
                yield conn
        finally:
            admin.cursor().execute("DROP OWNED BY cnpg_metrics_exporter; DROP ROLE cnpg_metrics_exporter")


def scrape(conn, name: str) -> list[dict] | None:
    """The rows of one query; None where its predicate says there is nothing to ask."""
    custom = QUERIES[name]
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY; SET LOCAL search_path TO pg_catalog, public, pg_temp")
            cur.execute(custom["predicate_query"])
            ((wanted,),) = cur.fetchall()
            if not wanted:
                return None
            cur.execute(custom["query"])
            names = [column.name for column in cur.description]
            # The exporter leaves a query out whose columns are not as many as its metrics.
            assert names == [next(iter(metric)) for metric in custom["metrics"]]
            return [dict(zip(names, row)) for row in cur.fetchall()]
    finally:
        conn.rollback()


def make_table(landing):
    landing.execute(runs.SCHEMA)
    landing.execute("GRANT SELECT ON pipeline_runs TO cnpg_metrics_exporter")


def entry(landing, pod, step, started, *, run=None, scheduled=True, ended=None, outcome=None, numbers=None):
    """`run`: the workflow; by default one a day, as a night's steps and their tries share theirs."""
    run = run or f"ingest-nightly-{int(started.replace(hour=2).timestamp())}"
    landing.execute(
        "INSERT INTO pipeline_runs (pod, started_at, run, step, scheduled, ended_at, outcome, numbers) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (pod, started, run, step, scheduled, ended, outcome, json.dumps(numbers or {})),
    )


def by_step(rows) -> dict[tuple[str, str], dict]:
    found = {(row["step"], row["trigger"]): row for row in rows}
    assert len(found) == len(rows), "two rows of one series"
    return found


def numbers(rows) -> dict[tuple[str, str, str, str], float]:
    found = {(row["step"], row["trigger"], row["relname"], row["name"]): row["value"] for row in rows}
    assert len(found) == len(rows), "two rows of one series"
    return found


@pytest.mark.parametrize("name", ["pipeline_step", "pipeline_number"])
def test_without_the_table_or_the_right_to_read_it(landing, exporter, name):
    assert scrape(exporter, name) is None  # no table: the image with the logbook is not there yet
    landing.execute(runs.SCHEMA)
    assert scrape(exporter, name) is None  # made, and not yet granted
    make_table(landing)
    assert scrape(exporter, name) == []


def test_the_newest_run_of_each_step(landing, exporter):
    make_table(landing)
    night = NOW - timedelta(hours=10)
    before = night - timedelta(days=1)
    # The load of the night before, in one try.
    entry(landing, "load-0", "run-nightly", before, run="ingest-nightly-1", ended=before + timedelta(minutes=9),
          outcome="ok", numbers={"job_info": {"rows": 1000}, "trace_usage": {"rows": 1}})
    # Last night's: a try that failed after it had loaded, and one that succeeded and went on from there.
    entry(landing, "load-1", "run-nightly", night, run="ingest-nightly-2", ended=night + timedelta(minutes=1),
          outcome="failed",
          numbers={"job_info": {"rows": 5, "xids_since_last_load": 100, "days_in_landing": 2}, "trace": {"rows": 3}})
    entry(landing, "load-2", "run-nightly", night + timedelta(minutes=10), run="ingest-nightly-2",
          ended=night + timedelta(minutes=22), outcome="ok",
          numbers={"job_info": {"rows": 7, "there_already": 2, "days_in_landing": 3}, "": {"held_back": 0}})
    # A load by hand, newer than the night.
    entry(landing, "hand", "run-nightly", night + timedelta(hours=4), run="ingest-nightly-hand-x", scheduled=False,
          ended=night + timedelta(hours=5), outcome="ok", numbers={"job_info": {"rows": 1}})
    # Retention: good the night before, open (killed, or still at work) this night.
    entry(landing, "kept-1", "run-retention", before, run="ingest-nightly-1", ended=before + timedelta(hours=1),
          outcome="ok", numbers={"trace": {"deleted": 11}})
    entry(landing, "kept-2", "run-retention", NOW - timedelta(minutes=30), run="ingest-nightly-2")
    # The check has never gone well; the clock of its pod was ahead of the database's.
    entry(landing, "check", "check-freshness", night, ended=night - timedelta(seconds=90), outcome="failed",
          numbers={"trace": {"newest_row_age_seconds": 4800.5}})
    # A step that is not run any more, and one that was last seen long ago.
    long_ago = NOW - timedelta(days=31)
    entry(landing, "old", "run-something", long_ago, ended=long_ago, outcome="ok", numbers={"": {"rows": 1}})
    entry(landing, "old-2", "check-freshness", long_ago, ended=long_ago, outcome="ok", numbers={"": {"rows": 1}})

    found = by_step(scrape(exporter, "pipeline_step"))
    assert set(found) == {
        ("run-nightly", "schedule"), ("run-nightly", "hand"), ("run-retention", "schedule"),
        ("check-freshness", "schedule"),
    }  # fmt: skip
    load = found["run-nightly", "schedule"]
    assert load["started"] == load["last_good"] == (night + timedelta(minutes=10)).timestamp()
    assert (load["seconds"], load["open"], load["ok"], load["tries"]) == (12 * 60, 0, 1, 2)
    assert (found["run-nightly", "hand"]["seconds"], found["run-nightly", "hand"]["tries"]) == (3600, 1)
    retention = found["run-retention", "schedule"]
    assert (retention["open"], retention["ok"], retention["tries"]) == (1, 0, 1)
    assert retention["last_good"] == before.timestamp()
    assert retention["seconds"] == pytest.approx(30 * 60 + time.time() - NOW.timestamp(), abs=5)  # so far
    check = found["check-freshness", "schedule"]
    # 0, never (in 30 days): a NULL would be NaN, which no alert compares. And no time below 0.
    assert (check["ok"], check["last_good"], check["seconds"]) == (0, 0, 0)

    assert numbers(scrape(exporter, "pipeline_number")) == {
        # over the tries of the newest run: sums added up, a state from the last try that has it
        ("run-nightly", "schedule", "job_info", "rows"): 12,
        ("run-nightly", "schedule", "job_info", "there_already"): 2,
        ("run-nightly", "schedule", "job_info", "xids_since_last_load"): 100,
        ("run-nightly", "schedule", "job_info", "days_in_landing"): 3,
        ("run-nightly", "schedule", "trace", "rows"): 3,
        ("run-nightly", "schedule", "", "held_back"): 0,
        ("run-nightly", "hand", "job_info", "rows"): 1,
        ("run-retention", "schedule", "trace", "deleted"): 11,  # the newest run with a try that has ENDED
        ("check-freshness", "schedule", "trace", "newest_row_age_seconds"): 4800.5,
    }


def test_the_query_knows_which_numbers_are_states():
    """runs.py says which is added up over the tries and which is not; the SQL has the list of the states."""
    (listed,) = re.findall(r"name IN \(([^)]*)\)", QUERIES["pipeline_number"]["query"])
    assert set(re.findall(r"'([a-z_]+)'", listed)) == runs.STATES


def test_no_run_or_pod_is_a_label():
    """Agreed with the cluster's side: a series of its own for every night would never end."""
    for name in ("pipeline_step", "pipeline_number"):
        labels = [column for metric in QUERIES[name]["metrics"] for column, how in metric.items() if how["usage"] == "LABEL"]
        assert labels == (["step", "trigger"] if name == "pipeline_step" else ["step", "trigger", "relname", "name"])
