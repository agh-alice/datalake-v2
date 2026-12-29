"""The queries that make metrics of the pipeline's logbook (envs/prod/storage/files/pipeline-metrics.yaml, part of
the ConfigMap landing-metrics), run as CloudNativePG 1.31 runs them: as `cnpg_metrics_exporter`, a member of
pg_monitor, in a read-only transaction with its search_path, each after its predicate_query."""

from __future__ import annotations

import contextlib
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

QUERIES = yaml.safe_load(
    (Path(__file__).resolve().parents[2] / "envs/prod/storage/files/pipeline-metrics.yaml").read_text()
)

try:
    from alice_ingest.runs import SCHEMA
except ImportError:  # the image with the logbook is a branch of its own: the same table, as the plan has it
    SCHEMA = """
    CREATE TABLE IF NOT EXISTS pipeline_runs (
      pod text NOT NULL, started_at timestamptz NOT NULL,
      run text NOT NULL, step text NOT NULL,
      scheduled boolean NOT NULL,
      image text, ended_at timestamptz,
      outcome text, exit_code integer, error text,
      numbers jsonb NOT NULL, trace_id text,
      PRIMARY KEY (pod, started_at));
    CREATE INDEX IF NOT EXISTS pipeline_runs_newest ON pipeline_runs (step, scheduled, started_at DESC);
    """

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
    landing.execute(SCHEMA)
    landing.execute("GRANT SELECT ON pipeline_runs TO cnpg_metrics_exporter")


def entry(landing, pod, step, started, *, scheduled=True, ended=None, outcome=None, numbers=None):
    landing.execute(
        "INSERT INTO pipeline_runs (pod, started_at, run, step, scheduled, ended_at, outcome, numbers) "
        "VALUES (%s, %s, 'ingest-nightly-1798509600', %s, %s, %s, %s, %s)",
        (pod, started, step, scheduled, ended, outcome, json.dumps(numbers or {})),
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
    landing.execute(SCHEMA)
    assert scrape(exporter, name) is None  # made, and not yet granted
    make_table(landing)
    assert scrape(exporter, name) == []


def test_the_newest_row_of_each_step(landing, exporter):
    make_table(landing)
    night = NOW - timedelta(hours=10)
    # The load: a try that failed, and one that succeeded.
    entry(landing, "load-1", "run-nightly", night, ended=night + timedelta(minutes=1), outcome="failed",
          numbers={"job_info": {"rows": 5}})
    entry(landing, "load-2", "run-nightly", night + timedelta(minutes=10), ended=night + timedelta(minutes=22),
          outcome="ok", numbers={"job_info": {"rows": 7, "there_already": 2}, "": {"held_back": 0}})
    # A load by hand, newer than the night.
    entry(landing, "hand", "run-nightly", night + timedelta(hours=4), scheduled=False,
          ended=night + timedelta(hours=5), outcome="ok", numbers={"job_info": {"rows": 1}})
    # Retention: good the night before, open (killed, or still at work) this night.
    entry(landing, "kept-1", "run-retention", night - timedelta(days=1), ended=night - timedelta(hours=23),
          outcome="ok", numbers={"trace": {"deleted": 11}})
    entry(landing, "kept-2", "run-retention", NOW - timedelta(minutes=30))
    # The check has never gone well.
    entry(landing, "check", "check-freshness", night, ended=night + timedelta(seconds=90), outcome="failed",
          numbers={"trace": {"newest_row_age_seconds": 4800.5}})

    found = by_step(scrape(exporter, "pipeline_step"))
    assert set(found) == {
        ("run-nightly", "schedule"), ("run-nightly", "hand"), ("run-retention", "schedule"),
        ("check-freshness", "schedule"),
    }  # fmt: skip
    load = found["run-nightly", "schedule"]
    assert load["started"] == load["last_good"] == (night + timedelta(minutes=10)).timestamp()
    assert (load["seconds"], load["open"], load["ok"]) == (12 * 60, 0, 1)
    assert found["run-nightly", "hand"]["seconds"] == 3600
    retention = found["run-retention", "schedule"]
    assert (retention["open"], retention["ok"]) == (1, 0)
    assert retention["last_good"] == (night - timedelta(days=1)).timestamp()
    assert retention["seconds"] == pytest.approx(30 * 60 + time.time() - NOW.timestamp(), abs=5)  # so far
    check = found["check-freshness", "schedule"]
    assert (check["ok"], check["last_good"]) == (0, 0)  # 0, never: a NULL would be NaN, which no alert compares

    assert numbers(scrape(exporter, "pipeline_number")) == {
        ("run-nightly", "schedule", "job_info", "rows"): 7,
        ("run-nightly", "schedule", "job_info", "there_already"): 2,
        ("run-nightly", "schedule", "", "held_back"): 0,
        ("run-nightly", "hand", "job_info", "rows"): 1,
        ("run-retention", "schedule", "trace", "deleted"): 11,  # the newest CLOSED row
        ("check-freshness", "schedule", "trace", "newest_row_age_seconds"): 4800.5,
    }


def test_no_run_or_pod_is_a_label():
    """Agreed with the cluster's side: a series of its own for every night would never end."""
    for name in ("pipeline_step", "pipeline_number"):
        labels = [column for metric in QUERIES[name]["metrics"] for column, how in metric.items() if how["usage"] == "LABEL"]
        assert labels == (["step", "trigger"] if name == "pipeline_step" else ["step", "trigger", "relname", "name"])
