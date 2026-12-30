"""Is a column still full (fill.py): from Iceberg's own counts of the empty values in each file, partition by
partition. Only a column that was always full can stop being so."""

from __future__ import annotations

import json

import pytest
from test_completeness import Trino, check, job
from test_ingest import add_job, clock, nightly  # noqa: F401  (clock: autouse)

from alice_ingest import fill, runs

WIDTH = 2_000_000  # job_info's and trace's partitions
NARROW = 200_000  # mon_jdls_parsed's


class Files:
    """Trino's answer to fill.query: one row a file."""

    def __init__(self, *files):
        self.files, self.asked = files, []

    def run(self, sql, missing_ok=False):
        self.asked.append(sql)
        return [list(found) for found in self.files]


def file(partition: int, rows: int, width: int = WIDTH, **empty) -> tuple:
    """`empty`: {column: how many of its values are empty, or None where Iceberg has no count}. As Trino sends it:
    the partition as JSON text, and each count as JSON."""
    metrics = {name: {"null_value_count": None if count is None else str(count)} for name, count in empty.items()}
    return json.dumps({"job_id_trunc": partition * width}), rows, metrics


def lake(partitions: int = 8, rows: int = 60_000, width: int = WIDTH, **columns) -> Files:
    """`partitions` partitions of one file; a column is the share of its values that are there in each, oldest first."""
    return Files(
        *(
            file(p, rows, width, **{n: None if s[p] is None else round(rows * (1 - s[p])) for n, s in columns.items()})
            for p in range(partitions)
        )
    )


def test_a_column_that_is_full_no_longer():
    found = fill.ask(lake(a=[1] * 6 + [0.8, 0.8], b=[1] * 8, c=[1] * 7 + [0.995]), "job_info")
    assert (found.columns, found.always_full, dict(found.no_longer)) == (3, 3, {"a": pytest.approx(0.8)})
    assert found.line() == "COLUMNS table=job_info columns=3 always_full=3 no_longer=a(80.0%)"


def test_a_column_that_always_varied_is_left_alone():
    """Most come and go with the kind of jobs."""
    found = fill.ask(lake(a=[1, 1, 0.2, 1, 1, 1, 0, 0]), "job_info")
    assert (found.always_full, found.no_longer) == (0, ())
    assert found.line() == "COLUMNS table=job_info columns=1 always_full=0 no_longer="


def test_the_two_newest_are_judged_together_and_not_counted_as_before():
    # The newest is filling and has nothing of `a` yet; the one before it is whole.
    files = [file(p, 60_000, a=0) for p in range(7)] + [file(7, 100, a=100)]
    found = fill.ask(Files(*files), "job_info")
    assert (found.always_full, found.no_longer) == (1, ())  # 60,000 of 60,100
    files[-2] = file(6, 60_000, a=60_000)
    assert dict(fill.ask(Files(*files), "job_info").no_longer) == {"a": 0.0}


def test_a_column_that_came_later():
    """Files from before it have no count: unknown, and never empty."""
    found = fill.ask(lake(partitions=12, a=[None] * 4 + [1] * 8), "job_info")
    assert (found.columns, found.always_full, found.no_longer) == (1, 1, ())
    found = fill.ask(lake(a=[None] * 4 + [1] * 4), "job_info")  # too few partitions that know it to say anything
    assert (found.columns, found.always_full, found.no_longer) == (1, 0, ())


def test_a_column_without_metrics():
    found = fill.ask(lake(a=[1] * 6 + [None, None], b=[None] * 8), "job_info")
    assert (found.columns, found.always_full, found.no_longer) == (2, 1, ())


def test_a_partition_of_several_files_and_a_small_one():
    files = [file(p, 30_000, a=0) for p in range(8) for _ in range(2)]
    files += [file(8, 1_000, a=1_000), file(9, 60_000, a=0), file(10, 60_000, a=0)]  # a small one is not judged
    found = fill.ask(Files(*files), "job_info")
    assert (found.always_full, found.no_longer) == (1, ())


@pytest.mark.parametrize("bad", [1, 3, 5, 19])
def test_a_break_of_many_narrow_partitions_is_named(bad):
    """mon_jdls_parsed makes 4 to 5 partitions a day, so a break is several of them by the next check: what is judged
    is the newest 4,000,000 job ids, 20 of these partitions, and not the newest two."""
    found = fill.ask(lake(partitions=40, width=NARROW, a=[1] * (40 - bad) + [0.0] * bad), "mon_jdls_parsed")
    assert dict(found.no_longer) == {"a": pytest.approx((20 - bad) / 20)}


def test_a_break_that_lasts_becomes_part_of_before():
    """Named for some five days of jobs; after that the broken partitions are among those from before, and a column
    that was not always full is not judged. The logbook keeps the day it began."""
    found = fill.ask(lake(partitions=40, width=NARROW, a=[1] * 19 + [0.0] * 21), "mon_jdls_parsed")
    assert (found.always_full, found.no_longer) == (0, ())


def test_only_the_twenty_big_partitions_before_count():
    """One bad partition in the past must not keep a column from being judged for ever."""
    gone = [1] * 28 + [0.8, 0.8]
    old = [0.0] * 8 + gone[8:]  # before the window of 20
    assert dict(fill.ask(lake(partitions=30, a=old), "job_info").no_longer) == {"a": pytest.approx(0.8)}
    inside = gone[:8] + [0.0] + gone[9:]  # the oldest of the 20
    assert fill.ask(lake(partitions=30, a=inside), "job_info").always_full == 0


def test_with_too_few_partitions_nothing_is_said():
    assert fill.ask(lake(partitions=6, a=[1] * 6), "job_info") is None  # four big ones before the newest two
    assert fill.ask(lake(partitions=8, rows=40_000, a=[1] * 8), "job_info") is None
    assert fill.ask(Files(), "job_info") is None


def test_the_statement_reads_the_list_of_the_files_only():
    client = lake(a=[1] * 8)
    fill.ask(client, "trace")
    (sql,) = client.asked
    assert 'FROM lake.alice."trace$files" WHERE content = 0' in sql and "readable_metrics" in sql


class RealFiles:
    """The same answer from a real table's metadata, as pyiceberg lists its files."""

    def __init__(self, lake):
        self.lake = lake

    def run(self, sql, missing_ok=False):
        table = sql.split('"')[-2].removesuffix("$files")
        found = self.lake.catalog().load_table(f"alice.{table}").inspect.files().to_pylist()
        return [
            [
                json.dumps(row["partition"]),
                row["record_count"],
                {name: {"null_value_count": m["null_value_count"]} for name, m in row["readable_metrics"].items()},
            ]
            for row in found
            if row["content"] == 0
        ]


def columns_of(lake, table: str) -> int:
    """As many as the lake's table has: whatever else is added to it later, this check counts it."""
    return len(lake.catalog().load_table(f"alice.{table}").schema().column_names)


def test_over_the_metadata_of_a_real_table(landing, lake, monkeypatch):
    monkeypatch.setattr(fill, "BIG", 2)
    for partition in range(7):
        for job_id in (partition * 2_000_000 + 1, partition * 2_000_000 + 2):
            add_job(landing, job_id)
    landing.execute("UPDATE trace SET host = 'wn1', pid = 7 WHERE job_id < 10000000")  # and not in the two newest
    nightly(landing, lake)
    found = fill.ask(RealFiles(lake), "trace")
    assert dict(found.no_longer) == {"host": 0.0, "pid": 0.0}
    assert found.columns == columns_of(lake, "trace") and found.always_full >= 4  # job_id, host, pid, the time


class TestInTheCheck:
    def test_its_numbers_and_never_red(self, landing, lake, monkeypatch, capsys):
        job(landing, 1)
        nightly(landing, lake)
        trino = Trino(landing, lake)
        asked = trino.run
        files = RealFiles(lake)
        monkeypatch.setattr(fill, "BIG", 1)
        monkeypatch.setattr(fill, "PARTITIONS", 0)
        monkeypatch.setattr(fill, "NEWEST_IDS", 0)

        def run(sql, **told):
            if "readable_metrics" in sql:
                if "trace_usage" in sql:
                    raise RuntimeError("something odd")
                return files.run(sql)
            return asked(sql)

        trino.run = run
        with runs.book("check-freshness", landing.env) as book:
            assert check(trino, monkeypatch) == 0
        of_jobs = columns_of(lake, "job_info")
        assert book.numbers["job_info"]["columns"] == of_jobs and book.numbers["job_info"]["columns_no_longer_full"] == 0
        assert book.numbers["mon_jdls_parsed"]["columns_always_full"] >= 1
        said = capsys.readouterr().out
        assert f"COLUMNS table=job_info columns={of_jobs}" in said
        assert "COLUMNS NOT COUNTED, trace_usage: RuntimeError" in said
