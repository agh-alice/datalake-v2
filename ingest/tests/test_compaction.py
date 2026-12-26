"""Trino's `optimize` in portions: which statements it gets, and what is said about
them. The tables are real pyiceberg tables, their partitions and files are told
by a stand-in for Trino; what Trino does with the statements is not tried here."""

from __future__ import annotations

import re

import pytest
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import TruncateTransform
from pyiceberg.types import LongType, NestedField, StringType

from alice_ingest import maintenance
from alice_ingest.views import TrinoQueryError

W = 200_000
M = 1_000_000
FIRST = 3_788_000_000  # a multiple of every width used here
TABLE = "mon_jdls_parsed"
WHERE = re.compile(rf"^ALTER TABLE lake\.alice\.{TABLE} EXECUTE optimize WHERE job_id >= (\d+) AND job_id < (\d+)$")


def make(lake, name=TABLE, widths=(W,), key="job_id"):
    """A table with these widths one after the other, the last one is its current. None: not cut."""
    catalog = lake.catalog()
    catalog.create_namespace_if_not_exists("alice")
    schema = Schema(NestedField(1, key, LongType(), required=True), NestedField(2, "v", StringType()))
    fields = [PartitionField(1, 1000, TruncateTransform(widths[0]), "job_id_trunc")] if widths[0] else []
    table = catalog.create_table(f"alice.{name}", schema, partition_spec=PartitionSpec(*fields))
    for width in widths[1:]:
        with table.update_spec() as update:
            for field in table.spec().fields:
                update.remove_field(field.name)
            update.add_field(key, TruncateTransform(width), f"job_id_trunc_{width}")
        table = catalog.load_table(f"alice.{name}")
    return catalog


def part(start, files=2, spec=0, specs=1, rows=100_000):
    """A row of `$files` grouped by spec and partition: the partition has a field per width the
    table has had, and only the one of its own spec is not NULL."""
    return [spec, [start if i == spec else None for i in range(specs)], files, rows]


class Trino:
    def __init__(self, files=(), tables=(TABLE,), fails=()):
        self.files, self.tables, self.fails, self.statements = list(files), tables, fails, []

    def run(self, sql):
        self.statements.append(sql)
        if sql.startswith("SHOW TABLES"):
            return [[table] for table in self.tables]
        if sql.startswith("SELECT spec_id, partition, count(*), sum(record_count)"):
            return self.files
        if sql.startswith("SELECT count(*)"):
            return [[sum(files for _, _, files, _ in self.files)]]
        if "EXECUTE optimize" in sql:
            if any(text in sql for text in self.fails):
                raise TrinoQueryError("Query exceeded per-node memory limit of 1GB")
            return [["rewritten_data_files_count", 20], ["removed_delete_files_count", 0], ["added_data_files_count", 10]]
        return []

    def optimizes(self):
        return [sql for sql in self.statements if "EXECUTE optimize" in sql]

    def ranges(self):
        return [tuple(map(int, WHERE.match(sql).groups())) for sql in self.optimizes()]


def maintain(catalog, trino, table=TABLE):
    failed: list[str] = []
    maintenance.run_trino_table_maintenance(trino, table, failed=failed, catalog=catalog)
    return failed


def test_ten_partitions_to_a_statement_from_edge_to_edge(lake, capsys):
    trino = Trino(part(FIRST + i * W) for i in reversed(range(23)))
    assert maintain(make(lake), trino) == []
    assert trino.ranges() == [
        (FIRST, FIRST + 10 * W),
        (FIRST + 10 * W, FIRST + 20 * W),
        (FIRST + 20 * W, FIRST + 23 * W),
    ]
    out = capsys.readouterr().out
    assert re.search(
        rf"TRINO MAINTENANCE table={TABLE} job_id={FIRST}\.\.{FIRST + 10 * W} partitions=10 "
        r"rows=1000000 files_before=20 files_after=10 seconds=\d+",
        out,
    ), out


@pytest.mark.parametrize(
    "rows, to_a_statement",
    [(2_000_000, [2, 2, 1]), (5_000_000, [1, 1, 1, 1, 1]), (7_000_000, [1, 1, 1, 1, 1]), (100_000, [5])],
)
def test_rows_bound_a_statement_as_partitions_do(lake, rows, to_a_statement):
    """Partitions of trace hold 2 million rows: 2 at once took 0.52 GB of Trino's 1, 8 failed."""
    trino = Trino(part(FIRST + i * W, rows=rows) for i in range(5))
    assert maintain(make(lake), trino) == []
    assert [(high - low) // W for low, high in trino.ranges()] == to_a_statement


def test_the_measure_of_a_statement_is_one_line(lake, monkeypatch):
    monkeypatch.setattr(maintenance, "PER_STATEMENT", {"partitions": 10})
    trino = Trino(part(FIRST + i * W, rows=2_000_000) for i in range(12))
    assert maintain(make(lake), trino) == []
    assert [(high - low) // W for low, high in trino.ranges()] == [10, 2]


def test_partitions_of_one_file_are_not_counted_and_nothing_to_join_is_no_statement(lake):
    catalog = make(lake)
    trino = Trino([part(FIRST, files=1), part(FIRST + W, files=1)])
    assert maintain(catalog, trino) == []
    assert trino.optimizes() == []
    assert any("expire_snapshots" in sql for sql in trino.statements)
    assert any("remove_orphan_files" in sql for sql in trino.statements)

    # Far apart, with joined ones between: ten that have something to join make a statement.
    starts = [FIRST + i * 7 * W for i in range(11)]
    trino = Trino([part(start) for start in starts] + [part(start + W, files=1) for start in starts])
    assert maintain(catalog, trino) == []
    assert trino.ranges() == [(FIRST, starts[9] + W), (starts[10], starts[10] + W)]


def test_a_portion_that_fails_is_named_and_the_others_go_on(lake, monkeypatch, capsys):
    catalog = make(lake)
    second = f"job_id >= {FIRST + 10 * W} "
    trino = Trino([part(FIRST + i * W) for i in range(25)], fails=(second,))
    monkeypatch.setattr(maintenance, "TrinoClient", lambda base_uri: trino)
    monkeypatch.setattr(maintenance, "load_iceberg_catalog", lambda env: catalog)

    assert maintenance.run_trino({"TRINO_URI": "http://trino:8080"}) == 1

    assert len(trino.ranges()) == 3
    assert any("remove_orphan_files" in sql for sql in trino.statements)
    out = capsys.readouterr().out
    name = f"{TABLE} optimize job_id {FIRST + 10 * W}..{FIRST + 20 * W}"
    assert out.strip().splitlines()[-1] == f"TRINO MAINTENANCE FAILED: {name}"
    assert f"job_id={FIRST + 10 * W}..{FIRST + 20 * W} partitions=10 rows=1000000 files_before=20 files_after=failed" in out


@pytest.mark.parametrize("key", ["job_id", "hostname"])
def test_a_table_that_is_not_cut_by_job_id_is_optimized_whole(lake, key):
    trino = Trino()
    assert maintain(make(lake, "site_sonar", (None,), key), trino, "site_sonar") == []
    assert trino.optimizes() == ["ALTER TABLE lake.alice.site_sonar EXECUTE optimize"]
    assert not any("GROUP BY" in sql for sql in trino.statements)  # "$files" has no partition column then


def test_beside_files_of_an_older_width_the_edges_are_those_of_both(lake):
    """Trino takes a WHERE only on the edges of every width that has files, and then rewrites
    every file it reads once one of them is of an older width: a lone old file, too. Such a
    stretch, a million job_ids here, gets a statement of its own."""
    catalog = make(lake, widths=(500_000, W))
    old = [part(FIRST + i * 500_000, files=1, spec=0, specs=2) for i in range(4)]  # 2 M job_ids
    new = [part(FIRST - 2 * M, spec=1, specs=2), part(FIRST + M, spec=1, specs=2), part(FIRST + 3 * M, spec=1, specs=2)]
    trino = Trino(old + new)
    assert maintain(catalog, trino) == []
    assert trino.ranges() == [
        (FIRST - 2 * M, FIRST - M),  # does not reach over the old files
        (FIRST, FIRST + M),
        (FIRST + M, FIRST + 2 * M),
        (FIRST + 3 * M, FIRST + 4 * M),
    ]


def test_once_no_old_files_are_left_the_current_width_alone_counts(lake):
    trino = Trino([part(FIRST + 3 * W, spec=1, specs=2)])
    assert maintain(make(lake, widths=(500_000, W)), trino) == []
    assert trino.ranges() == [(FIRST + 3 * W, FIRST + 4 * W)]


def test_files_that_no_range_can_hold_get_the_whole_table_and_a_line(lake, capsys):
    """Files from before the table had partitions cannot be bounded by job_id."""
    trino = Trino([[0, [None], 3, 100], [1, [FIRST], 2, 100]])
    assert maintain(make(lake, widths=(None, W)), trino) == []
    assert trino.optimizes() == [f"ALTER TABLE lake.alice.{TABLE} EXECUTE optimize"]
    assert f"table={TABLE} has files that are not cut by job_id" in capsys.readouterr().out


def test_statements_that_cannot_be_planned_do_not_stop_the_clean_up(lake):
    class Gone:
        def load_table(self, name):
            raise RuntimeError("the catalogue does not answer")

    trino = Trino()
    assert maintain(Gone(), trino) == [f"{TABLE} optimize"]
    assert trino.optimizes() == []
    assert any("expire_snapshots" in sql for sql in trino.statements)
