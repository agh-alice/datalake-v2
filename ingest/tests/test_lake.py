"""alice_ingest.lake against a real (local) Iceberg table: the right rows, in
one commit, and no file opened that has none of them."""

from __future__ import annotations

import random

import pyarrow as pa
import pytest
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import TruncateTransform
from pyiceberg.types import LongType, NestedField, StringType

from alice_ingest import lake as lake_tables

WIDTH = 10


@pytest.fixture
def table(lake):
    return make_table(lake)


def make_table(lake, name="t", width=WIDTH, **properties):
    catalog = lake.catalog()
    catalog.create_namespace_if_not_exists("alice")
    schema = Schema(NestedField(1, "job_id", LongType(), required=True), NestedField(2, "v", StringType()))
    fields = [PartitionField(1, 1000, TruncateTransform(width), "job_id_trunc")] if width else []
    properties = {"commit.manifest-merge.enabled": "true", **{k: str(v) for k, v in properties.items()}}
    return catalog.create_table(f"alice.{name}", schema, partition_spec=PartitionSpec(*fields), properties=properties)


def rows(values: dict, column="v"):
    schema = pa.schema([pa.field("job_id", pa.int64(), nullable=False), pa.field(column, pa.string())])
    return pa.table([list(values), list(values.values())], schema=schema)


def content(lake, name="t") -> dict:
    found = lake.rows(name)
    assert len({row["job_id"] for row in found}) == len(found)
    return {row["job_id"]: row["v"] for row in found}


@pytest.fixture
def opened(monkeypatch):
    """The lowest job_id of each data file that is read, with the columns."""
    seen, read_file = [], lake_tables.read_file

    def counted(table, task, columns=("*",)):
        found = read_file(table, task, columns)
        seen.append((min(found["job_id"].to_pylist()), columns))
        return found

    monkeypatch.setattr(lake_tables, "read_file", counted)
    return seen


@pytest.mark.parametrize("width", [WIDTH, 1000, None])
def test_the_same_as_a_dictionary(lake, width):
    """Random inserts and updates, dense and sparse, against a model."""
    make_table(lake, width=width)
    rng, model = random.Random(width), {}
    for step in range(25):
        low = rng.randrange(100)
        new = {rng.randrange(low, low + rng.choice([5, 100])): f"{step}" for _ in range(rng.randrange(1, 30))}
        lake_tables.replace_rows(lake.catalog().load_table("alice.t"), rows(new))
        model.update(new)
        assert content(lake) == model
        wanted = [rng.randrange(200) for _ in range(20)]
        found = lake_tables.read_rows(lake.catalog().load_table("alice.t"), wanted)
        assert {r["job_id"]: r["v"] for t in found for r in t.to_pylist()} == {j: model[j] for j in wanted if j in model}


def test_one_commit_and_only_the_files_concerned(lake, table, opened):
    lake_tables.replace_rows(table, rows({j: "old" for j in range(100)}))
    assert len(lake.catalog().load_table("alice.t").snapshots()) == 1
    assert opened == []

    table = lake.catalog().load_table("alice.t")
    lake_tables.replace_rows(table, rows({31: "new", 78: "new", 205: "new"}))
    assert len(table.snapshots()) == 2
    # The keys first; both files have one of the rows, so they are read in full.
    assert opened == [(30, ("job_id",)), (30, ("*",)), (70, ("job_id",)), (70, ("*",))]
    assert content(lake) == {j: "old" for j in range(100)} | {31: "new", 78: "new", 205: "new"}
    # A new row between others costs a look at the keys, and no rewriting.
    lake_tables.replace_rows(table, rows({250: "x", 259: "x"}))
    opened.clear()
    lake_tables.replace_rows(table, rows({255: "x"}))
    assert opened == [(250, ("job_id",))]


def test_lookups_do_not_grow_with_the_lake(lake, table, opened):
    for start in range(0, 3000, 500):
        lake_tables.replace_rows(table, rows({j: "x" for j in range(start, start + 500)}))
    wanted = list(range(1000, 1025)) + [2001]
    assert sum(found.num_rows for found in lake_tables.read_rows(table, wanted)) == 26
    assert sorted(low for low, _ in opened) == [1000, 1010, 1020, 2000]
    # More than the 200 values above which pyiceberg gives up comparing them.
    opened.clear()
    assert sum(found.num_rows for found in lake_tables.read_rows(table, range(1000, 1300))) == 300
    assert len(opened) == 30


def test_reader_opens_each_file_once(lake, table, opened):
    lake_tables.replace_rows(table, rows({j: str(j) for j in range(0, 200, 2)}))
    wanted = [1, 2, 3, 4, 8, 12, 14, 33, 34, 58, 60, 62, 64, 100, 198, 500]
    reader = lake_tables.Reader(table, wanted)
    got = {}
    for i in range(0, len(wanted), 3):
        got |= {r["job_id"]: r["v"] for t in reader.rows(wanted[i : i + 3]) for r in t.to_pylist()}
        assert len(reader._read) <= 3
    assert got == {j: str(j) for j in wanted if j % 2 == 0 and j < 200}
    assert [low for low, _ in opened] == [0, 10, 30, 50, 60, 100, 190]
    assert list(lake_tables.Reader(None, wanted).rows(wanted)) == []


def test_two_new_rows_for_one_job_are_refused(lake, table):
    lake_tables.replace_rows(table, rows({1: "a"}))
    twice = pa.concat_tables([rows({1: "b", 2: "b"}), rows({2: "c"})])
    with pytest.raises(ValueError, match=r"alice.t: 1 job\(s\) with more than one new row: \[2\]"):
        lake_tables.replace_rows(table, twice)
    assert content(lake) == {1: "a"}


def test_dies_before_the_commit(lake, table, monkeypatch):
    lake_tables.replace_rows(table, rows({1: "a", 2: "a"}))
    with monkeypatch.context() as patch:
        patch.setattr(lake_tables, "_snapshot", lambda *a, **kw: 1 / 0)
        with pytest.raises(ZeroDivisionError):
            lake_tables.replace_rows(table, rows({1: "b", 3: "b"}))
    assert content(lake) == {1: "a", 2: "a"}


def test_a_file_that_is_not_read_in_full_is_not_replaced(lake, table, monkeypatch):
    from pyiceberg.io.pyarrow import ArrowScan

    lake_tables.replace_rows(table, rows({1: "a", 2: "a", 3: "a"}))
    with monkeypatch.context() as patch:
        whole = ArrowScan.to_table
        patch.setattr(ArrowScan, "to_table", lambda self, tasks: whole(self, tasks).slice(0, 2))
        with pytest.raises(OSError, match="read 2 rows, it has 3"):
            lake_tables.replace_rows(table, rows({1: "b"}))
    assert content(lake) == {1: "a", 2: "a", 3: "a"}


def test_somebody_else_commits_in_between(lake, table):
    """OPTIMIZE by Trino, for one. Files that are no longer the table's must not
    be replaced: that would bring rows back, or lose them."""
    lake_tables.replace_rows(table, rows({1: "a", 2: "a"}))
    late = [lake.catalog().load_table("alice.t") for _ in range(2)]
    lake_tables.replace_rows(table, rows({2: "b"}))
    for behind, new in zip(late, ({1: "c"}, {3: "c"})):
        with pytest.raises(CommitFailedException):
            lake_tables.replace_rows(behind, rows(new))
    assert content(lake) == {1: "a", 2: "b"}


def test_two_runs_with_the_same_new_job(lake, table):
    """After a failover the lock no longer keeps them apart. The table has no unique
    key, so the second insert must fail, not be made again on top of the first."""
    late = lake.catalog().load_table("alice.t")
    lake_tables.replace_rows(table, rows({1: "a", 2: "a"}))
    with pytest.raises(CommitFailedException):
        lake_tables.replace_rows(late, rows({2: "b", 3: "b"}))
    assert content(lake) == {1: "a", 2: "a"}


def test_columns_the_batch_does_not_have_and_files_do_not_have(lake, table):
    lake_tables.replace_rows(table, rows({1: "a", 2: "a"}))
    with table.update_schema() as update:
        update.add_column("w", StringType())
    lake_tables.replace_rows(table, rows({2: "b"}, column="w"))
    assert sorted(lake.rows("t"), key=lambda r: r["job_id"]) == [
        {"job_id": 1, "v": "a", "w": None},
        {"job_id": 2, "v": None, "w": "b"},
    ]


def test_table_with_files_from_before_it_had_partitions(lake):
    table = make_table(lake, width=None)
    lake_tables.replace_rows(table, rows({j: "a" for j in range(30)}))
    with table.update_spec() as update:
        update.add_field("job_id", TruncateTransform(WIDTH), "job_id_trunc")
    table = lake.catalog().load_table("alice.t")
    lake_tables.replace_rows(table, rows({5: "b", 40: "b"}))
    lake_tables.replace_rows(table, rows({5: "c", 6: "c"}))
    assert content(lake) == {j: "a" for j in range(30)} | {5: "c", 6: "c", 40: "b"}


def test_one_partition_is_in_memory_at_a_time(lake, monkeypatch):
    """A full partition of descriptions is gigabytes; two of them do not fit."""
    table = make_table(lake, width=1000)
    lake_tables.replace_rows(table, rows({j: f"{j:05}" * 800 for j in range(4000)}))  # 4 MB a partition
    held, read_file = [], lake_tables.read_file

    def measured(table, task, columns=("*",)):
        if columns == (lake_tables.KEY,):  # the first look at a partition's file
            held.append(pa.total_allocated_bytes())
        return read_file(table, task, columns)

    monkeypatch.setattr(lake_tables, "read_file", measured)
    lake_tables.replace_rows(table, rows({j: "new" for j in range(0, 4000, 1000)}))

    assert len(held) == 4
    assert max(held) - held[0] < 1_000_000, held


def test_another_width_for_a_table_that_exists(lake, table):
    lake_tables.replace_rows(table, rows({j: "a" for j in range(60)}))
    with table.update_spec() as update:
        update.remove_field("job_id_trunc")
        update.add_field("job_id", TruncateTransform(3 * WIDTH), "job_id_trunc_30")
    table = lake.catalog().load_table("alice.t")
    lake_tables.replace_rows(table, rows({5: "b", 70: "b"}))
    lake_tables.replace_rows(table, rows({5: "c", 6: "c", 45: "c"}))
    assert content(lake) == {j: "a" for j in range(60)} | {5: "c", 6: "c", 45: "c", 70: "b"}
    found = lake_tables.read_rows(table, [5, 44, 45])
    assert sorted((r["job_id"], r["v"]) for t in found for r in t.to_pylist()) == [(5, "c"), (44, "a"), (45, "c")]


def test_the_lists_of_files_do_not_pile_up(lake):
    """Every commit opens all of them."""
    table = make_table(lake, **{"commit.manifest.min-count-to-merge": 5})
    for night in range(30):
        lake_tables.replace_rows(table, rows({night: "x", night + 1: "x"}))
        assert len(table.current_snapshot().manifests(table.io)) <= 6
    assert content(lake) == {j: "x" for j in range(31)}
