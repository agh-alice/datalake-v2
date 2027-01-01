"""Is a column still full? Of each column of the tables that consumers read, how many values are empty, partition by
partition, from the counts Iceberg keeps with each file (`$files`, `readable_metrics`): no data is read.

V1 took in 38.7 million empty descriptions for months. The check asks for rows that are missing and descriptions
that cannot be read; a column that stays empty from a day on (a field renamed at CERN, a parser that misses it, a
collector that no longer writes it) shows in neither.

Most columns come and go with the kind of jobs, 0 to 100% from one partition to the next (mon_jdls_parsed, 29
December 2026), so only those count that were ALWAYS full: in each of the last WINDOW partitions of BIG rows and more
before the newest job ids. There have to be PARTITIONS of those that count the column; else nothing is said. Only the
latest, or one bad partition would keep a column from being judged for good.

The newest is a range of NEWEST_IDS job ids, judged together, not a number of partitions: a partition of
mon_jdls_parsed holds a tenth of what one of job_info holds, and it makes 4 to 5 a day. With two partitions a break of
a few hours would already be among those from before, and nothing said. A break that lasts gets there after some five
days of jobs; the logbook keeps the day it began.

A column without a count (not in the file, or no metrics written for it) is unknown, and never empty. Numbers and a
line, and no reason for a red night: after two weeks of nights it is decided anew.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from alice_ingest.views import CATALOG, SOURCE_SCHEMA, TrinoQueryError, _is_missing_table

TABLES = ("job_info", "trace", "trace_usage", "mon_jdls_parsed")
ALWAYS = 0.99  # of a column's values are there
BIG = 50_000  # rows of a partition that says something
NEWEST_IDS = 4_000_000  # what is judged: 2 partitions of job_info or trace, 8 of trace_usage, 20 of mon_jdls_parsed
PARTITIONS = 5  # big ones before those, or nothing is said
WINDOW = 20  # of those, the latest


def query(table: str) -> str:
    """One row a data file (tried on the real lake, Trino 484: 144 columns of 55 partitions in some 3 s)."""
    return (
        'SELECT json_format(CAST("partition" AS JSON)), record_count, '
        "CAST(readable_metrics AS map(varchar, map(varchar, json))) "
        f'FROM {CATALOG}.{SOURCE_SCHEMA}."{table}$files" WHERE content = 0'
    )


@dataclass(frozen=True)
class Fill:
    table: str
    columns: int
    always_full: int
    #: (column, share of its values that are there now) of those that were always full and are not
    no_longer: tuple[tuple[str, float], ...] = ()

    def line(self) -> str:
        names = ",".join(f"{name}({share:.1%})" for name, share in self.no_longer)
        return f"COLUMNS table={self.table} columns={self.columns} always_full={self.always_full} no_longer={names}"


def _partition(text: str):
    """The lowest job_id of the partition: the one field of it that is set (a table that was cut anew has two)."""
    values = json.loads(text)
    values = values.values() if isinstance(values, dict) else values
    return next((value for value in values if value is not None), 0)


def ask(client, table: str) -> Fill | None:
    """None where the lake has no such table, or too few partitions to say."""
    try:
        files = client.run(query(table), missing_ok=True)
    except TrinoQueryError as exc:
        if not _is_missing_table(exc):
            raise
        return None
    rows: dict = {}  # {partition: rows}
    counted: dict[str, dict] = {}  # {column: {partition: [rows with a count, empty values]}}
    for partition, found, metrics in files:
        partition = _partition(partition)
        rows[partition] = rows.get(partition, 0) + found
        for column, counts in (metrics or {}).items():
            of_column = counted.setdefault(column, {})
            empty = (counts or {}).get("null_value_count")
            if empty is None or empty == "null":
                continue
            known = of_column.setdefault(partition, [0, 0])
            known[0] += found
            known[1] += int(empty)
    order = sorted(rows)
    if not order:
        return None
    newest = [partition for partition in order if partition > order[-1] - NEWEST_IDS]
    before = [partition for partition in order if partition not in newest and rows[partition] >= BIG][-WINDOW:]
    if len(before) < PARTITIONS:
        return None

    def share(known: list[int]) -> float:
        return 1 - known[1] / known[0]

    full, gone = 0, []
    for column, found in sorted(counted.items()):
        then = [found[partition] for partition in before if partition in found]
        if len(then) < PARTITIONS or not all(share(known) >= ALWAYS for known in then):
            continue
        full += 1
        now = [sum(sums) for sums in zip(*(found[p] for p in newest if p in found))]
        if now and share(now) < ALWAYS:
            gone.append((column, share(now)))
    return Fill(table, len(counted), full, tuple(gone))
