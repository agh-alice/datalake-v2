"""Rows of the job tables in the lake, by job_id: find them, read them,
replace them, without touching the rest of the table.

pyiceberg can do all three with an `In` filter, and that is what made a night
grow with the lake: above 200 values it no longer compares the filter with the
files' statistics, so every lookup and every batch of an upsert read every file.
Here the files are chosen by their lowest and highest job_id.

That needs files with narrow ranges. Job ids grow roughly with time, so what a
night writes is narrow by itself; the partitions (`PARTITION_WIDTH`) keep it so
when Trino's weekly OPTIMIZE joins files, which it only does within a partition.
They also bound the largest file, and with it the memory it takes to replace one
row in it.
"""

from __future__ import annotations

import itertools
import math
import uuid
from bisect import bisect_left
from datetime import datetime, timedelta
from typing import Iterator, Sequence

from alice_ingest import runs, tracing

KEY = "job_id"

# Job ids per partition, by lake table. After the weekly OPTIMIZE a partition is
# one file, so this decides three numbers:
#
#   - files: the bucket should stay below 50,000 objects (Cyfronet's guide). At
#     450 million ids a year (one million jobs a day) these widths make 2,700
#     files of about 6 to 60 MB; at five times generation 1's traffic, 9,600.
#     trace_usage adds 900 of about 100 MB (242 bytes a row in a file, at the
#     15 lines a job has in the mean; measured 2026-12-27, made-up lines).
#   - memory: replacing one row of a partition takes all of it, decoded. For
#     50,000 new JDLs spread over 2 million ids of compacted partitions the
#     process took 6.2 GiB at a width of 500,000 and 3.1 at 200,000 (measured
#     2026-12-25, made-up JDLs). The other tables are far narrower: a partition
#     of trace_usage is 220 MB decoded (552 bytes a row, measured 2026-12-27).
#     A partition of trace_text is 1.4 GB decoded at 200,000 (6,949 bytes a text
#     in the mean, 549 real ones), and more where long traces lie together:
#     READ_BY_PARTS.
#     It grows with the lines: a job of 1,100 lines, the most kept, has 35 KB.
#   - partitions for Trino's OPTIMIZE, which opens at most 100 per writer: a week
#     of JDLs has 35, the busiest so far 78 (calculated). Narrower would not fit.
#     One `optimize` takes 2,000,000 ids (maintenance.py), so a width has to
#     divide that: four partitions of trace_usage, ten of trace_text.
#
# It takes effect when a table is created. A table that exists can be given
# another width at any time (docs/runbooks/ingestion-pipeline.md, section 8).
PARTITION_WIDTH = {
    "job_info": 2_000_000, "trace": 2_000_000, "mon_jdls_parsed": 200_000,
    "trace_usage": 500_000, "trace_text": 200_000,
}
# Anybody on the Grid writes into the texts of these tables, and they can be long: their files are read a few rows
# at a time, and rewritten so that only about REWRITE_BYTES of one is decoded, whatever is in it; a load that no
# memory is enough for would hold every job in `landing` back. pyiceberg reads a data file whole:
# `ArrowScan.to_record_batches` makes a list of its batches, and Arrow's dataset scanner under it decodes a row
# group at once (774 MB for 400 MB of long texts, 2026-12-28); apache/iceberg-python#3046, which would have
# streamed, was closed unmerged.
READ_BY_PARTS = frozenset({"trace_text"})
# Rows read at a time, and rows to a page in such a table's files: a page is decoded as a whole, and pyiceberg
# puts 20,000 rows into one (with them the same read took 952 MB, with 64 rows 54). Costs 1% of space.
FEW_ROWS = 64
REWRITE_BYTES = 400_000_000
# Columns that keep 64-bit offsets: one batch of long texts can hold more than 32 bits
# count (2 GiB, at 16 KB a text in the mean), and narrowing it then fails.
_WIDE = frozenset({"text"})


def open_table(catalog, name: str):
    """The pyiceberg table, or None when it does not exist (yet)."""
    from pyiceberg.exceptions import NoSuchTableError

    try:
        return catalog.load_table(name)
    except NoSuchTableError:
        return None


def files_with(table, job_ids: Sequence[int]) -> list:
    """The data files (pyiceberg scan tasks) that can have a row of one of these
    jobs, by their statistics. `job_ids` must be sorted."""
    from pyiceberg.expressions import And, GreaterThanOrEqual, LessThanOrEqual

    if not job_ids:
        return []
    # The range alone already rules out most partitions, without opening the
    # lists of their files.
    between = And(GreaterThanOrEqual(KEY, job_ids[0]), LessThanOrEqual(KEY, job_ids[-1]))
    return [task for task in table.scan(row_filter=between).plan_files() if _can_have(table, task.file, job_ids)]


def _can_have(table, file, job_ids: Sequence[int]) -> bool:
    from pyiceberg.conversions import from_bytes

    field = table.schema().find_field(KEY)
    lowest, highest = (
        default if (value := (bounds or {}).get(field.field_id)) is None else from_bytes(field.field_type, value)
        for bounds, default in ((file.lower_bounds, job_ids[0]), (file.upper_bounds, job_ids[-1]))
    )
    i = bisect_left(job_ids, lowest)
    return i < len(job_ids) and job_ids[i] <= highest


def read_file(table, task, columns: Sequence[str] = ("*",)):
    """All rows of one data file as an Arrow table, in the table's schema of
    today: columns the file does not have yet are NULL."""
    from pyiceberg.expressions import AlwaysTrue
    from pyiceberg.io.pyarrow import ArrowScan

    schema = table.schema() if "*" in columns else table.schema().select(*columns)
    rows = ArrowScan(table.metadata, table.io, schema, AlwaysTrue()).to_table([task])
    if not task.delete_files:
        _all_read(task, rows.num_rows)
    return rows


def _all_read(task, rows: int) -> None:
    # What is read of a file decides what a new one will have in its place, and what
    # retention deletes. So not on trust.
    if rows != task.file.record_count:
        raise OSError(f"{task.file.file_path}: read {rows} rows, it has {task.file.record_count}")


def batches_of(table, task) -> Iterator:
    """The rows of one data file in record batches, as many as it has or an error. For READ_BY_PARTS a few at a
    time, where that needs nothing of pyiceberg's: the file has the table's columns by their field ids, and no
    delete files. Anything else is read as by `read_file`."""
    if table.name()[-1] in READ_BY_PARTS and not task.delete_files:
        import pyarrow.parquet as pq

        columns = {str(field.field_id).encode(): field.name for field in table.schema().fields}
        with table.io.new_input(task.file.file_path).open() as source:
            file = pq.ParquetFile(source, buffer_size=8 << 20)
            found = {(f.metadata or {}).get(b"PARQUET:field_id"): f.name for f in file.schema_arrow}
            if found == columns and len(file.schema_arrow) == len(columns):
                read = 0
                for batch in file.iter_batches(FEW_ROWS):
                    read += batch.num_rows
                    yield batch
                _all_read(task, read)
                return
    batches = read_file(table, task).to_batches()
    while batches:
        yield batches.pop(0)  # let go as they are used


def _is_one_of(rows, job_ids):
    import pyarrow.compute as pc

    return pc.is_in(rows[KEY], value_set=job_ids)


def read_rows(table, job_ids: Sequence[int], columns: Sequence[str] = ("*",)) -> Iterator:
    """The rows of these jobs, as one Arrow table per file that has any."""
    import pyarrow as pa

    job_ids = sorted(job_ids)
    wanted = pa.array(job_ids, pa.int64())
    for task in files_with(table, job_ids):
        rows = read_file(table, task, columns)
        rows = rows.filter(_is_one_of(rows, wanted))
        if rows.num_rows:
            yield rows


class Reader:
    """`read_rows` for many lookups in ascending order: `job_ids` are all the
    jobs that will be asked for. Each file is read once; what it has of these
    jobs is kept until the lookups have gone past it. `kept`: what is kept of
    those rows, when not all; the file is then read by `batches_of`, and each
    batch is reduced before the next is read."""

    def __init__(self, table, job_ids: Sequence[int], kept=None):
        import pyarrow as pa

        self._table, self._kept = table, kept
        job_ids = sorted(job_ids)
        self._wanted = pa.array(job_ids, pa.int64())
        self._tasks = files_with(table, job_ids) if table is not None else []
        self._read: dict = {}

    def rows(self, job_ids: Sequence[int]) -> Iterator:
        import pyarrow as pa

        job_ids = sorted(job_ids)
        wanted = pa.array(job_ids, pa.int64())
        overlapping = [task for task in self._tasks if _can_have(self._table, task.file, job_ids)]
        paths = {task.file.file_path for task in overlapping}
        self._read = {path: rows for path, rows in self._read.items() if path in paths}
        for task in overlapping:
            if (rows := self._read.get(task.file.file_path)) is None:
                rows = self._read[task.file.file_path] = self._of_the_wanted(task)
            if (found := rows.filter(_is_one_of(rows, wanted))).num_rows:
                yield found

    def _of_the_wanted(self, task):
        import pyarrow as pa

        if self._kept is None:
            rows = read_file(self._table, task)
            return _plain(rows.filter(_is_one_of(rows, self._wanted)))
        kept = [self._kept(pa.Table.from_batches([batch])) for batch in batches_of(self._table, task)]
        if not kept:  # no batch at all: every row of the file has been deleted
            kept = [self._kept(self._table.schema().as_arrow().empty_table())]
        # Once for the file, not batch by batch: Arrow hashes the wanted ids anew at every call, 107 ms for
        # 800,000 of them (timed by itself, 2026-12-28): some five minutes for a file of 200,000 rows.
        rows = pa.concat_tables(kept)
        return rows.filter(_is_one_of(rows, self._wanted))


def latest(table, column: str):
    """A moment that nothing in this timestamp column exceeds, from the table's
    metadata, without reading any data; None when the metadata does not say."""
    from pyiceberg.conversions import from_bytes

    field = table.schema().find_field(column)
    bounds = [task.file.upper_bounds.get(field.field_id) for task in table.scan().plan_files()]
    if not bounds or None in bounds:
        return None
    micros = max(from_bytes(field.field_type, bound) for bound in bounds)
    return datetime(1970, 1, 1) + timedelta(microseconds=micros)


def replace_rows(table, data) -> None:
    """Put the rows of `data` (Arrow, one per job) into the table, in place of
    whatever rows it has of the same jobs. One commit: a reader, and a run that
    starts after this one was killed, sees all of it or nothing.

    Files in the lake cannot be changed, so a file with rows that go is replaced
    by one without them. Partition by partition, so that no more than one is in
    memory; of READ_BY_PARTS no more than REWRITE_BYTES of one, in several
    files. If the process dies before the commit, the files it has written are
    never referred to; the weekly maintenance removes them (`remove_orphan_files`)."""
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyiceberg.io.pyarrow import _check_pyarrow_schema_compatible

    if not data.num_rows:
        return
    job_ids = sorted(data[KEY].to_pylist())
    if twice := sorted({a for a, b in itertools.pairwise(job_ids) if a == b}):
        raise ValueError(f"{'.'.join(table.name())}: {len(twice)} job(s) with more than one new row: {twice[:20]}")
    _check_pyarrow_schema_compatible(table.schema(), data.schema, format_version=table.format_version)
    data, given = _plain(data), pa.array(job_ids, pa.int64())

    old_files, new_files, commit, numbers = [], [], uuid.uuid4(), itertools.count()
    there_already = 0  # rows that the new ones take the place of
    at_most = REWRITE_BYTES if table.name()[-1] in READ_BY_PARTS else math.inf
    with tracing.phases(table=table.name()[-1]):  # reading and writing take turns, a partition at a time: a span for each, added up
        with tracing.timed("read old files"):
            found_files = files_with(table, job_ids)
        for part, rows, tasks in _by_partition(table, data, found_files):
            held = sum(piece.nbytes for piece in rows)
            for task in tasks:
                with tracing.timed("read old files"):
                    found = pc.sum(_is_one_of(read_file(table, task, (KEY,)), given)).as_py()  # None: no row at all
                if found:
                    there_already += found
                    old_files.append(task.file)
                    # Piece by piece: a partition can be a gigabyte, and this copies.
                    for batch in tracing.timed_each("read old files", batches_of(table, task)):
                        rows.append(_without(batch, given))
                        del batch  # or the last one is still held while the next partition is read
                        held += rows[-1].nbytes
                        if held >= at_most:
                            with tracing.timed("write files"):
                                new_files += _write_together(table, part, rows, commit, numbers)
                            held = 0
            if rows:
                with tracing.timed("write files"):
                    new_files += _write_together(table, part, rows, commit, numbers)

        unparsed = None
        if "jdl_parse_ok" in data.column_names:  # descriptions that the parser could not read (jdl.py)
            unparsed = runs.reckon(lambda: pc.sum(pc.equal(data["jdl_parse_ok"], False)).as_py() or 0)
        swap_files(table, old_files, new_files)
    tracing.wrote(rows=data.num_rows, there_already=there_already, first_job=job_ids[0], last_job=job_ids[-1])
    # Counted only once they are committed: a commit that fails is tried again with the same rows.
    name = table.name()[-1]
    runs.add(name, "rows", data.num_rows)
    runs.add(name, "there_already", there_already)
    runs.add(name, "unparsed", unparsed)


def _write_together(table, part, pieces: list, commit: uuid.UUID, numbers) -> list:
    """The rows of `pieces` as new files; the list is emptied, or they would be held
    while the files are written and what follows is read."""
    import pyarrow as pa

    merged = pa.concat_tables(pieces, promote_options="default")
    pieces.clear()
    return _write_files(table, part, merged, commit, numbers)


def swap_files(table, old_files: list, new_files: list) -> None:
    """One commit: `old_files` go and `new_files` come."""
    # Reckoned before it: after the commit nothing that is only counted stands before what has to follow.
    written = runs.reckon(lambda: sum(file.file_size_in_bytes for file in new_files))
    replaced = runs.reckon(lambda: sum(file.file_size_in_bytes for file in old_files))
    with tracing.span("commit", table=table.name()[-1]):
        with table.transaction() as transaction:
            with _snapshot(transaction, table.io, replaces=bool(old_files)) as snapshot:
                for file in old_files:
                    snapshot.delete_data_file(file)
                for file in new_files:
                    snapshot.append_data_file(file)
    tracing.wrote(bytes=written)  # None, where it could not be worked out, adds nothing
    name = table.name()[-1]
    for what, files, size in (("written", new_files, written), ("replaced", old_files, replaced)):
        runs.add(name, f"files_{what}", len(files))
        runs.add(name, f"bytes_{what}", size)


def _without(batch, job_ids):
    """The rows of one batch that stay. In a function, so that the batch itself is
    let go with it."""
    import pyarrow as pa
    import pyarrow.compute as pc

    piece = pa.Table.from_batches([batch])
    return _plain(piece.filter(pc.invert(_is_one_of(piece, job_ids))))


def _plain(rows):
    """Strings with 32-bit offsets, whatever they came with: with a hundred
    columns, most of them empty, the offsets are a good part of the memory.
    Except `_WIDE`, which get 64-bit ones."""
    import pyarrow as pa

    def narrowed(field):
        if field.name in _WIDE:
            return field.with_type(pa.large_string())
        return field.with_type(pa.string()) if pa.types.is_large_string(field.type) else field

    return rows.cast(pa.schema([narrowed(f) for f in rows.schema]))


def _by_partition(table, data, tasks) -> Iterator[tuple[object, list, list]]:
    """(partition, [its new rows], [its files]) for each one that has either; the
    partition is None when the rows can belong to several. A file from before the
    table had its present partitions comes by itself."""
    import pyarrow.compute as pc

    spec = table.spec()
    files: dict = {}
    for task in tasks:
        current = task.file.spec_id == spec.spec_id
        files.setdefault(tuple(task.file.partition) if current else task.file.file_path, []).append(task)

    if spec.is_unpartitioned():
        yield None, [data], files.pop((), [])
    else:
        (field,) = spec.fields
        part_of = field.transform.pyarrow_transform(table.schema().find_field(KEY).field_type)(data[KEY])
        for part in pc.unique(part_of).to_pylist():
            yield part, [data.filter(pc.equal(part_of, part))], files.pop((part,), [])
    for rest in files.values():
        yield None, [], rest


def _write_files(table, part, rows, commit: uuid.UUID, numbers) -> list:
    """pyiceberg's `_dataframe_to_data_files`, without its splitting the rows by
    partition where they are known to be of one: that takes two more copies."""
    from pyiceberg.io.pyarrow import _dataframe_to_data_files, bin_pack_arrow_table, pyarrow_to_schema, write_file
    from pyiceberg.partitioning import PartitionFieldValue, PartitionKey
    from pyiceberg.table import TableProperties, WriteTask

    if not rows.num_rows:
        return []
    if part is None:
        return list(_dataframe_to_data_files(table.metadata, rows, table.io, commit, numbers))
    (field,) = table.spec().fields
    key = PartitionKey([PartitionFieldValue(field, part)], table.spec(), table.schema())
    schema = pyarrow_to_schema(rows.schema, table.schema().name_mapping, format_version=table.format_version)
    size = int(table.properties.get(TableProperties.WRITE_TARGET_FILE_SIZE_BYTES, TableProperties.WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT))
    tasks = (
        WriteTask(write_uuid=commit, task_id=next(numbers), schema=schema, record_batches=batches, partition_key=key)
        for batches in bin_pack_arrow_table(rows, size)
    )
    return list(write_file(table.io, table.metadata, tasks))


def _snapshot(transaction, io, replaces: bool):
    """pyiceberg's own snapshot producers, with two differences:

    - It has none that both replaces files and joins the lists of files (manifests):
      without that, every commit adds two or three for the next one to open, for ever.
    - A commit that comes second fails. Since 0.12 pyiceberg would make it again on top
      of the other one, without looking for conflicts, because these are appends to it.
      But which files go, and that a job is new, was read from the table as it was
      before: two runs with the same new job would both insert it."""
    from pyiceberg.exceptions import CommitFailedException
    from pyiceberg.table.snapshots import Operation
    from pyiceberg.table.update.snapshot import _MergeAppendFiles, _OverwriteFiles

    class Once:
        def _refresh_for_retry(self):
            raise CommitFailedException("somebody else has changed the table since it was read")

    class AppendFiles(Once, _MergeAppendFiles):
        pass

    class ReplaceFiles(Once, _OverwriteFiles, _MergeAppendFiles):
        def _existing_manifests(self):
            # A list that says only which files an earlier commit removed.
            return [m for m in super()._existing_manifests() if m.has_added_files() or m.has_existing_files()]

    if not replaces:
        return AppendFiles(operation=Operation.APPEND, transaction=transaction, io=io)
    return ReplaceFiles(operation=Operation.OVERWRITE, transaction=transaction, io=io)
