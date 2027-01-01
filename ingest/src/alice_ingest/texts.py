"""`trace_text`: the text of each job's trace, without the lines kept elsewhere. `landing` keeps it packed
(zlib, with a dictionary of words that texts share); the lake has `job_id` and `text`, plain, and nothing of
the packing.

A row comes with its `trace` row and is replaced as a whole, so what to read is found as for `trace_usage`:
by the transaction that wrote it (pipeline.py, `_Pass`). A row that does not unpack to a text with its MD5 is
not loaded: it is printed, retention holds its job back and the check shows it as missing. The night goes on.

The load is a step of its own in the nightly (`run-texts`, pipeline.py).

What stands instead of a job's text where the fetcher kept none is counted by the check (`NoText`).

Anybody on the Grid writes into these texts, so a slice is bounded by bytes beside rows: by packed bytes in
what is read from `landing` (pipeline.py, `PACKED_SLICE_BYTES`), and by plain bytes in what is unpacked of it,
where the slice ends early if it has to.
"""

from __future__ import annotations

import hashlib
import zlib
from dataclasses import dataclass
from typing import Mapping

import dlt
import sqlalchemy as sa

from alice_ingest import events, pipeline, runs, tracing
from alice_ingest.descriptions import NEWEST_IDS, RED_AT_LEAST, RED_SHARE
from alice_ingest.views import CATALOG, SOURCE_SCHEMA, TrinoQueryError, _is_missing_table

# The fetcher keeps at most 512 KiB (524,288 bytes) of a text, shortening a longer one in its middle. This
# guards the memory and is wider, so that a change there does not make rows refused here.
LIMIT = 1024 * 1024
# What of a slice is held as Python strings at a time. A string with one emoji takes four bytes for every
# character of it, so 500 MB of text could take 2 GB.
BYTES_AS_STRINGS = 32_000_000
# What a slice holds at the most, unpacked. 50,000 texts of the mean 6,949 bytes are 350 MB (549 real ones,
# 2026-12-27), 50,000 of the limit would be 50 GB.
SLICE_BYTES = 500_000_000
SHOWN = 20  # of the rows that are not loaded, so many job_ids are printed

# What the fetcher writes instead of a job's text: where its search still finds something after the mask,
# with the kind behind it, and where it could not make one.
WITHHELD = "text withheld: "
NOT_MADE = "text not kept: could not be made"
TABLE = f"{CATALOG}.{SOURCE_SCHEMA}.{pipeline.TEXT_TABLE}"
NEWEST_ID = f"SELECT max(job_id) FROM {TABLE}"


def unpacked(packed: bytes, words: bytes | None, md5: str) -> tuple[str, int]:
    """(the text of a row, its bytes); ValueError says why there is none."""
    if words is None:
        raise ValueError("no dictionary")
    unpacking = zlib.decompressobj(zdict=words)
    try:
        plain = unpacking.decompress(packed, LIMIT + 1)
    except zlib.error:
        raise ValueError("does not unpack") from None
    if len(plain) > LIMIT:
        raise ValueError(f"unpacks to more than {LIMIT} bytes")
    if not unpacking.eof:
        raise ValueError("ends early")
    if hashlib.md5(plain, usedforsecurity=False).hexdigest() != md5:
        raise ValueError("another MD5")
    try:
        return plain.decode("utf-8"), len(plain)
    except UnicodeDecodeError:
        raise ValueError("not UTF-8") from None


def _read(url: str, wanted: str, most: int | None):
    """The packed rows of one slice, in the order of job_id, as one Arrow table; `most`: so many at the most."""
    import connectorx

    query = f"SELECT job_id, dictionary, packed, md5 FROM {pipeline.TEXT_TABLE} WHERE {wanted} ORDER BY job_id"
    query += f" LIMIT {most}" if most else ""
    return connectorx.read_sql(url, query, return_type="arrow", protocol="binary")


def _plain_rows(batch, words: Mapping[int, bytes], through):
    """The rows of a slice as the lake has them. Ends the slice early when it holds SLICE_BYTES, and when
    only `through.most` rows of it were read; and tells what the next one has to read."""
    import pyarrow as pa

    job_ids, strings, chunks, refused, held, as_strings, last = [], [], [], [], 0, 0, None

    def into_arrow():  # 64-bit offsets: with 32 bits, 2 GiB of text is the most that one column can hold
        chunks.append(pa.array(strings, pa.large_string()))
        strings.clear()

    columns = [batch.column(name).to_pylist() for name in ("job_id", "dictionary", "packed", "md5")]
    unpack = tracing.timing("unpack", unpacked)
    seen = 0
    for job_id, dictionary, packed, md5 in zip(*columns):
        if held >= SLICE_BYTES:
            through.cut_short(last)
            break
        seen += 1
        last = job_id
        try:
            text, size = unpack(packed, words.get(dictionary), md5)
        except ValueError as exc:
            refused.append((job_id, str(exc)))
            continue
        job_ids.append(job_id)
        strings.append(text)
        held, as_strings = held + size, as_strings + size
        if as_strings >= BYTES_AS_STRINGS:
            into_arrow()
            as_strings = 0
    else:
        if batch.num_rows == through.most:  # as many as were asked for: the slice may go on
            through.cut_short(last)
    # As many as fill a slice, by the mean of these, or what is read and not unpacked would be read again for
    # every slice. All, where none could be unpacked: they would else go by in small bites.
    through.most = SLICE_BYTES * seen // held + 1 if held else None
    if strings:
        into_arrow()
    runs.add(pipeline.TEXT_TABLE, "not_loaded", len(refused))
    if refused:
        shown = "; ".join(f"{job_id} {why}" for job_id, why in refused[:SHOWN])
        print(f"TEXT table={pipeline.TEXT_TABLE} not_loaded={len(refused)}: {shown}")
    return pa.table({"job_id": pa.array(job_ids, pa.int64()), "text": pa.chunked_array(chunks, pa.large_string())})


def build_source(pg_url: str, env: Mapping[str, str], through):
    """A resource of its own and not dlt's `sql_database`, which would take the packed columns into the lake's
    schema."""

    @dlt.resource(name=pipeline.TEXT_TABLE)
    def trace_text():
        url = events._bounded(pipeline._with_work_mem(pg_url))  # or a server that is gone is waited for
        # AUTOCOMMIT: the slice is read on a connection of connectorx's, and no transaction stays open meanwhile.
        driver = sa.make_url(url).set(drivername="postgresql+psycopg2")  # as dlt's own
        engine = sa.create_engine(driver, isolation_level="AUTOCOMMIT")
        try:
            with engine.connect() as conn:
                wanted = through.begin(pipeline.TEXT_TABLE, conn, dlt.current.resource_state(), env)
                # A span round the reading itself, so that one that fails is seen.
                with tracing.span("read landing", table=pipeline.TEXT_TABLE) as reading:
                    with tracing.timed("read"):
                        batch = _read(url, wanted, through.most)
                    tracing.note(reading, returned_rows=batch.num_rows)
                numbers = batch.column("dictionary").unique().to_pylist()
                rows = conn.execute(
                    sa.text("SELECT dictionary, words FROM trace_text_dictionary WHERE dictionary = ANY(:numbers)"),
                    {"numbers": numbers},
                )
                words = {dictionary: bytes(found) for dictionary, found in rows}
        finally:
            engine.dispose()
        yield _plain_rows(batch, words, through)

    resource = trace_text()
    resource.apply_hints(
        **pipeline._upsert_hints(pipeline.TEXT_TABLE),
        columns={
            "job_id": {"data_type": "bigint", "nullable": False},
            "text": {"data_type": "text", "nullable": True},
            **pipeline.LOAD_ID_HINT,
        },
    )
    return resource


build_source.lake_table = pipeline.TEXT_TABLE


# --------------------------------------------------------------------------
# The check (`check-freshness`): how many of the newest texts are the fetcher's own words instead of a
# job's. Many would be a mask that no longer works, traces of a new shape, or a fault of the fetcher; the
# rows are there, so no comparison would tell.
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class NoText:
    texts: int
    withheld: int = 0
    not_made: int = 0
    withheld_ids: tuple[int, ...] = ()
    not_made_ids: tuple[int, ...] = ()

    def summary(self) -> str:
        """One line."""
        line = f"TEXTS newest_ids={NEWEST_IDS} texts={self.texts} withheld={self.withheld} not_made={self.not_made}"
        for name, ids in (("withheld_job_ids", self.withheld_ids), ("not_made_job_ids", self.not_made_ids)):
            if ids:
                line += f" {name}=" + ",".join(map(str, ids))
        return line

    @property
    def faults(self) -> list[str]:
        """What makes the night red: each kind by itself, as for the descriptions (descriptions.py)."""
        limit = max(RED_AT_LEAST, RED_SHARE * self.texts)
        return [
            f"{count} of the {self.texts} newest texts {what} the fetcher"
            for count, what in ((self.withheld, "were withheld by"), (self.not_made, "could not be made by"))
            if count > limit
        ]


def ask(client) -> NoText:
    try:
        ((newest,),) = client.run(NEWEST_ID, missing_ok=True)
    except TrinoQueryError as exc:
        if not _is_missing_table(exc):  # none yet: before the first dictionary
            raise
        return NoText(0)
    if newest is None:
        return NoText(0)
    among = f"job_id > {newest - NEWEST_IDS} AND job_id <= {newest}"
    kinds = (f"starts_with(text, '{WITHHELD}')", f"text = '{NOT_MADE}'")
    counted = ", ".join(f"count_if({kind})" for kind in kinds)
    ((found, *counts),) = client.run(f"SELECT count(*), {counted} FROM {TABLE} WHERE {among}")

    def some(condition: str, count: int) -> tuple[int, ...]:
        if not count:
            return ()
        rows = client.run(f"SELECT job_id FROM {TABLE} WHERE {among} AND {condition} ORDER BY job_id DESC LIMIT 5")
        return tuple(row[0] for row in rows)

    return NoText(found, *counts, *map(some, kinds, counts))
