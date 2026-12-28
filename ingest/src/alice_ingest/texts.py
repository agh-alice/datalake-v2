"""`trace_text`: the text of each job's trace, without the lines kept elsewhere. `landing` keeps it packed
(zlib, with a dictionary of words that texts share); the lake has `job_id` and `text`, plain, and nothing of
the packing.

A row comes with its `trace` row and is replaced as a whole, so what to read is found as for `trace_usage`:
by the transaction that wrote it (pipeline.py, `_Pass`). A row that does not unpack to a text with its MD5 is
not loaded: it is printed, retention holds its job back and the check shows it as missing. The night goes on.

The load is a step of its own in the nightly (`run-texts`, pipeline.py).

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

from alice_ingest import pipeline
from alice_ingest.descriptions import NEWEST_IDS, RED_AT_LEAST, RED_SHARE
from alice_ingest.views import CATALOG, SOURCE_SCHEMA, TrinoQueryError, _is_missing_table

# The fetcher shortens a longer text in its middle: what unpacks to more is not a row of its own.
LIMIT = 1024 * 1024
# What a slice holds at the most, unpacked. 50,000 texts of the mean 6,949 bytes are 350 MB (549 real ones,
# 2026-12-27), 50,000 of the limit would be 50 GB.
SLICE_BYTES = 500_000_000
SHOWN = 20  # of the rows that are not loaded, so many job_ids are printed

# What the fetcher writes, with the kind behind it, instead of a text in which its search still finds
# something after the mask.
WITHHELD = "text withheld: "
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


def _read(url: str, wanted: str):
    """The packed rows of one slice, in the order of job_id, as one Arrow table."""
    import connectorx

    query = f"SELECT job_id, dictionary, packed, md5 FROM {pipeline.TEXT_TABLE} WHERE {wanted} ORDER BY job_id"
    return connectorx.read_sql(url, query, return_type="arrow", protocol="binary")


def _plain_rows(batch, words: Mapping[int, bytes], through):
    """The rows of a slice as the lake has them. Ends the slice early when it holds SLICE_BYTES."""
    import pyarrow as pa

    job_ids, found, refused, held, last = [], [], [], 0, None
    columns = [batch.column(name).to_pylist() for name in ("job_id", "dictionary", "packed", "md5")]
    for job_id, dictionary, packed, md5 in zip(*columns):
        if held >= SLICE_BYTES:
            through.cut_short(last)
            break
        last = job_id
        try:
            text, size = unpacked(packed, words.get(dictionary), md5)
        except ValueError as exc:
            refused.append((job_id, str(exc)))
            continue
        job_ids.append(job_id)
        found.append(text)
        held += size
    if refused:
        shown = "; ".join(f"{job_id} {why}" for job_id, why in refused[:SHOWN])
        print(f"TEXT table={pipeline.TEXT_TABLE} not_loaded={len(refused)}: {shown}")
    # 64-bit offsets: with 32 bits, 2 GiB of text is the most that one column can hold.
    return pa.table({"job_id": pa.array(job_ids, pa.int64()), "text": pa.array(found, pa.large_string())})


def build_source(pg_url: str, env: Mapping[str, str], through):
    """A resource of its own and not dlt's `sql_database`, which would take the packed columns into the lake's
    schema."""

    @dlt.resource(name=pipeline.TEXT_TABLE)
    def trace_text():
        url = pipeline._with_work_mem(pg_url)
        engine = sa.create_engine(sa.make_url(url).set(drivername="postgresql+psycopg2"))  # as dlt's own
        try:
            with engine.connect() as conn:
                wanted = through.begin(pipeline.TEXT_TABLE, conn, dlt.current.resource_state(), env)
                batch = _read(url, wanted)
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
        columns={"job_id": {"data_type": "bigint", "nullable": False}, "text": {"data_type": "text", "nullable": True}},
    )
    return resource


# --------------------------------------------------------------------------
# The check (`check-freshness`): how many of the newest texts were withheld. Many would be a mask that
# no longer works, or traces of a new shape; the rows are there, so no comparison would tell.
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Withheld:
    texts: int
    withheld: int
    ids: tuple[int, ...] = ()

    def summary(self) -> str:
        """One line."""
        line = f"TEXTS newest_ids={NEWEST_IDS} texts={self.texts} withheld={self.withheld}"
        return line + (" withheld_job_ids=" + ",".join(map(str, self.ids)) if self.ids else "")

    @property
    def faults(self) -> list[str]:
        """What makes the night red: as for the descriptions (descriptions.py)."""
        if self.withheld <= max(RED_AT_LEAST, RED_SHARE * self.texts):
            return []
        return [f"{self.withheld} of the {self.texts} newest texts were withheld by the fetcher"]


def ask(client) -> Withheld:
    try:
        ((newest,),) = client.run(NEWEST_ID)
    except TrinoQueryError as exc:
        if not _is_missing_table(exc):  # none yet: before the first dictionary
            raise
        return Withheld(0, 0)
    if newest is None:
        return Withheld(0, 0)
    among = f"job_id > {newest - NEWEST_IDS} AND job_id <= {newest}"
    withheld = f"starts_with(text, '{WITHHELD}')"
    ((found, count),) = client.run(f"SELECT count(*), count_if({withheld}) FROM {TABLE} WHERE {among}")
    ids = ()
    if count:
        rows = client.run(f"SELECT job_id FROM {TABLE} WHERE {among} AND {withheld} ORDER BY job_id DESC LIMIT 5")
        ids = tuple(row[0] for row in rows)
    return Withheld(found, count, ids)
