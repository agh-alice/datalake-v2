"""`trace_text`: the text of each job's trace, without the lines kept elsewhere. `landing` has it packed
(zlib with a dictionary of words that texts share, and the MD5 of the plain text), the lake has it plain.
A row comes with every row of `trace`, is replaced as a whole, and `landing` can be without the table."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import logging
import os
import zlib
from datetime import timedelta
from pathlib import Path

import pytest
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.table import FileScanTask
from pyiceberg.types import StringType
from test_completeness import Trino, check, job, old_job
from test_ingest import NOW, add_job, clock, nightly  # noqa: F401  (clock: autouse)
from test_retention import CUTOFFS, FakeLake
from test_trace_usage import add_usage, usage_table  # noqa: F401  (usage_table: a fixture)

from alice_ingest import lake as lake_tables
from alice_ingest import pipeline, retention, texts
from alice_ingest.views import TrinoQueryError

# As the collector makes them (cern-jobs-collector, job-tables.sql), but for the default of made_at.
DDL = """CREATE TABLE trace_text_dictionary (
  dictionary integer PRIMARY KEY, words bytea NOT NULL, made_at timestamptz NOT NULL DEFAULT now(), packed_mean real
);
CREATE TABLE trace_text (
  job_id bigint PRIMARY KEY, dictionary integer NOT NULL REFERENCES trace_text_dictionary,
  packed bytea NOT NULL, md5 text NOT NULL
)"""
WORDS = b"Job started on the worker node. Executing the payload. Job finished, saving the output. " * 3
OTHER_WORDS = b"Another generation of the dictionary, with other words that traces share nowadays. " * 3
# What a trace can hold. In bytea and in the lake also a NUL can be.
ODD = {
    "nothing left": "",
    "every control character, NUL too": "".join(map(chr, range(32))),
    "a terminal's escapes": "\x1b[31mred\x1b[0m \x1b]0;title\x07",
    "carriage returns": "a\rb\r\nc\n\n",
    "a replacement character, and four bytes": "bad \ufffd byte, \U0001f600 \U00010348",
    "as long as it may be": "x" * texts.LIMIT,
    "the word NULL": "NULL",
}
OLD = NOW - timedelta(days=20)  # past retention
# Made-up texts as the fetcher packs them, with its Java: the file is cern-jobs-collector's tests/trace_text_pairs.json,
# which its tests read too.
PAIRS = json.loads((Path(__file__).parent / "fixtures" / "trace_text_pairs.json").read_text())


def packed(plain: bytes, words: bytes = WORDS) -> bytes:
    packer = zlib.compressobj(zdict=words)
    return packer.compress(plain) + packer.flush()


@pytest.fixture
def text_table(landing):
    landing.execute(DDL)
    words = "INSERT INTO trace_text_dictionary (dictionary, words) VALUES (1, %s), (2, %s)"
    landing.execute(words, (WORDS, OTHER_WORDS))


def add_row(landing, job_id, packed_, md5, dictionary=1):
    landing.execute("INSERT INTO trace_text VALUES (%s, %s, %s, %s)", (job_id, dictionary, packed_, md5))


def add_text(landing, job_id, text="Job started on the worker node.\nJob finished.", dictionary=1):
    plain = text.encode()
    words = {1: WORDS, 2: OTHER_WORDS}[dictionary]
    add_row(landing, job_id, packed(plain, words), hashlib.md5(plain).hexdigest(), dictionary)


def rewrite_text(landing, job_id, text):
    landing.execute("DELETE FROM trace_text WHERE job_id = %s", (job_id,))
    add_text(landing, job_id, text)


def in_lake(lake) -> dict[int, str]:
    rows = lake.rows("trace_text")
    assert len({row["job_id"] for row in rows}) == len(rows), "a job twice"
    return {row["job_id"]: row["text"] for row in rows}


def texts_step(landing, lake, **env):
    """The texts have a step of their own, and a pod of their own."""
    lake.fresh_pod()
    assert pipeline.run_texts({**landing.env, **env}) == 0


def night(landing, lake, **env):
    nightly(landing, lake, **env)
    texts_step(landing, lake, **env)


def old_jobs(landing, *job_ids):
    for job_id in job_ids:
        add_job(landing, job_id, last_update=OLD)
        landing.execute("UPDATE trace SET laststatuschangetimestamp = NULL WHERE job_id = %s", (job_id,))


def left(landing, table="trace_text"):
    return [r[0] for r in landing.rows(f"SELECT job_id FROM {table} ORDER BY job_id")]


class TestAStepOfItsOwn:
    """It is the largest table, and anybody on the Grid writes into it: a load that dies of it holds up nothing."""

    def test_the_nightly_does_not_load_the_texts(self, text_table, landing, lake, capsys):
        add_job(landing, 1)
        add_text(landing, 1)
        nightly(landing, lake)
        assert lake.rows("trace_text") == [] and "trace_text" not in capsys.readouterr().out
        texts_step(landing, lake)
        assert set(in_lake(lake)) == {1}

    def test_the_two_loads_keep_their_positions_apart(self, text_table, landing, lake, monkeypatch):
        """Two pipelines of dlt's into one dataset, each in a new pod every night."""
        monkeypatch.setattr(pipeline, "XID_SAFETY_MARGIN", 0)
        for job_id in (1, 2):
            add_job(landing, job_id)
            add_text(landing, job_id)
            night(landing, lake)

        def commits(table):
            return len(lake.catalog().load_table(f"alice.{table}").metadata.snapshots)

        before = commits("job_info"), commits("trace_text")
        read, batches = texts._read, []
        monkeypatch.setattr(texts, "_read", lambda *asked: batches.append(read(*asked)) or batches[-1])
        night(landing, lake)
        assert sum(batch.num_rows for batch in batches) == 0
        assert (commits("job_info"), commits("trace_text")) == before
        assert set(in_lake(lake)) == {1, 2}

    def test_it_keeps_no_loaded_file_and_still_sees_what_was_loaded(self, text_table, landing, lake, monkeypatch):
        """dlt keeps every slice's files until the run ends, of 10 GB of texts 1.1 GB, and the step's disk is 5."""
        seen, check_ours = [], pipeline._check_the_merge_was_ours

        def checked(info):
            seen.extend(job.job_file_info.table_name for p in info.load_packages for job in p.jobs["completed_jobs"])
            check_ours(info)

        monkeypatch.setattr(pipeline, "_check_the_merge_was_ours", checked)
        add_job(landing, 1)
        add_text(landing, 1)
        nightly(landing, lake)
        seen.clear()
        texts_step(landing, lake)
        assert "trace_text" in seen  # or the check that the merge was ours would pass on nothing
        assert not list(Path(os.environ["DLT_DATA_DIR"]).rglob("*.parquet"))

    def test_it_has_a_lock_of_its_own(self, text_table, landing, lake):
        add_job(landing, 1)
        add_text(landing, 1)
        with pipeline.exclusive_run(landing.env["PG_URL"]):  # a nightly or retention
            texts_step(landing, lake)
        with pipeline.exclusive_run(landing.env["PG_URL"], pipeline.TEXTS_LOCK_KEY):
            with pytest.raises(SystemExit, match="another load of the texts"):
                texts_step(landing, lake)


class TestBothTablesEmpty:
    """The collector makes both before the first row, and no dictionary is there until one is made by hand."""

    def test_a_night_is_green_everywhere(self, landing, lake, monkeypatch, capsys):
        landing.execute(DDL)
        trino = Trino(landing, lake)
        old_job(landing, 1)
        job(landing, 2)
        for _ in range(2):
            night(landing, lake)
        assert retention.run(landing.env) == 0
        assert check(trino, monkeypatch) == 0
        out = capsys.readouterr().out
        assert "RETENTION table=trace_text kept=0 deleted=0 unverified=0\n" in out
        assert "COMPLETENESS table=trace_text rows=0 rows_missing=0\n" in out
        assert "TEXTS newest_ids=2000000 texts=0 withheld=0 not_made=0\n" in out
        # apply-views: either no table yet, which it takes for an optional one, or the view's columns.
        catalog = lake.catalog()
        if catalog.table_exists("alice.trace_text"):
            names = [f.name for f in catalog.load_table("alice.trace_text").schema().fields]
            assert names == ["job_id", "text", "_dlt_load_id"]


class TestLoad:
    def test_the_text_reaches_the_lake_plain_and_a_replaced_row_is_replaced(self, text_table, landing, lake):
        for job_id in (1, 2, 3):
            add_job(landing, job_id)
            add_text(landing, job_id, f"the trace of job {job_id}", dictionary=1 + job_id % 2)
        night(landing, lake)
        assert in_lake(lake) == {job_id: f"the trace of job {job_id}" for job_id in (1, 2, 3)}
        rewrite_text(landing, 1, "its second run")
        night(landing, lake)
        assert in_lake(lake)[1] == "its second run" and len(in_lake(lake)) == 3

    def test_odd_texts_reach_the_lake_as_they_are(self, text_table, landing, lake):
        for job_id, text in enumerate(ODD.values(), start=1):
            add_job(landing, job_id)
            add_text(landing, job_id, text)
        night(landing, lake)
        assert in_lake(lake) == dict(enumerate(ODD.values(), start=1))

    def test_the_table_in_the_lake_has_nothing_of_the_packing(self, text_table, landing, lake):
        add_job(landing, 1)
        add_text(landing, 1)
        night(landing, lake)
        table = lake.catalog().load_table("alice.trace_text")
        assert {field.name: str(field.field_type) for field in table.schema().fields} == {
            "job_id": "long",
            "text": "string",
            "_dlt_load_id": "string",
        }
        assert [field.name for field in table.schema().fields if field.required] == ["job_id"]
        assert [str(part.transform) for part in table.spec().fields] == ["truncate[200000]"]

    def test_a_row_that_cannot_be_unpacked_is_left_and_the_others_are_loaded(self, text_table, landing, lake, capsys):
        good = b"a good trace"
        md5 = hashlib.md5(good).hexdigest()
        too_long = b"x" * (texts.LIMIT + 1)
        broken = {
            2: (packed(good)[:-6], md5, "ends early"),
            3: (b"not packed at all", md5, "does not unpack"),
            4: (packed(good), "0" * 32, "another MD5"),
            5: (packed(too_long), hashlib.md5(too_long).hexdigest(), "unpacks to more than"),
            6: (packed(b"\xff\xfe"), hashlib.md5(b"\xff\xfe").hexdigest(), "not UTF-8"),
            7: (packed(good, OTHER_WORDS), md5, "does not unpack"),  # packed with other words than it says
        }
        for job_id in range(1, 9):
            add_job(landing, job_id)
        for job_id, (bytes_, sum_, _why) in broken.items():
            add_row(landing, job_id, bytes_, sum_)
        add_text(landing, 1)
        add_text(landing, 8)
        night(landing, lake)  # succeeds
        assert set(in_lake(lake)) == {1, 8}
        out = capsys.readouterr().out
        assert "TEXT table=trace_text not_loaded=6: " in out
        for job_id, (_bytes, _sum, why) in broken.items():
            assert f"{job_id} {why}" in out

    def test_without_the_table_in_landing_the_rest_is_loaded(self, landing, lake, capsys):
        add_job(landing, 1)
        night(landing, lake)
        assert capsys.readouterr().out.count("trace_text: landing has no such table (yet)") == 1

        landing.execute(DDL)  # the collector is deployed, and writes
        landing.execute("INSERT INTO trace_text_dictionary (dictionary, words) VALUES (1, %s)", (WORDS,))
        add_text(landing, 1)
        night(landing, lake)
        assert set(in_lake(lake)) == {1}
        assert "trace_text: landing has no such table" not in capsys.readouterr().out

    def test_an_empty_table(self, text_table, landing, lake):
        add_job(landing, 1)
        night(landing, lake)
        assert lake.rows("trace_text") == []
        add_text(landing, 1)
        night(landing, lake)
        assert set(in_lake(lake)) == {1}


def of_pair(case) -> str:
    return case["text"] if "text" in case else case["unit"] * case["times"] + case["end"]


def test_the_texts_go_into_arrow_a_part_at_a_time(monkeypatch):
    """A Python string of one emoji and ASCII takes four bytes a character: not all 500 MB of a slice so."""
    import pyarrow as pa

    monkeypatch.setattr(texts, "BYTES_AS_STRINGS", 25)
    plain = [f"trace of job {job_id}".encode() for job_id in range(10)]  # 14 bytes each
    batch = pa.table({
        "job_id": pa.array(range(10), pa.int64()),
        "dictionary": pa.array([1] * 10),
        "packed": pa.array([packed(text) for text in plain], pa.binary()),
        "md5": pa.array([hashlib.md5(text).hexdigest() for text in plain]),
    })
    found = texts._plain_rows(batch, {1: WORDS}, pipeline._Pass())
    assert [len(chunk) for chunk in found["text"].chunks] == [2] * 5
    assert found["text"].to_pylist() == [text.decode() for text in plain]
    assert found["job_id"].to_pylist() == list(range(10))


def test_a_round_in_which_nothing_unpacks_is_followed_by_all_that_is_planned():
    """A few rows at a time, as long texts had told it, a stretch of broken ones would take for ever."""
    import pyarrow as pa

    through = pipeline._Pass()
    through.most = 3
    batch = pa.table({"job_id": [1], "dictionary": [1], "packed": pa.array([b"broken"], pa.binary()), "md5": ["0" * 32]})
    texts._plain_rows(batch, {1: WORDS}, through)
    assert through.most is None


def test_no_transaction_stays_open_while_a_slice_is_read(text_table, landing, lake, monkeypatch):
    """It would hold back PostgreSQL's cleaning for as long, and a server that is gone would be waited for."""
    add_job(landing, 1)
    add_text(landing, 1)
    read, states = texts._read, []

    def watched(url, wanted, most):
        states.extend(landing.rows(
            "SELECT state FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
        ))
        assert "connect_timeout=10" in url and "keepalives_idle=30" in url
        return read(url, wanted, most)

    monkeypatch.setattr(texts, "_read", watched)
    night(landing, lake)
    assert states and ("idle in transaction",) not in states
    assert set(in_lake(lake)) == {1}


class TestWhatTheFetcherPacks:
    @pytest.mark.parametrize("case", PAIRS["cases"], ids=lambda case: case["name"])
    def test_is_unpacked(self, case):
        words = base64.b64decode(PAIRS["words"])
        found = texts.unpacked(base64.b64decode(case["packed"]), words, case["md5"])
        assert found == (of_pair(case), case["bytes"])

    def test_reaches_the_lake_and_leaves_landing(self, text_table, landing, lake):
        landing.execute(
            "INSERT INTO trace_text_dictionary (dictionary, words) VALUES (7, %s)", (base64.b64decode(PAIRS["words"]),)
        )
        cases = dict(enumerate(PAIRS["cases"], start=1))
        old_jobs(landing, *cases)
        for job_id, case in cases.items():
            add_row(landing, job_id, base64.b64decode(case["packed"]), case["md5"], dictionary=7)
        night(landing, lake)
        assert in_lake(lake) == {job_id: of_pair(case) for job_id, case in cases.items()}
        assert retention.run(landing.env) == 0
        assert left(landing) == left(landing, "job_info") == []


class TestSlicesBoundedByBytes:
    """Anybody on the Grid writes into these texts, and a slice is held in memory."""

    @pytest.fixture
    def jobs(self, text_table, landing):
        for job_id in range(1, 11):
            add_job(landing, job_id)
            add_text(landing, job_id, f"{job_id} " + "a" * 1000)  # packs to very little

    def commits(self, lake) -> int:
        return len(lake.catalog().load_table("alice.trace_text").metadata.snapshots)

    @pytest.mark.parametrize("rows", [50_000, 4], ids=["the one slice without a bound", "bounded slices too"])
    def test_by_what_they_unpack_to(self, jobs, landing, lake, monkeypatch, rows):
        monkeypatch.setattr(texts, "SLICE_BYTES", 2500)  # three rows
        monkeypatch.setitem(pipeline.SLICE_ROWS, "trace_text", rows)
        night(landing, lake)
        assert set(in_lake(lake)) == set(range(1, 11))
        assert self.commits(lake) >= 4
        add_job(landing, 11)
        add_text(landing, 11)
        night(landing, lake)
        assert set(in_lake(lake)) == set(range(1, 12))

    def test_after_a_slice_that_ended_early_only_what_fills_one_is_read(self, jobs, landing, lake, monkeypatch):
        """Else a flood of texts that pack to little is read from `landing` again for every slice of them."""
        monkeypatch.setattr(texts, "SLICE_BYTES", 2500)  # three rows of these
        read, rows = texts._read, []
        monkeypatch.setattr(texts, "_read", lambda *args: rows.append(read(*args)) or rows[-1])
        nightly(landing, lake)
        texts_step(landing, lake)
        assert set(in_lake(lake)) == set(range(1, 11))
        assert [batch.num_rows for batch in rows] == [10, 3, 3, 1]

    def test_by_what_is_read_from_landing(self, jobs, landing, lake, monkeypatch):
        (size,) = landing.rows("SELECT max(octet_length(packed)) FROM trace_text")[0]
        monkeypatch.setitem(pipeline.PACKED_SLICE_BYTES, "trace_text", 3 * size)
        read, asked = texts._read, []
        monkeypatch.setattr(texts, "_read", lambda *args: asked.append(read(*args)) or asked[-1])
        night(landing, lake)
        assert set(in_lake(lake)) == set(range(1, 11))
        assert len(asked) >= 3 and max(batch.num_rows for batch in asked) <= 4

    def test_a_run_that_dies_after_a_slice_that_ended_early_goes_on_behind_it(
        self, jobs, landing, lake, monkeypatch
    ):
        monkeypatch.setattr(texts, "SLICE_BYTES", 2500)
        replace, calls = lake_tables.replace_rows, []

        def dies_at_the_second(table, data):
            if table.name()[-1] == "trace_text":
                calls.append(data.num_rows)
                if len(calls) >= 2:  # from the second slice on, and however often dlt tries
                    raise OSError("the pod is gone")
            return replace(table, data)

        monkeypatch.setattr(lake_tables, "replace_rows", dies_at_the_second)
        with pytest.raises(Exception, match="the pod is gone"):
            night(landing, lake)
        monkeypatch.setattr(lake_tables, "replace_rows", replace)
        night(landing, lake)
        assert set(in_lake(lake)) == set(range(1, 11))


def test_the_text_keeps_64_bit_offsets_where_the_lakes_files_are_rewritten():
    """One batch of long texts can hold more than 2 GiB, which 32 bits do not count, and narrowing it fails."""
    import pyarrow as pa

    rows = pa.table({"job_id": pa.array([1]), "text": pa.array(["a"], pa.string()),
                     "other": pa.array(["b"], pa.large_string())})
    kept = lake_tables._plain(rows).schema
    assert kept.field("text").type == pa.large_string() and kept.field("other").type == pa.string()


class TestOnlyWhatWasWrittenIsReadAgain:
    """A night that read all of `landing` again would end with the same lake, and nothing else would tell."""

    @pytest.mark.parametrize("slice_bytes", [500_000_000, 100], ids=["one slice", "slices that ended early"])
    def test_a_night_reads_what_was_written_since_the_last(self, text_table, landing, lake, monkeypatch, slice_bytes):
        monkeypatch.setattr(pipeline, "XID_SAFETY_MARGIN", 0)
        monkeypatch.setattr(texts, "SLICE_BYTES", slice_bytes)
        for job_id in (1, 2, 3, 4, 5):
            add_job(landing, job_id)  # quiet for an hour: not overdue, so not read again for that
            add_text(landing, job_id)
        night(landing, lake)
        read, batches = texts._read, []
        monkeypatch.setattr(texts, "_read", lambda *asked: batches.append(read(*asked)) or batches[-1])

        def rows_read() -> int:
            batches.clear()
            night(landing, lake)  # in a new pod: the position comes back from the lake or not at all
            return sum(batch.num_rows for batch in batches)

        assert rows_read() == 0
        rewrite_text(landing, 3, "written again")
        assert rows_read() == 1
        assert in_lake(lake)[3] == "written again"
        assert rows_read() == 0


class TestRetention:
    def test_a_job_goes_with_its_text(self, text_table, landing, lake, capsys):
        old_jobs(landing, 1, 2, 3)
        add_text(landing, 1)
        add_text(landing, 2, "")
        night(landing, lake)  # job 3 has no row, which is fine
        assert retention.run(landing.env) == 0
        assert left(landing) == left(landing, "job_info") == []
        assert "RETENTION table=trace_text kept=0 deleted=2 unverified=0\n" in capsys.readouterr().out

    def test_odd_texts_are_equal_to_themselves(self, text_table, landing, lake):
        old_jobs(landing, *range(1, len(ODD) + 1))
        for job_id, text in enumerate(ODD.values(), start=1):
            add_text(landing, job_id, text)
        night(landing, lake)
        assert retention.run(landing.env) == 0
        assert left(landing) == left(landing, "job_info") == []

    def test_a_text_that_the_lake_does_not_hold_keeps_the_job(self, text_table, landing, lake, caplog):
        old_jobs(landing, 1, 2, 3)
        add_text(landing, 1, "a secret of the trace")
        add_text(landing, 2)
        add_row(landing, 3, b"broken", "0" * 32)  # never loaded
        night(landing, lake)
        rewrite_text(landing, 1, "written again")  # no nightly since
        with caplog.at_level(logging.WARNING):
            assert retention.run(landing.env) == 0
        assert left(landing) == left(landing, "job_info") == left(landing, "trace") == [1, 3]
        assert "1 differs in text" in caplog.text and "3 not in the lake" in caplog.text
        assert "secret" not in caplog.text  # what differs is named, never what is in it

    def test_without_the_table_in_landing_it_does_as_before(self, landing, lake, capsys):
        old_jobs(landing, 1)
        night(landing, lake)
        capsys.readouterr()
        assert retention.run(landing.env) == 0
        assert landing.rows("SELECT job_id FROM job_info") == []
        out = capsys.readouterr().out
        assert out.count("trace_text: landing has no such table (yet)") == 1
        assert "table=trace_text" not in out

    def test_with_both_tables_each_row_left_alone_is_deleted(self, text_table, usage_table, landing, lake):
        """Its job and trace were deleted without it: by a retention that did not know the table, or by hand."""
        old_jobs(landing, 1, 2)
        add_text(landing, 1)
        add_usage(landing, 2)
        night(landing, lake)
        landing.execute("DELETE FROM job_info; DELETE FROM trace; DELETE FROM mon_jdls")
        add_job(landing, 3)  # a young job with a higher job_id
        assert retention.run(landing.env) == 0
        assert left(landing) == left(landing, "trace_usage") == []
        assert len(landing.rows("SELECT dictionary FROM trace_text_dictionary")) == 2

    @pytest.mark.parametrize("meanwhile", ["its row is written again", "a row appears"])
    def test_written_between_comparison_and_delete(self, text_table, landing, meanwhile):
        old_jobs(landing, 1, 2)
        add_text(landing, 2)
        if meanwhile != "a row appears":
            add_text(landing, 1)

        def write():
            if meanwhile == "a row appears":
                add_text(landing, 1)
            else:
                rewrite_text(landing, 1, "its second run")

        lake = FakeLake.copy_of(landing, write)
        rows = landing.rows("SELECT job_id FROM trace_text")
        lake.tables["trace_text"] = {
            job_id: [{"job_id": job_id, "md5": hashlib.md5(b"Job started on the worker node.\nJob finished.").hexdigest()}]
            for job_id, in rows
        }
        with contextlib.closing(landing.connect()) as conn:
            conn.autocommit = False
            results = retention.run_retention_pass(conn, lake, CUTOFFS)
        assert left(landing) == left(landing, "job_info") == [1]
        assert results["trace_text"].unverified == 0


class TestCheckFreshness:
    """`check-freshness` asks for trace_text as it does for trace_usage."""

    @pytest.fixture
    def trino(self, landing, lake):
        return Trino(landing, lake)

    def test_what_is_there_is_counted(self, text_table, landing, lake, trino, monkeypatch, capsys):
        old_job(landing, 1)
        add_text(landing, 1, "")
        job(landing, 2)  # quiet for less than a day: not asked about
        add_text(landing, 2)
        night(landing, lake)
        assert check(trino, monkeypatch) == 0
        assert "COMPLETENESS table=trace_text rows=1 rows_missing=0\n" in capsys.readouterr().out

    def test_a_row_that_could_not_be_loaded_shows_as_missing(
        self, text_table, landing, lake, trino, monkeypatch, capsys
    ):
        for job_id in (1, 2):
            old_job(landing, job_id)
        job(landing, 3)
        add_text(landing, 1)
        add_row(landing, 2, b"broken", "0" * 32)
        night(landing, lake)
        assert check(trino, monkeypatch) == 1
        out = capsys.readouterr().out
        assert "COMPLETENESS table=trace_text rows=2 rows_missing=1 first_missing=2\n" in out
        assert out.count("the lake does not have what landing has") == 1

    def test_a_fault_on_one_further_table_does_not_hide_the_other(
        self, text_table, usage_table, landing, lake, trino, monkeypatch, capsys
    ):
        old_job(landing, 1)
        add_text(landing, 1)
        add_usage(landing, 1)
        job(landing, 2)
        night(landing, lake)
        answers = trino.run

        def fails_on_usage(sql, **told):
            if "LEFT JOIN" in sql and "trace_usage" in sql:
                raise TrinoQueryError("GENERIC_INTERNAL_ERROR: no")
            return answers(sql)

        trino.run = fails_on_usage
        assert check(trino, monkeypatch) != 0
        out = capsys.readouterr().out
        assert "CHECK NOT MADE, completeness: trace_usage: " in out
        assert "COMPLETENESS table=trace_text rows=1 rows_missing=0\n" in out

    def test_without_the_table_it_says_so_and_nothing_is_wrong(self, landing, lake, trino, monkeypatch, capsys):
        old_job(landing, 1)
        job(landing, 2)
        night(landing, lake)
        capsys.readouterr()
        assert check(trino, monkeypatch) == 0
        assert "FRESHNESS trace_text: landing has no such table (yet)" in capsys.readouterr().out


class TestWithheld:
    """The fetcher writes "text withheld: <kind>" instead of a text in which its search still finds something
    after the mask. Many of those would be a mask that no longer works, or traces of a new shape."""

    @pytest.fixture
    def trino(self, landing, lake):
        return Trino(landing, lake)

    def test_the_check_counts_them_among_the_newest_ids(self, text_table, landing, lake, trino, monkeypatch, capsys):
        said = {
            1: "text withheld: a token",  # older than the newest ids
            3_000_001: "text withheld: a token",
            3_000_002: "the trace says: text withheld: no",
            3_000_003: "a trace",
        }
        for job_id, text in said.items():
            old_job(landing, job_id)
            add_text(landing, job_id, text)
        job(landing, 3_000_004)  # something young, or the night is red for that
        night(landing, lake)
        assert check(trino, monkeypatch) == 0
        line = "TEXTS newest_ids=2000000 texts=3 withheld=1 not_made=0 withheld_job_ids=3000001\n"
        assert line in capsys.readouterr().out

    @pytest.mark.parametrize(
        "instead, counted, said",
        [
            ("text withheld: a password", "withheld=11 not_made=0 withheld_job_ids", "were withheld by"),
            ("text not kept: could not be made", "withheld=0 not_made=11 not_made_job_ids", "could not be made by"),
        ],
        ids=["withheld", "not made"],
    )
    def test_the_night_is_red_when_they_are_more_than_a_few(
        self, text_table, landing, lake, trino, monkeypatch, capsys, instead, counted, said
    ):
        for job_id in range(1, 13):
            old_job(landing, job_id)
            add_text(landing, job_id, instead if job_id > 1 else "a trace")
        job(landing, 13)
        night(landing, lake)
        assert check(trino, monkeypatch) == 1
        out = capsys.readouterr().out
        assert f"TEXTS newest_ids=2000000 texts=12 {counted}=12,11,10,9,8\n" in out
        fault = f"11 of the 12 newest texts {said} the fetcher (docs/runbooks/ingestion-pipeline.md, 5d)"
        assert f"FRESHNESS CHECK FAILED: {fault}\n" in out

    @pytest.mark.parametrize("found, count, red", [(12, 10, False), (12, 11, True), (2000, 20, False), (2000, 21, True)])
    def test_red_above_one_in_a_hundred_and_above_ten(self, found, count, red):
        assert bool(texts.NoText(found, withheld=count).faults) is red
        assert bool(texts.NoText(found, not_made=count).faults) is red

    def test_each_kind_counts_by_itself(self):
        assert texts.NoText(100, withheld=10, not_made=10).faults == []
        assert len(texts.NoText(100, withheld=11, not_made=11).faults) == 2


class TestTextsThatHoldEverythingBack:
    """When the texts' load fails night after night, no old job can leave `landing`, and its disk fills."""

    def test_deleting_the_one_bad_row_lets_its_job_go(self, text_table, landing, lake, monkeypatch):
        trino = Trino(landing, lake)
        job(landing, 1, last_update=OLD)  # past retention, unlike `old_job`, which is only quiet
        job(landing, 2, last_update=OLD)
        job(landing, 3)
        add_text(landing, 1)
        add_row(landing, 2, b"broken", "0" * 32)
        night(landing, lake)
        assert check(trino, monkeypatch) == 1
        landing.execute("DELETE FROM trace_text WHERE job_id = 2")  # the runbook's way out for one row
        assert check(trino, monkeypatch) == 0
        assert retention.run(landing.env) == 0
        assert left(landing, "job_info") == [3]

    def test_truncate_lets_the_jobs_go(self, text_table, landing, lake, monkeypatch, capsys):
        monkeypatch.setattr(retention, "HELD_BACK_ALLOWED", 2)
        old_jobs(landing, 1, 2, 3)
        for job_id in (1, 2, 3):
            add_text(landing, job_id)
        nightly(landing, lake)  # without the texts' step: it failed
        assert retention.run(landing.env) == 1
        assert left(landing, "job_info") == [1, 2, 3]

        landing.execute("TRUNCATE trace_text")  # the runbook's way out
        assert retention.run(landing.env) == 0
        assert left(landing, "job_info") == left(landing, "trace") == []

        add_job(landing, 4)
        add_text(landing, 4)
        night(landing, lake)  # the load goes on; what was truncated is lost to the lake
        assert set(in_lake(lake)) == {4}


class TestLongTextsAreReadAFewAtATime:
    """A flood of long texts must neither stop the load nor retention, which would then hold back every job."""

    @pytest.fixture
    def table(self, text_table, landing, lake):
        """One data file with ten texts, and a way to see what reads it: `read.whole` is pyiceberg's way."""
        for job_id in range(1, 11):
            add_job(landing, job_id, last_update=OLD)
            add_text(landing, job_id, f"the trace of job {job_id}")
        night(landing, lake)
        return lake.catalog().load_table("alice.trace_text")

    @pytest.fixture
    def read(self, monkeypatch):
        class Read:
            whole = 0

        def counted(table, task, columns=("*",), whole=lake_tables.read_file):
            Read.whole += table.name()[-1] == "trace_text" and columns == ("*",)
            return whole(table, task, columns)

        monkeypatch.setattr(lake_tables, "read_file", counted)
        return Read

    def one_file(self, table):
        (task,) = table.scan().plan_files()
        return task

    def rows(self, batches) -> dict[int, str]:
        return {row["job_id"]: row["text"] for batch in batches for row in batch.to_pylist()}

    def test_a_few_at_a_time(self, table, read, monkeypatch):
        monkeypatch.setattr(lake_tables, "FEW_ROWS", 3)
        batches = list(lake_tables.batches_of(table, self.one_file(table)))
        assert [batch.num_rows for batch in batches] == [3, 3, 3, 1] and read.whole == 0
        assert self.rows(batches) == {job_id: f"the trace of job {job_id}" for job_id in range(1, 11)}

    def test_a_file_from_before_a_column_was_added_is_read_as_pyiceberg_reads_it(self, table, read, landing, lake):
        with table.update_schema() as update:
            update.add_column("later", StringType())
        batches = list(lake_tables.batches_of(table, self.one_file(table)))
        assert read.whole == 1
        assert self.rows(batches)[3] == "the trace of job 3" and batches[0]["later"].null_count == batches[0].num_rows

        rewrite_text(landing, 3, "written again")  # and the load and retention go on with such a file
        night(landing, lake)
        assert in_lake(lake)[3] == "written again" and len(in_lake(lake)) == 10
        assert retention.run(landing.env) == 0 and left(landing) == []

    def test_a_file_with_deleted_rows_is_read_as_pyiceberg_reads_it(self, table, read, tmp_path):
        """A `DELETE` in Trino writes beside the file which of its rows are gone."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        task = self.one_file(table)
        gone = tmp_path / "gone.parquet"
        schema = pa.schema([
            pa.field("file_path", pa.string(), False, metadata={"PARQUET:field_id": "2147483546"}),
            pa.field("pos", pa.int64(), False, metadata={"PARQUET:field_id": "2147483545"}),
        ])
        pq.write_table(pa.table([[task.file.file_path] * 2, [0, 4]], schema=schema), gone)
        delete = DataFile.from_args(
            content=DataFileContent.POSITION_DELETES, file_path=str(gone), file_format=FileFormat.PARQUET,
            record_count=2, file_size_in_bytes=gone.stat().st_size,
        )
        batches = list(lake_tables.batches_of(table, FileScanTask(task.file, delete_files={delete})))
        assert read.whole == 1
        assert sorted(self.rows(batches)) == [2, 3, 4, 6, 7, 8, 9, 10]

    @pytest.mark.parametrize("step", ["the load", "retention"])
    def test_a_file_that_gives_fewer_rows_than_it_has_changes_nothing(self, table, landing, lake, monkeypatch, step):
        import pyarrow.parquet as pq

        whole = pq.ParquetFile.iter_batches

        def all_but_the_last(file, *args, **kwargs):
            yield from list(whole(file, *args, **kwargs))[:-1]

        monkeypatch.setattr(lake_tables, "FEW_ROWS", 3)
        rewrite_text(landing, 3, "written again")
        before = table.current_snapshot().snapshot_id
        monkeypatch.setattr(pq.ParquetFile, "iter_batches", all_but_the_last)
        if step == "the load":
            with pytest.raises(Exception, match="read 9 rows, it has 10"):
                texts_step(landing, lake)
        else:
            with pytest.raises(OSError, match="read 9 rows, it has 10"):
                retention.run(landing.env)
        assert lake.catalog().load_table("alice.trace_text").current_snapshot().snapshot_id == before
        assert left(landing) == left(landing, "job_info") == list(range(1, 11))

    def test_a_file_is_rewritten_a_part_at_a_time(self, table, landing, lake, monkeypatch):
        # Recent and not written just now, so that only the row written again is read again.
        monkeypatch.setattr(pipeline, "XID_SAFETY_MARGIN", 0)
        landing.execute("UPDATE job_info SET last_update = %s", (NOW - timedelta(hours=1),))
        monkeypatch.setattr(lake_tables, "FEW_ROWS", 2)
        monkeypatch.setattr(lake_tables, "REWRITE_BYTES", 100)  # some four rows
        rewrite_text(landing, 3, "written again")
        night(landing, lake)
        files = list(lake.catalog().load_table("alice.trace_text").scan().plan_files())
        assert len(files) > 2 and sum(task.file.record_count for task in files) == 10
        assert in_lake(lake) == {
            job_id: "written again" if job_id == 3 else f"the trace of job {job_id}" for job_id in range(1, 11)
        }

    def test_a_file_with_more_columns_than_the_table_is_read_as_pyiceberg_reads_it(self, table, monkeypatch):
        """Two columns of one field id look like the table's when only ids and names are compared."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        task = self.one_file(table)
        of = lambda number: {"PARQUET:field_id": str(number)}
        schema = pa.schema([
            pa.field("job_id", pa.int64(), False, metadata=of(1)),
            pa.field("text", pa.string(), metadata=of(2)),
            pa.field("text", pa.string(), metadata=of(2)),
        ])
        columns = [pa.array([1]), pa.array(["a"]), pa.array(["b"])]
        pq.write_table(pa.table(columns, schema=schema), task.file.file_path.removeprefix("file://"))
        taken = []
        monkeypatch.setattr(lake_tables, "read_file", lambda *a: taken.append(a) or pa.table({"job_id": [1]}))
        list(lake_tables.batches_of(table, task))
        assert len(taken) == 1

    def test_retention_takes_no_md5_that_is_not_there_for_one(self, table):
        assert retention.text_differences({"md5": None}, {"md5": None}) == ["text"]

    def test_retention_holds_nothing_but_job_id_and_md5(self, table):
        import pyarrow as pa

        rows = pa.table({"job_id": [1], "text": ["a"], "later": ["b"]})
        assert retention._md5_for_text(rows).schema.names == ["job_id", "md5"]

    def test_retention_keeps_of_a_text_only_its_md5(self, table):
        reader = lake_tables.Reader(table, range(1, 11), kept=retention._md5_for_text)
        (found,) = reader.rows([4])
        assert found.to_pylist() == [{"job_id": 4, "md5": hashlib.md5(b"the trace of job 4").hexdigest()}]
        assert [kept.schema.names for kept in reader._read.values()] == [["job_id", "md5"]]

    def test_retention_looks_for_its_jobs_once_a_file(self, table, monkeypatch):
        """Arrow hashes the ids it looks for anew at every call: batch by batch that is minutes for a file."""
        monkeypatch.setattr(lake_tables, "FEW_ROWS", 3)
        is_one_of, asked = lake_tables._is_one_of, []

        def counted(rows, job_ids):
            asked.append((rows.num_rows, len(job_ids)))
            return is_one_of(rows, job_ids)

        monkeypatch.setattr(lake_tables, "_is_one_of", counted)
        reader = lake_tables.Reader(table, range(1, 11), kept=retention._md5_for_text)
        list(reader.rows([4]))
        assert asked == [(10, 10), (10, 1)]  # the file against all of them, then the lookup

    def test_the_files_have_few_rows_to_a_page(self, table):
        assert table.properties["write.parquet.page-row-limit"] == str(lake_tables.FEW_ROWS)
