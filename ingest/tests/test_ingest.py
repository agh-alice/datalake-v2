"""The nightly against a real PostgreSQL and a real (local) Iceberg lake: which
rows it reads, what the lake then serves, and that no single row can stop it.
Weeks of mixed traffic are in test_collector_simulation.py."""

from __future__ import annotations

import logging
import math
import re
from ctypes import c_float
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import local_stack
import pytest
import requests
import sqlalchemy as sa
from dlt.sources.sql_database.helpers import engine_from_credentials
from hostile import hostile_jdls
from pyiceberg.expressions import EqualTo

from alice_ingest import lake as lake_tables
from alice_ingest import pipeline, retention
from alice_ingest.contract_columns import JOB_INFO_COLUMNS, JOB_INFO_LATER, TRACE_COLUMNS

NOW = datetime(2026, 11, 20, 2, 0)
JDL = '{\\"TTL\\": \\"%s\\"}'


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    now = lambda: NOW.replace(tzinfo=timezone.utc)  # noqa: E731
    monkeypatch.setattr(pipeline, "_now", now)
    monkeypatch.setattr(retention, "_now", now)


def add_jdl(landing, job_id, jdl, job_type="1"):
    # names its columns, as the collector does
    landing.execute(
        "INSERT INTO mon_jdls (job_id, LPMJobTypeID, full_jdl) VALUES (%s, %s, %s)", (job_id, job_type, jdl)
    )


def add_job(landing, job_id, last_update=NOW - timedelta(hours=1), status="DONE", ttl="1"):
    landing.execute(
        "INSERT INTO job_info VALUES (%s, true, true, %s, 1790000000, %s, 'CERN')", (job_id, status, last_update)
    )
    landing.execute("INSERT INTO trace (job_id, laststatuschangetimestamp) VALUES (%s, 1790000000000)", (job_id,))
    add_jdl(landing, job_id, JDL % ttl)


def nightly(landing, lake, **env):
    lake.fresh_pod()
    assert pipeline.run_nightly({**landing.env, **env}) == 0


def served(lake, table, column="job_id"):
    return {row["job_id"]: row[column] for row in lake.rows(table)}


def drop_from_lake(lake, job_id):
    for table in ("job_info", "trace", "mon_jdls_parsed"):
        lake.catalog().load_table(f"alice.{table}").delete(EqualTo("job_id", job_id))


def test_tables_and_columns_the_consumer_relies_on(landing, lake):
    """The served schema on the collector's REAL tables, types included. A
    change here is a change of the ML consumer's data contract."""
    add_job(landing, 1)
    nightly(landing, lake)

    def columns(table):
        fields = lake.catalog().load_table(f"alice.{table}").schema().fields
        return {f.name: str(f.field_type) for f in fields}

    assert columns("job_info") == {
        "_dlt_load_id": "string",
        "job_id": "long",
        "jdl_set": "boolean",
        "trace_set": "boolean",
        "status": "string",
        "job_submit_timestamp": "long",
        "last_update": "timestamp",
        "site": "string",
    }
    numbers = {"aliencpuefficiency": "decimal(38, 10)", "cputime": "decimal(38, 10)"}
    numbers |= {"requestedcpus": "int", "walltime": "int"}
    texts = dict.fromkeys(("host", "cpuefficiency", "site"), "string")
    loaded = {"_dlt_load_id": "string"}
    assert columns("trace") == {name: "long" for name in TRACE_COLUMNS.values()} | numbers | texts | loaded
    assert columns("mon_jdls_parsed") == {
        "job_id": "long",
        "lpmjobtypeid": "string",
        "full_jdl": "string",
        "full_jdl_raw": "string",
        "jdl_parse_ok": "boolean",
        "jdl__ttl": "string",
        "_dlt_load_id": "string",
        "_dlt_id": "string",
    }
    served = set(columns("job_info")) - {"_dlt_load_id"}  # dlt's, which no view of job_info or trace serves
    assert served == set(JOB_INFO_COLUMNS.values()) - set(JOB_INFO_LATER)  # not the fetcher's columns here


def test_layout_of_the_tables(landing, lake):
    """Set when dlt creates them, and nothing would say so if it did not: nights
    would only get slower and slower."""
    add_job(landing, 1)
    nightly(landing, lake)
    for name, width in {"job_info": 2_000_000, "trace": 2_000_000, "mon_jdls_parsed": 200_000}.items():
        table = lake.catalog().load_table(f"alice.{name}")
        (field,) = table.spec().fields
        assert (table.schema().find_column_name(field.source_id), str(field.transform)) == ("job_id", f"truncate[{width}]")
        assert table.properties["commit.manifest-merge.enabled"] == "true"


def test_reads_what_was_written_since_and_nothing_twice(landing, lake):
    add_job(landing, 1, status="RUNNING")
    add_job(landing, 2)
    long_ago = NOW - timedelta(days=17)  # retention refused it: 14 days + grace
    add_job(landing, 3, long_ago)
    nightly(landing, lake)
    assert served(lake, "job_info", "status") == {1: "RUNNING", 2: "DONE", 3: "DONE"}

    # A late status; a JDL and a trace for a job_id below those already read.
    landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1")
    add_jdl(landing, 0, JDL % "0")
    landing.execute("INSERT INTO trace (job_id) VALUES (0)")
    landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (0, 'CERN', %s)", (NOW,))
    # Rows taken out of the lake show which ones the next nightly reads again.
    drop_from_lake(lake, 2)
    drop_from_lake(lake, 3)
    nightly(landing, lake)

    assert served(lake, "job_info", "status") == {0: None, 1: "DONE", 3: "DONE"}  # not 2: unchanged
    assert set(served(lake, "trace")) == {0, 1, 3}
    assert served(lake, "mon_jdls_parsed", "jdl__ttl") == {0: "0", 1: "1", 3: "1"}

    # ... until someone asks for it.
    nightly(landing, lake, INGEST_REREAD_SINCE=str(NOW - timedelta(days=2)))
    assert set(served(lake, "job_info")) == set(served(lake, "trace")) == {0, 1, 2, 3}
    assert set(served(lake, "mon_jdls_parsed")) == {0, 1, 2, 3}


def test_the_last_jdl_of_a_job_is_served(landing, lake):
    add_job(landing, 1, ttl="first")
    add_jdl(landing, 1, JDL % "second")
    add_job(landing, 2, ttl="only")
    nightly(landing, lake)
    assert served(lake, "mon_jdls_parsed", "jdl__ttl") == {1: "second", 2: "only"}

    # Another copy on a later night, with a field less than the ones before.
    add_jdl(landing, 1, '{\\"Other\\": \\"third\\"}')
    nightly(landing, lake)
    assert served(lake, "mon_jdls_parsed", "jdl__ttl") == {1: None, 2: "only"}
    assert served(lake, "mon_jdls_parsed", "jdl__other") == {1: "third", 2: None}


def test_columns_the_lake_got_from_a_killed_nightly(landing, lake):
    """A nightly that dies after adding a column leaves the lake with one that
    dlt does not know, and dlt then learns the same fields in another order.
    pyiceberg insists on equal columns in equal order to update a row."""
    from pyiceberg.types import StringType

    add_job(landing, 1)
    nightly(landing, lake)
    with lake.catalog().load_table("alice.mon_jdls_parsed").update_schema() as update:
        update.add_column("jdl__x", StringType())
        update.add_column("jdl__never_seen_again", StringType())

    add_jdl(landing, 1, '{"Y": "y", "X": "x"}')
    nightly(landing, lake)

    (row,) = lake.rows("mon_jdls_parsed")
    assert (row["jdl__ttl"], row["jdl__x"], row["jdl__y"], row["jdl__never_seen_again"]) == (None, "x", "y", None)


@pytest.mark.parametrize("ids_per_file", [1_000_000, 1])
def test_a_bare_row_does_not_erase_what_was_fetched_before(landing, lake, monkeypatch, ids_per_file):
    # One each: a lookup in many files.
    monkeypatch.setattr(lake_tables, "PARTITION_WIDTH", dict.fromkeys(lake_tables.PARTITION_WIDTH, ids_per_file))
    add_job(landing, 1)
    add_job(landing, 2)
    nightly(landing, lake)

    # Retention has removed both jobs; both send an event again. For one the
    # collector gets an answer, for the other none at all.
    landing.execute("TRUNCATE job_info, trace, mon_jdls")
    landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (1, 'CERN', %s), (2, 'CERN', %s)", (NOW, NOW))
    landing.execute("UPDATE job_info SET status = 'KILLED', job_submit_timestamp = 7 WHERE job_id = 2")
    landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (3, 'CERN', %s)", (NOW,))
    nightly(landing, lake)

    rows = {row.pop("job_id"): row for row in lake.rows("job_info")}
    assert all(row.pop("_dlt_load_id") for row in rows.values())  # each written by a load
    unchanged = {"jdl_set": True, "trace_set": True, "last_update": NOW, "site": "CERN"}
    assert rows[1] == {"status": "DONE", "job_submit_timestamp": 1790000000, **unchanged}
    assert rows[2] == {"status": "DONE", "job_submit_timestamp": 7, **unchanged}


def test_no_submit_time_does_not_replace_a_good_one(landing, lake, monkeypatch):
    """The fetcher writes 0 when CERN gives no submit time (src/Rows.java in cern-jobs-collector). A job that
    comes back after retention had one in the lake: it stays, and retention takes 0 for unknown."""
    add_job(landing, 1, status="ERROR_V")
    nightly(landing, lake)
    landing.execute("DELETE FROM job_info; DELETE FROM trace; DELETE FROM mon_jdls")
    landing.execute("INSERT INTO job_info VALUES (1, false, false, 'RUNNING', 0, %s, 'CERN')", (NOW,))
    nightly(landing, lake)
    assert served(lake, "job_info", "job_submit_timestamp") == {1: 1790000000}

    later = lambda: (NOW + timedelta(days=15)).replace(tzinfo=timezone.utc)  # noqa: E731
    monkeypatch.setattr(pipeline, "_now", later)
    monkeypatch.setattr(retention, "_now", later)
    assert retention.run(landing.env) == 0
    assert landing.rows("SELECT job_id FROM job_info") == []


def test_a_done_of_the_lake_that_overrides_another_status_is_counted(landing, lake, monkeypatch, capsys):
    """The rule rests on the collector never writing a status after DONE. Kept without a word,
    a collector that does would leave the lake wrong and nobody would know."""
    kept = "STATUS: DONE of the lake kept over another status for %d job(s)"
    add_job(landing, 1)
    add_job(landing, 2, status="RUNNING")
    nightly(landing, lake)
    assert kept % 0 in capsys.readouterr().out

    landing.execute("UPDATE job_info SET status = 'ERROR_E' WHERE job_id = 1")
    landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 2")  # the ordinary way: not counted
    nightly(landing, lake)
    assert served(lake, "job_info", "status") == {1: "DONE", 2: "DONE"}
    assert kept % 1 in capsys.readouterr().out

    later = lambda: (NOW + timedelta(days=15)).replace(tzinfo=timezone.utc)  # noqa: E731
    monkeypatch.setattr(pipeline, "_now", later)
    monkeypatch.setattr(retention, "_now", later)
    assert retention.run(landing.env) == 0  # and it deletes the row, as before
    assert kept % 1 in capsys.readouterr().out


def test_a_night_in_which_dlt_merges_by_itself_fails(landing, lake, monkeypatch):
    """Ours is put in place of dlt's merge by name. Were dlt to call another function one day, the
    load would go on with dlt's own: slow with every night, and without an error."""
    from dlt.common.libs import pyiceberg as dlt_pyiceberg

    def somebody_elses(table, data, schema, load_table_name):
        pass

    somebody_elses.in_one_commit = True  # so that ours is not put in its place
    monkeypatch.setattr(dlt_pyiceberg, "merge_iceberg_table", somebody_elses)
    add_job(landing, 1)
    with pytest.raises(RuntimeError, match="without lake.replace_rows"):
        nightly(landing, lake)


def test_a_commit_that_lands_and_times_out_is_not_made_twice(landing, lake, monkeypatch):
    """What the request timeouts can bring: the catalogue commits, the answer comes too late,
    and the load is tried again."""
    from pyiceberg.catalog.sql import SqlCatalog

    commit, lost = SqlCatalog.commit_table, []

    def commit_table(self, table, requirements, updates):
        done = commit(self, table, requirements, updates)
        if any(update.action == "add-snapshot" for update in updates) and len(lost) < 3:
            lost.append(table.name())
            raise requests.exceptions.ReadTimeout("the answer came too late")
        return done

    add_job(landing, 1)
    nightly(landing, lake)
    monkeypatch.setattr(SqlCatalog, "commit_table", commit_table)
    add_job(landing, 2)
    landing.execute("UPDATE job_info SET status = 'KILLED' WHERE job_id = 1")
    nightly(landing, lake)
    assert lost
    for table in ("job_info", "trace", "mon_jdls_parsed"):
        assert sorted(row["job_id"] for row in lake.rows(table)) == [1, 2], table


def test_no_single_row_stops_the_nightly_or_gets_lost(landing, lake):
    """Values that each aborted the whole load, every night, before; and what
    retention then does with the row."""
    old = NOW - timedelta(days=15)
    jdls = {
        1: '{"A": "2026-12-01T10:00:00Z"}',  # made the column a timestamp ...
        2: '{"A": "text"}',  # ... which this one then violated
        3: '{"A": "half a pair: \\ud800"}',  # not representable in UTF-8
        4: '{"A": "x", "a": "y"}',  # two fields, one column: "x" was lost
        5: '{"A": "nul \\u0000", "": "no name", "b c": {"d": [1.5, null]}}',
        6: '{"T": true, "M": [true, 0, 1.0, null], "N": NaN, "I": [NaN, -Infinity], "Z": 1e-7}',
        7: '{"TTL": 0.12345678901234567890, "Twice": "x", "Twice": "y"}',  # more than Python keeps
    }
    numbers = {
        1: "NaN",
        2: "Infinity",
        3: "12345678901234567890",
        4: "0.12345678901234567",
        5: "-1.0",
        6: "100000000000000000.000000000001",  # 30 digits
        7: "0.000000000000000000000000000001",  # 30 decimal places
    }
    for job_id, jdl in jdls.items():
        landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (%s, 'CERN', %s)", (job_id, old))
        add_jdl(landing, job_id, jdl, job_type=None)
        landing.execute("INSERT INTO trace (job_id, cputime) VALUES (%s, %s)", (job_id, numbers[job_id]))
    nightly(landing, lake)

    rows = {row["job_id"]: row for row in lake.rows("mon_jdls_parsed")}
    assert [rows[j]["jdl__a"] for j in (1, 2, 5)] == ["2026-12-01T10:00:00Z", "text", "nul \x00"]
    assert (rows[3]["jdl_parse_ok"], rows[3]["full_jdl_raw"]) == (False, jdls[3])
    assert (rows[4]["jdl_parse_ok"], rows[4]["full_jdl_raw"]) == (True, jdls[4])
    assert served(lake, "trace", "cputime") == {
        1: None,
        2: None,
        3: None,
        4: Decimal("0.1234567890"),
        5: Decimal("-1"),
        6: Decimal("1e17"),
        7: Decimal("0"),
    }
    assert [rows[6][f"jdl__{c}"] for c in "tmniz"] == ["true", "[true,0,1.0,null]", "NaN", "[NaN,-Infinity]", "1e-07"]
    assert (rows[7]["jdl_parse_ok"], rows[7]["full_jdl_raw"]) == (True, jdls[7])

    # 2 and 3: the lake has no way to hold these numbers, so they stay. Two odd jobs are no red night.
    assert retention.run(landing.env) == 0
    for table in ("job_info", "trace", "mon_jdls"):
        assert [r[0] for r in landing.rows(f"SELECT job_id FROM {table} ORDER BY 1")] == [2, 3]


def test_freezing_rows_changes_nothing(landing, lake):
    """The nightly recognizes new rows by the transaction that wrote them
    (`xmin`), and retention deletes by it. At the collector's pace VACUUM has
    frozen nearly every row long before it is 14 days old. PostgreSQL marks a
    frozen row in its header and leaves `xmin` as it was (only versions before
    9.4 replaced it); the whole design rests on that."""

    def freeze():
        for table in ("job_info", "trace", "mon_jdls"):
            landing.execute(f"VACUUM (FREEZE) {table}")
            newest = landing.rows(f"SELECT max(xmin::text::bigint) FROM {table}")[0][0]
            horizon = landing.rows("SELECT relfrozenxid::text::bigint FROM pg_class WHERE relname = %s", (table,))
            assert horizon[0][0] > newest  # everything IS frozen, or this test proves nothing

    old = NOW - timedelta(days=15)
    add_job(landing, 2, old)
    add_job(landing, 1, old)
    freeze()
    nightly(landing, lake)

    # Written, then frozen, before the next nightly; and the newer JDL of job 1
    # sits in front of the older one, in the space of a deleted row.
    add_job(landing, 3, old, ttl="late")
    landing.execute("DELETE FROM mon_jdls WHERE job_id = 2")
    landing.execute("VACUUM (TRUNCATE false) mon_jdls")
    add_jdl(landing, 1, JDL % "newer")
    assert landing.rows("SELECT full_jdl FROM mon_jdls WHERE job_id = 1 ORDER BY ctid DESC LIMIT 1") == [(JDL % "1",)]
    freeze()
    drop_from_lake(lake, 2)
    nightly(landing, lake)

    assert served(lake, "mon_jdls_parsed", "jdl__ttl") == {1: "newer", 3: "late"}
    assert set(served(lake, "job_info")) == {1, 3}  # job 2 was not read again

    drop = retention.find_unverified

    def freeze_before_the_delete(*args):
        freeze()
        return drop(*args)

    retention.find_unverified = freeze_before_the_delete
    try:
        assert retention.run(landing.env) == 0  # job 2 is not in the lake: held back, no red night for one
    finally:
        retention.find_unverified = drop
    assert landing.rows("SELECT job_id FROM job_info UNION SELECT job_id FROM mon_jdls") == [(2,)]


def test_a_transaction_open_while_the_nightly_reads(landing, lake):
    add_job(landing, 1, status="RUNNING")
    writer = landing.connect()
    writer.autocommit = False
    writer.cursor().execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1")
    add_job(landing, 2)  # a later transaction id, committed first
    nightly(landing, lake)
    assert served(lake, "job_info", "status") == {1: "RUNNING", 2: "DONE"}

    writer.commit()
    writer.close()
    nightly(landing, lake)
    assert served(lake, "job_info", "status") == {1: "DONE", 2: "DONE"}


class TestSiteMayBeUnknown:
    """`job_info.site` was NOT NULL until the new collector made rows of jobs whose site is not
    known yet. dlt copies that into the lake's table and into a schema of its own, and refuses
    any change of it: the load has to get past both, whichever comes first."""

    @pytest.fixture
    def from_before(self, landing, lake, monkeypatch):
        """A lake that was loaded by the program of then."""
        from dlt.extract.resource import DltResource

        hints = DltResource.apply_hints
        with monkeypatch.context() as then:
            then.setattr(pipeline, "_let_site_be_unknown", lambda _: None)
            then.setattr(
                DltResource, "apply_hints", lambda self, *a, columns=None, **k: hints(self, *a, **k) if self.name == "job_info"
                else hints(self, *a, columns=columns, **k)
            )
            add_job(landing, 1)
            nightly(landing, lake)
        assert self.required(lake)

    def required(self, lake) -> bool:
        return lake.catalog().load_table("alice.job_info").schema().find_field("site").required

    def job_without_site(self, landing, job_id):
        add_job(landing, job_id)
        landing.execute("ALTER TABLE job_info ALTER COLUMN site DROP NOT NULL")
        landing.execute("UPDATE job_info SET site = NULL WHERE job_id = %s", (job_id,))

    def sites(self, lake) -> dict:
        return served(lake, "job_info", "site")

    def test_in_a_new_lake(self, landing, lake):
        add_job(landing, 1)
        nightly(landing, lake)  # landing still says NOT NULL
        assert not self.required(lake)
        self.job_without_site(landing, 2)
        nightly(landing, lake)
        assert self.sites(lake) == {1: "CERN", 2: None}

    def test_in_a_lake_from_before(self, from_before, landing, lake):
        add_job(landing, 2)
        nightly(landing, lake)  # landing still says NOT NULL
        self.job_without_site(landing, 3)
        nightly(landing, lake)
        assert self.sites(lake) == {1: "CERN", 2: "CERN", 3: None}
        landing.execute("UPDATE job_info SET site = 'FZK_HTC' WHERE job_id = 3")  # its trace has been read
        nightly(landing, lake)
        assert self.sites(lake)[3] == "FZK_HTC"

    def test_in_a_lake_from_before_when_landing_was_changed_first(self, from_before, landing, lake):
        self.job_without_site(landing, 2)
        nightly(landing, lake)
        assert self.sites(lake) == {1: "CERN", 2: None}

    def test_retention_waits_for_the_site(self, landing, lake):
        old = NOW - timedelta(days=20)
        for job_id in (1, 2):
            self.job_without_site(landing, job_id)
            landing.execute("UPDATE job_info SET last_update = %s WHERE job_id = %s", (old, job_id))
        old_ms = int(old.replace(tzinfo=timezone.utc).timestamp() * 1000)
        landing.execute("UPDATE trace SET laststatuschangetimestamp = %s", (old_ms,))
        nightly(landing, lake)
        landing.execute("UPDATE job_info SET site = 'FZK_HTC' WHERE job_id = 2")
        retention.run(landing.env)
        assert [row["job_id"] for row in landing.dicts("SELECT job_id FROM job_info")] == [2]
        nightly(landing, lake)
        retention.run(landing.env)
        assert not landing.dicts("SELECT job_id FROM job_info")


class TestSlices:
    """A nightly loads a table slice by slice, and one that is killed does not
    start again from the beginning."""

    @pytest.fixture(autouse=True)
    def two_jobs_a_slice(self, monkeypatch):
        monkeypatch.setattr(pipeline, "SLICE_ROWS", {"job_info": 2, "trace": 2, "mon_jdls": 2})
        monkeypatch.setattr(lake_tables, "PARTITION_WIDTH", dict.fromkeys(lake_tables.PARTITION_WIDTH, 4))

    @pytest.fixture
    def loads(self, monkeypatch):
        """[(lake table, its new job_ids)] for each commit."""
        done, replace = [], lake_tables.replace_rows

        def replace_rows(table, data):
            replace(table, data)
            if len(data):
                done.append((table.name()[-1], sorted(data["job_id"].to_pylist())))

        monkeypatch.setattr(lake_tables, "replace_rows", replace_rows)
        return done

    def killed(self, landing, lake, where, nth, table=None):
        lake.fresh_pod()
        assert lake.killed(landing.env, NOW.replace(tzinfo=timezone.utc), where, nth, table) is None

    def test_slices_follow_job_id_and_leave_nothing_out(self, landing, lake, loads):
        for job_id in (7, 1, 5, 2, 9):
            add_job(landing, job_id)
        add_jdl(landing, 2, JDL % "newer")
        nightly(landing, lake)
        assert [ids for table, ids in loads if table == "job_info"] == [[1, 2], [5, 7], [9]]
        assert [ids for table, ids in loads if table == "trace"] == [[1, 2], [5, 7], [9]]
        jdls = [ids for table, ids in loads if table == "mon_jdls_parsed"]
        assert sorted(sum(jdls, [])) == [1, 2, 5, 7, 9]
        assert served(lake, "mon_jdls_parsed", "jdl__ttl")[2] == "newer"

        loads.clear()
        landing.execute("UPDATE job_info SET status = 'KILLED' WHERE job_id IN (9, 1, 5)")
        nightly(landing, lake)
        assert loads == [("job_info", [1, 5]), ("job_info", [9])]

    @pytest.mark.parametrize("where, first_left", [("slice", 5), ("files", 0), ("commit", 0), ("record", 0)])
    def test_goes_on_after_the_last_slice_that_was_recorded(self, landing, lake, loads, where, first_left):
        for job_id in range(1, 9):
            add_job(landing, job_id, status="RUNNING")
        self.killed(landing, lake, where, 2 if where == "slice" else 1)
        # Behind its back: in a slice it has loaded, and in one it has not.
        landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id IN (2, 8)")
        add_job(landing, 0)
        nightly(landing, lake)

        job_info = [ids for table, ids in loads if table == "job_info"]
        assert job_info[0][0] == first_left
        assert sorted(served(lake, "job_info")) == list(range(9))
        assert {j for j, status in served(lake, "job_info", "status").items() if status == "DONE"} == {0, 2, 8}
        assert len(lake.rows("job_info")) == len(lake.rows("trace")) == len(lake.rows("mon_jdls_parsed")) == 9

        # The position is the ordinary one again.
        loads.clear()
        landing.execute("UPDATE job_info SET status = 'KILLED' WHERE job_id = 3")
        nightly(landing, lake)
        assert loads == [("job_info", [3])]

    def test_a_run_that_goes_on_is_killed_too(self, landing, lake, loads):
        for job_id in range(1, 11):
            add_job(landing, job_id, status="RUNNING")
        self.killed(landing, lake, "slice", 1, "job_info")
        landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1")
        self.killed(landing, lake, "slice", 2, "job_info")
        landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 4")
        self.killed(landing, lake, "slice", 1, "mon_jdls")
        landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 7")
        add_jdl(landing, 1, JDL % "newer")
        nightly(landing, lake)

        assert {j for j, status in served(lake, "job_info", "status").items() if status == "DONE"} == {1, 4, 7}
        jdls = served(lake, "mon_jdls_parsed", "jdl__ttl")
        assert len(jdls) == 10 and jdls[1] == "newer"
        assert [ids for table, ids in loads if table == "mon_jdls_parsed"] == [[3, 4], [5, 6], [7, 8], [9, 10], [1]]

    def test_killed_later_than_the_first_night(self, landing, lake, loads):
        """The slices left are read by the position from before the killed run,
        not by its own."""
        for job_id in range(1, 7):
            add_job(landing, job_id, status="RUNNING")
        nightly(landing, lake)
        landing.execute("UPDATE job_info SET status = 'ERROR_V' WHERE job_id IN (1, 2, 4, 6)")
        self.killed(landing, lake, "slice", 1, "job_info")
        landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1")
        loads.clear()
        nightly(landing, lake)
        assert loads == [("job_info", [4, 6]), ("job_info", [1])]
        status = served(lake, "job_info", "status")
        assert [status[j] for j in range(1, 7)] == ["DONE", "ERROR_V", "RUNNING", "ERROR_V", "RUNNING", "ERROR_V"]

    def test_failover_between_a_killed_run_and_the_next(self, landing, lake):
        """The rows of the slices it has loaded can be older again, the ones it
        has not loaded can be lost, and all transaction ids are used twice."""
        for job_id in range(1, 7):
            add_job(landing, job_id, status="RUNNING")
        nightly(landing, lake)
        landing.server.copy_to_replica()
        landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id IN (1, 2, 3, 5)")
        self.killed(landing, lake, "slice", 1, "job_info")
        landing.close()
        landing.server.fail_over()
        landing.execute("UPDATE job_info SET status = 'KILLED' WHERE job_id IN (3, 4)")
        add_jdl(landing, 1, JDL % "newer")
        for _ in range(100):  # past the lost ids
            landing.rows("SELECT pg_current_xact_id()")
        landing.execute("UPDATE job_info SET status = 'ERROR_V' WHERE job_id = 6")
        nightly(landing, lake)

        status = served(lake, "job_info", "status")
        assert [status[j] for j in range(1, 7)] == ["DONE", "DONE", "KILLED", "KILLED", "RUNNING", "ERROR_V"]
        assert served(lake, "mon_jdls_parsed", "jdl__ttl")[1] == "newer"

    def test_another_database_between_a_killed_run_and_the_next(self, landing, lake, tmp_path):
        """What the killed run has loaded says nothing about this one's rows."""
        for job_id in range(1, 5):
            add_job(landing, job_id)
        self.killed(landing, lake, "slice", 1, "job_info")
        other = local_stack.PostgresServer(tmp_path)
        other.start()
        try:
            with other.database() as moved:
                for job_id in (1, 2, 8, 9):
                    add_job(moved, job_id, status="KILLED")
                nightly(moved, lake)
        finally:
            other.stop()
        assert served(lake, "trace").keys() == {1, 2, 8, 9}
        assert served(lake, "job_info", "status")[8] == "KILLED"

    def test_an_operators_request_covers_the_slices_of_a_killed_run(self, landing, lake, loads):
        for job_id in range(1, 5):
            add_job(landing, job_id)
        nightly(landing, lake)
        landing.execute("UPDATE job_info SET site = 'X'")
        self.killed(landing, lake, "slice", 1, "job_info")
        drop_from_lake(lake, 1)
        nightly(landing, lake, INGEST_REREAD_SINCE=str(NOW - timedelta(days=2)))
        assert set(served(lake, "job_info")) == set(served(lake, "trace")) == {1, 2, 3, 4}

    def test_dlt_may_ask_twice_for_the_same_slice(self, landing, lake):
        for job_id in range(1, 6):
            add_job(landing, job_id)
        engine = engine_from_credentials(landing.url)  # as dlt makes it: with psycopg2
        through, state = pipeline._Pass(), {}
        with engine.connect() as conn:
            first = through.begin("job_info", conn, state, landing.env)
            assert through.begin("job_info", conn, state, landing.env) == first
            assert state["unfinished"]["up_to"] == 2
            through.loaded()
            assert through.begin("job_info", conn, state, landing.env) != first
            assert state["unfinished"]["up_to"] == 4
        engine.dispose()

    def test_the_jdls_are_read_by_a_plan_for_all_of_them(self, landing, lake, monkeypatch):
        """Not for the first tenth, as PostgreSQL plans a cursor (pipeline.py, `_PLAN_FOR_ALL_ROWS`)."""
        add_job(landing, 1)
        begin, sessions = pipeline._Pass.begin, {}

        def noted(self, table, conn, *args):
            sessions[table] = conn.exec_driver_sql("SHOW cursor_tuple_fraction").scalar()
            return begin(self, table, conn, *args)

        monkeypatch.setattr(pipeline._Pass, "begin", noted)
        nightly(landing, lake)
        assert sessions["mon_jdls"] == "1"
        assert set(served(lake, "mon_jdls_parsed")) == {1}

    def test_the_loads_own_sessions_have_memory_to_sort_in(self, landing, lake, monkeypatch):
        """`work_mem`, in every session that cuts a table's slices or reads them (pipeline.py, `_WORK_MEM`)."""
        import connectorx

        add_job(landing, 1)
        read_sql, sessions, by_connectorx = connectorx.read_sql, set(), []

        def noted_statement(conn, cursor, statement, *args):
            table = re.search(r"FROM (job_info|trace|mon_jdls)\b", statement)
            if table:
                with conn.connection.cursor() as own:
                    own.execute("SHOW work_mem")
                    sessions.add((table[1], own.fetchone()[0]))

        def noted_read(address, query, **kwargs):
            setting = read_sql(address, "SELECT current_setting('work_mem') AS work_mem", **kwargs)
            by_connectorx.append(setting["work_mem"][0].as_py())
            return read_sql(address, query, **kwargs)

        monkeypatch.setattr(connectorx, "read_sql", noted_read)
        sa.event.listen(sa.engine.Engine, "before_cursor_execute", noted_statement)
        try:
            nightly(landing, lake)
        finally:
            sa.event.remove(sa.engine.Engine, "before_cursor_execute", noted_statement)
        assert sessions == {("job_info", "1GB"), ("trace", "1GB"), ("mon_jdls", "1GB")}
        assert by_connectorx == ["1GB", "1GB"]  # job_info and trace

    def test_retention_selects_the_old_jobs_with_the_servers_work_mem(self, landing, lake, monkeypatch):
        """With the load's 1GB that query took 133 s instead of 76."""
        add_job(landing, 1)
        nightly(landing, lake)
        select, sessions = retention.select_old_job_ids, []

        def noted(conn, *args):
            with conn.cursor() as cur:
                cur.execute("SHOW work_mem")
                sessions.append(cur.fetchone()[0])
            return select(conn, *args)

        monkeypatch.setattr(retention, "select_old_job_ids", noted)
        assert retention.run(landing.env) == 0
        assert sessions == [landing.dicts("SHOW work_mem")[0]["work_mem"]]

    def test_a_slice_that_was_never_read_is_not_taken_for_loaded(self):
        with pytest.raises(RuntimeError, match="without reading"):
            pipeline._Pass().loaded()


def test_columns_that_job_info_gets_later_and_a_trace_that_is_replaced(landing, lake):
    """The job details fetcher notes when it asked (`status_read_at`, `trace_read_at`), and asks again for the trace of a
    job that has run once more. The columns come while the lake has rows, first NULL everywhere; and retention, which
    compares every column, deletes the jobs in the end."""
    old = NOW - timedelta(days=20)
    for job_id in (1, 2):
        add_job(landing, job_id, last_update=old)
    nightly(landing, lake)
    landing.execute("ALTER TABLE job_info ADD COLUMN status_read_at timestamptz, ADD COLUMN trace_read_at timestamptz")
    add_job(landing, 3, last_update=old)
    nightly(landing, lake)
    assert served(lake, "job_info") == {1: 1, 2: 2, 3: 3}

    asked = datetime(2026, 11, 20, 1, 2, 3, 456789, tzinfo=timezone.utc)
    landing.execute("UPDATE job_info SET status_read_at = %s, trace_read_at = %s WHERE job_id = 1", (asked, asked))
    landing.execute("UPDATE trace SET walltime = 777, laststatuschangetimestamp = 1790000009000 WHERE job_id = 1")
    nightly(landing, lake)
    for column in ("status_read_at", "trace_read_at"):
        assert served(lake, "job_info", column) == {1: asked, 2: None, 3: None}
    assert served(lake, "trace", "walltime") == {1: 777, 2: None, 3: None}
    assert served(lake, "job_info", "status") == {1: "DONE", 2: "DONE", 3: "DONE"}

    assert retention.run(landing.env) == 0
    assert landing.rows("SELECT job_id FROM job_info UNION SELECT job_id FROM trace UNION SELECT job_id FROM mon_jdls") == []
    assert set(served(lake, "job_info")) == set(served(lake, "trace")) == set(served(lake, "mon_jdls_parsed")) == {1, 2, 3}


def test_the_columns_that_job_info_gets_later_have_the_types_the_view_stands_in_for(landing, lake, monkeypatch):
    """Else the view would change the type of a column on the night it arrives. And a job with them goes as any."""
    landing.execute(
        "ALTER TABLE job_info ADD COLUMN status_read_at timestamptz, ADD COLUMN trace_read_at timestamptz, "
        "ADD COLUMN resubmissions integer, ADD COLUMN error_code integer, ADD COLUMN priority integer, ADD COLUMN price real"
    )
    add_job(landing, 1, last_update=NOW - timedelta(days=20))
    landing.execute("UPDATE job_info SET resubmissions = 2, price = 100.1, trace_read_at = now()")
    nightly(landing, lake)
    lake_types = {f.name: str(f.field_type) for f in lake.catalog().load_table("alice.job_info").schema().fields}
    in_trino = {"int": "INTEGER", "float": "REAL", "timestamptz": "TIMESTAMP(6) WITH TIME ZONE"}
    assert {name: in_trino[lake_types[name]] for name in JOB_INFO_LATER} == JOB_INFO_LATER
    assert retention.run(landing.env) == 0
    assert landing.rows("SELECT job_id FROM job_info") == []


# What `price` can hold: not exact in 32 bits, the smallest and largest, NaN, one past the whole numbers of 32 bits.
PRICES = (1.1, 0.1, 1e-7, 3.4e38, 0.0, math.nan, 16777217.0, 123456.789)


@pytest.mark.parametrize("margin", [0, 1_000_000], ids=["old rows not read again", "old rows read again"])
def test_four_columns_added_to_job_info_after_the_first_load(landing, lake, monkeypatch, caplog, margin):
    """The collector adds them to a table that the lake has already. The jobs from before have NULL on both sides,
    and retention lets every job go whose row the lake holds as it is."""
    monkeypatch.setattr(pipeline, "XID_SAFETY_MARGIN", margin)
    recent = NOW - timedelta(days=15)  # old for retention, and not yet read again as overdue
    names = ("resubmissions", "error_code", "priority", "price")

    def old_job(job_id):
        add_job(landing, job_id, last_update=recent)
        landing.execute("UPDATE trace SET laststatuschangetimestamp = NULL WHERE job_id = %s", (job_id,))

    for job_id in (1, 2):
        old_job(job_id)
    nightly(landing, lake)
    landing.execute(
        "ALTER TABLE job_info ADD COLUMN resubmissions integer, ADD COLUMN error_code integer, "
        "ADD COLUMN priority integer, ADD COLUMN price real"
    )
    added = {}
    for job_id, price in enumerate(PRICES, start=3):
        old_job(job_id)
        added[job_id] = (job_id - 3, 2147483647 if job_id % 2 else -2147483648, job_id, price)
        landing.execute(
            "UPDATE job_info SET resubmissions = %s, error_code = %s, priority = %s, price = %s WHERE job_id = %s",
            (*added[job_id], job_id),
        )
    nightly(landing, lake)

    held = {row["job_id"]: [row[name] for name in names] for row in lake.rows("job_info")}
    assert held[1] == held[2] == [None] * 4
    assert landing.rows(f"SELECT job_id FROM job_info WHERE num_nulls({', '.join(names)}) = 4 ORDER BY 1") == [(1,), (2,)]
    for job_id, (*whole, price) in added.items():
        assert held[job_id][:3] == whole
        as_32_bits, served = c_float(price).value, held[job_id][3]
        assert served == as_32_bits or (math.isnan(served) and math.isnan(as_32_bits)), (price, served)

    landing.execute("UPDATE job_info SET price = 1.2 WHERE job_id = 3")  # after the load
    with caplog.at_level(logging.WARNING):
        assert retention.run(landing.env) == 0
    for table in ("job_info", "trace", "mon_jdls"):
        assert landing.rows(f"SELECT job_id FROM {table}") == [(3,)], table
    assert "3 differs in price" in caplog.text


def test_the_weekly_maintenance_commits_at_the_same_moment(landing, lake, monkeypatch):
    """The commit is refused, and dlt does the load again on the table as it is
    then: nothing of the other commit is undone, and the night succeeds."""
    for job_id in (1, 2):
        add_job(landing, job_id, status="RUNNING")
    nightly(landing, lake)
    snapshot, attempts = lake_tables._snapshot, []

    def with_competition(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 1:
            lake.catalog().load_table("alice.job_info").delete(EqualTo("job_id", 2))
        return snapshot(*args, **kwargs)

    monkeypatch.setattr(lake_tables, "_snapshot", with_competition)
    landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1")
    nightly(landing, lake)
    assert len(attempts) == 2
    assert served(lake, "job_info", "status") == {1: "DONE"}


def test_records_of_old_loads_are_removed(landing, lake, monkeypatch):
    records = lake.root / "warehouse" / "alice" / "_dlt_loads"
    add_job(landing, 1)
    monkeypatch.setattr(pipeline, "_now", lambda: datetime.now(timezone.utc))
    nightly(landing, lake)
    first = set(records.iterdir())
    assert len(first) == 3
    monkeypatch.setattr(pipeline, "_now", lambda: datetime.now(timezone.utc) + timedelta(days=29))
    nightly(landing, lake)
    assert first < set(records.iterdir())
    monkeypatch.setattr(pipeline, "_now", lambda: datetime.now(timezone.utc) + timedelta(days=31))
    nightly(landing, lake)
    assert list(records.iterdir()) == []
    # Nothing depends on them.
    add_job(landing, 2)
    nightly(landing, lake)
    assert set(served(lake, "trace")) == {1, 2}


def test_the_collectors_own_tables_stay_out(landing, lake):
    """mon_data also has some twenty tables of the MonALISA library. None of
    them is loaded, or even looked at."""
    landing.execute('CREATE TABLE monitor_s_3hour (rectime bigint, mval double precision, "odd name" point)')
    landing.execute("CREATE TABLE abping (mfarm text, job_id bigint)")
    landing.execute("INSERT INTO abping VALUES ('x', 1)")
    add_job(landing, 1)
    for source in (pipeline.build_job_info_source(landing.url, {}), pipeline.build_trace_source(landing.url, {})):
        assert len(source.resources) == 1
    nightly(landing, lake)
    tables = {name for _, name in lake.catalog().list_tables("alice")}
    assert {t for t in tables if not t.startswith("_dlt")} == {"job_info", "trace", "mon_jdls_parsed"}


class TestFailover:
    """An asynchronous replica takes over: same system identifier, the last
    writes gone, and their transaction ids handed out a second time."""

    def test_rows_that_reuse_transaction_ids_are_read(self, landing, lake):
        add_job(landing, 1, status="RUNNING")
        landing.server.copy_to_replica()
        for job_id in range(100, 160):
            add_job(landing, job_id)
        nightly(landing, lake)  # its position is one the replica never reached
        landing.close()
        landing.server.fail_over()

        landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1")
        add_job(landing, 2, ttl="after")
        for job_id in range(200, 290):  # ... and is passed again before the next nightly
            add_job(landing, job_id)
        nightly(landing, lake)

        assert served(lake, "job_info", "status")[1] == "DONE"
        assert {2, 200, 289} <= set(served(lake, "job_info")) & set(served(lake, "trace"))
        assert served(lake, "mon_jdls_parsed", "jdl__ttl")[2] == "after"
        # What only the lake still has stays there.
        assert {100, 159} <= set(served(lake, "job_info"))

    def test_lost_final_status_survives_in_the_lake(self, landing, lake, monkeypatch):
        """The DONE and a later event were loaded, then lost with the primary.
        The job is past the day in which the collector would ask again."""
        quiet = NOW - timedelta(hours=25)
        add_job(landing, 1, quiet - timedelta(minutes=5), status="RUNNING")
        add_job(landing, 2, quiet, status="RUNNING")
        landing.server.copy_to_replica()
        landing.execute("UPDATE job_info SET status = 'DONE', last_update = %s", (quiet,))
        nightly(landing, lake)
        landing.close()
        landing.server.fail_over()
        nightly(landing, lake)

        assert served(lake, "job_info", "status") == {1: "DONE", 2: "DONE"}
        assert served(lake, "job_info", "last_update") == {1: quiet, 2: quiet}

        # Retention must not be stuck with the older row for ever.
        monkeypatch.setattr(retention, "_now", lambda: (NOW + timedelta(days=20)).replace(tzinfo=timezone.utc))
        assert retention.run(landing.env) == 0
        assert landing.rows("SELECT count(*) FROM job_info") == [(0,)]



class TestTheLakeKnowsMore:
    """The collector asks about a job until it is DONE and never after that, so
    nothing it writes later can mean that the job is not DONE. PostgreSQL can
    still say something else: it has lost the DONE, or the row is a new one."""

    LATER = NOW + timedelta(minutes=5)

    def after(self, landing, lake, *changes) -> dict:
        for change in changes:
            landing.execute(change)
        nightly(landing, lake)
        return {row["job_id"]: (row["status"], row["last_update"]) for row in lake.rows("job_info")}

    def test_done_lost_in_a_crash_then_a_flag_is_set(self, landing, lake):
        """Same timeline, and the row has a transaction id later than the last
        load: nothing but the lake shows that it is the older one."""
        quiet = NOW - timedelta(hours=20)
        add_job(landing, 1, quiet - timedelta(minutes=1), status="RUNNING")
        landing.execute("UPDATE job_info SET trace_set = false")
        landing.server.copy_to_replica()
        assert self.after(
            landing, lake, f"UPDATE job_info SET status = 'DONE', last_update = '{quiet}'"
        ) == {1: ("DONE", quiet)}
        landing.close()
        landing.server.crash()
        for job_id in range(100, 130):
            add_job(landing, job_id)

        assert self.after(landing, lake, "UPDATE job_info SET trace_set = true WHERE job_id = 1")[1] == ("DONE", quiet)

    def test_event_lost_from_a_finished_job(self, landing, lake):
        """DONE on both sides and every field filled: only the time is older."""
        quiet = NOW - timedelta(hours=20)
        add_job(landing, 1, quiet)
        nightly(landing, lake)
        assert self.after(landing, lake, f"UPDATE job_info SET last_update = '{quiet - timedelta(minutes=1)}'") == {
            1: ("DONE", quiet)
        }

    def test_done_lost_in_a_failover_then_an_event(self, landing, lake, monkeypatch):
        add_job(landing, 1, status="RUNNING")
        landing.server.copy_to_replica()
        self.after(landing, lake, "UPDATE job_info SET status = 'DONE'")
        landing.close()
        landing.server.fail_over()

        after = self.after(landing, lake, f"UPDATE job_info SET last_update = '{self.LATER}'")

        assert after == {1: ("DONE", self.LATER)}
        monkeypatch.setattr(retention, "_now", lambda: (NOW + timedelta(days=20)).replace(tzinfo=timezone.utc))
        assert retention.run(landing.env) == 0
        assert landing.rows("SELECT count(*) FROM job_info") == [(0,)]

    @pytest.mark.parametrize("answer", ["RUNNING", "KILLED"])
    def test_job_that_comes_back_and_gets_another_answer(self, landing, lake, answer):
        add_job(landing, 1)
        nightly(landing, lake)
        after = self.after(
            landing,
            lake,
            "TRUNCATE job_info, trace, mon_jdls",
            f"INSERT INTO job_info (job_id, site, status, last_update) VALUES (1, 'CERN', '{answer}', '{self.LATER}')",
        )
        assert after == {1: ("DONE", self.LATER)}

    @pytest.mark.parametrize("end", ["ZOMBIE", "RUNNING", "ERROR_V", "DONE"])
    @pytest.mark.parametrize("retained", [False, True])
    def test_failed_job_that_runs_again(self, landing, lake, monkeypatch, retained, end):
        """Its event comes first, a nightly runs, and only then the collector
        asks for the status, which does not touch last_update. For a while the
        lake has the old status with the new time, and nothing about the two
        rows shows which status is the later one."""
        add_job(landing, 1, NOW - timedelta(days=1), status="ERROR_E")
        nightly(landing, lake)
        if retained:
            landing.execute("TRUNCATE job_info, trace, mon_jdls")
        assert self.after(
            landing,
            lake,
            f"INSERT INTO job_info (job_id, site, last_update) VALUES (1, 'CERN', '{self.LATER}') "
            f"ON CONFLICT (job_id) DO UPDATE SET last_update = '{self.LATER}'",
        ) == {1: ("ERROR_E", self.LATER)}

        assert self.after(landing, lake, f"UPDATE job_info SET status = '{end}'") == {1: (end, self.LATER)}

        monkeypatch.setattr(retention, "_now", lambda: (NOW + timedelta(days=20)).replace(tzinfo=timezone.utc))
        assert retention.run(landing.env) == 0
        assert landing.rows("SELECT count(*) FROM job_info") == [(0,)]

    def test_retention_notices_a_status_the_nightly_has_missed(self, landing, lake, monkeypatch, capsys):
        """The same job, with the last nightly missing."""
        add_job(landing, 1, status="ERROR_E")
        nightly(landing, lake)
        landing.execute("UPDATE job_info SET status = 'ZOMBIE'")
        monkeypatch.setattr(retention, "_now", lambda: (NOW + timedelta(days=20)).replace(tzinfo=timezone.utc))
        assert retention.run(landing.env) == 0
        assert "RETENTION held_back=1 allowed=100 job_ids=1" in capsys.readouterr().out
        assert landing.rows("SELECT status FROM job_info") == [("ZOMBIE",)]

    def test_only_rows_that_may_need_it_are_looked_up(self, landing, lake, monkeypatch):
        for job_id in (1, 2, 3, 4):
            add_job(landing, job_id, NOW - timedelta(hours=job_id))
        nightly(landing, lake)
        looked_up = []
        read = retention.read_lake_rows
        monkeypatch.setattr(
            retention, "read_lake_rows", lambda table, ids, *a: looked_up.extend(ids) or read(table, ids, *a)
        )
        self.after(
            landing,
            lake,
            # finished, complete, with an event later than anything in the lake
            f"UPDATE job_info SET last_update = '{self.LATER}' WHERE job_id = 1",
            f"UPDATE job_info SET last_update = '{self.LATER}', status = 'RUNNING' WHERE job_id = 2",
            f"UPDATE job_info SET last_update = '{self.LATER}', trace_set = false WHERE job_id = 3",
            f"UPDATE job_info SET last_update = '{NOW - timedelta(hours=1)}' WHERE job_id = 4",
        )
        assert sorted(looked_up) == [2, 3, 4]


class TestTransactionIdWraparound:
    """2^31 transactions are 47 days of the collector's traffic. Rows can be
    older: held back by retention, or written while ingest was off."""

    @pytest.fixture
    def old_landing(self, tmp_path):
        server = local_stack.PostgresServer(tmp_path)
        server.start()
        with server.database() as db:
            yield db
        server.stop()

    def pass_47_days(self, landing):
        landing.close()
        landing.server.advance_transactions(2**31 - 50_000_000)

    def test_last_jdl_and_new_rows(self, old_landing, lake):
        landing = old_landing
        long_ago = NOW - timedelta(days=100)
        add_job(landing, 1, long_ago, ttl="oldest")
        add_job(landing, 2, long_ago)
        self.pass_47_days(landing)
        add_jdl(landing, 1, JDL % "older")
        self.pass_47_days(landing)
        add_jdl(landing, 1, JDL % "last")
        self.pass_47_days(landing)
        ages = [age for (age,) in landing.rows("SELECT age(xmin) FROM mon_jdls WHERE job_id = 1 ORDER BY ctid")]
        assert ages[0] < ages[2] and ages[1] < 0  # or this test proves nothing

        nightly(landing, lake)
        assert served(lake, "mon_jdls_parsed", "jdl__ttl") == {1: "last", 2: "1"}

        # The next load starts from a position of more than 32 bits.
        add_job(landing, 3)
        landing.execute("UPDATE job_info SET status = 'KILLED' WHERE job_id = 3")
        nightly(landing, lake)
        assert served(lake, "job_info", "status") == {1: "DONE", 2: "DONE", 3: "KILLED"}
        assert served(lake, "mon_jdls_parsed", "jdl__ttl") == {1: "last", 2: "1", 3: "1"}

        assert retention.run(landing.env) == 0
        assert landing.rows("SELECT job_id, full_jdl FROM mon_jdls") == [(3, JDL % "1")]

    def test_a_position_from_47_days_ago(self, old_landing, lake):
        landing = old_landing
        add_job(landing, 1)
        nightly(landing, lake)
        self.pass_47_days(landing)
        self.pass_47_days(landing)
        add_job(landing, 2)
        nightly(landing, lake)
        assert set(served(lake, "trace")) == {1, 2}


def test_mon_jdls_without_seq_is_refused(landing, lake):
    """Without it there is no telling which JDL of a job is the last one."""
    add_job(landing, 1)
    landing.execute("ALTER TABLE mon_jdls DROP COLUMN seq")
    with pytest.raises(SystemExit, match="mon_jdls has no column seq"):
        nightly(landing, lake)
    assert lake.rows("job_info") == []  # before anything was loaded
    with pytest.raises(SystemExit, match="mon_jdls has no column seq"):
        retention.run(landing.env)


class TestOneRunAtATime:
    @pytest.mark.parametrize("command", [pipeline.run_nightly, retention.run])
    def test_a_second_run_refuses_to_start(self, landing, lake, command):
        with pipeline.exclusive_run(landing.url):
            with pytest.raises(SystemExit, match="another nightly or retention is running"):
                command(landing.env)
        assert command(landing.env) == 0

    def test_the_lock_goes_with_the_process(self, landing, lake):
        add_job(landing, 1)
        assert lake.killed(landing.env, NOW.replace(tzinfo=timezone.utc), "commit", 1) is None
        nightly(landing, lake)


def test_hostile_jdls(landing, lake):
    """None of them stops the nightly, each one is served, and retention can
    verify every one of them."""
    jdls = hostile_jdls(seed=1, count=400)
    old = NOW - timedelta(days=15)
    for job_id, jdl in enumerate(jdls):
        landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (%s, 'CERN', %s)", (job_id, old))
        add_jdl(landing, job_id, jdl)
    nightly(landing, lake)

    rows = {row["job_id"]: row for row in lake.rows("mon_jdls_parsed")}
    assert len(rows) == len(jdls)
    parsed = [job_id for job_id, row in rows.items() if row["jdl_parse_ok"]]
    assert 100 < len(parsed) < 380  # neither all nonsense nor all harmless
    assert all(rows[j]["full_jdl_raw"] == jdls[j] for j in rows if j not in parsed)

    assert retention.run(landing.env) == 0
    assert landing.rows("SELECT count(*) FROM mon_jdls") == [(0,)]


def test_empty_landing_tables(landing, lake):
    nightly(landing, lake)
    add_job(landing, 1)
    nightly(landing, lake)
    assert set(served(lake, "job_info")) == set(served(lake, "trace")) == set(served(lake, "mon_jdls_parsed")) == {1}
