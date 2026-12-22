"""The nightly against a real PostgreSQL and a real (local) Iceberg lake: which
rows it reads, what the lake then serves, and that no single row can stop it.
Weeks of mixed traffic are in test_collector_simulation.py."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from pyiceberg.expressions import EqualTo

from alice_ingest import pipeline, retention
from alice_ingest.contract_columns import JOB_INFO_COLUMNS, TRACE_COLUMNS

NOW = datetime(2026, 11, 20, 2, 0)
JDL = '{\\"TTL\\": \\"%s\\"}'


@pytest.fixture(autouse=True)
def clock(monkeypatch):
    now = lambda: NOW.replace(tzinfo=timezone.utc)  # noqa: E731
    monkeypatch.setattr(pipeline, "_now", now)
    monkeypatch.setattr(retention, "_now", now)


def add_job(landing, job_id, last_update=NOW - timedelta(hours=1), status="DONE", ttl="1"):
    landing.execute(
        "INSERT INTO job_info VALUES (%s, true, true, %s, 1790000000, %s, 'CERN')", (job_id, status, last_update)
    )
    landing.execute("INSERT INTO trace (job_id, laststatuschangetimestamp) VALUES (%s, 1790000000000)", (job_id,))
    landing.execute("INSERT INTO mon_jdls VALUES (%s, '1', %s)", (job_id, JDL % ttl))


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
    assert columns("trace") == {name: "long" for name in TRACE_COLUMNS.values()} | numbers | texts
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
    assert set(columns("job_info")) == set(JOB_INFO_COLUMNS.values())


def test_reads_what_was_written_since_and_nothing_twice(landing, lake):
    add_job(landing, 1, status="RUNNING")
    add_job(landing, 2)
    long_ago = NOW - timedelta(days=17)  # retention refused it: 14 days + grace
    add_job(landing, 3, long_ago)
    nightly(landing, lake)
    assert served(lake, "job_info", "status") == {1: "RUNNING", 2: "DONE", 3: "DONE"}

    # A late status; a JDL and a trace for a job_id below those already read.
    landing.execute("UPDATE job_info SET status = 'DONE' WHERE job_id = 1")
    landing.execute("INSERT INTO mon_jdls VALUES (0, '1', %s)", (JDL % "0",))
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
    landing.execute("INSERT INTO mon_jdls VALUES (1, '1', %s)", (JDL % "second",))
    add_job(landing, 2, ttl="only")
    nightly(landing, lake)
    assert served(lake, "mon_jdls_parsed", "jdl__ttl") == {1: "second", 2: "only"}

    # Another copy on a later night, with a field less than the ones before.
    landing.execute("INSERT INTO mon_jdls VALUES (1, '1', %s)", ('{\\"Other\\": \\"third\\"}',))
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

    landing.execute("INSERT INTO mon_jdls VALUES (1, '1', %s)", ('{"Y": "y", "X": "x"}',))
    nightly(landing, lake)

    (row,) = lake.rows("mon_jdls_parsed")
    assert (row["jdl__ttl"], row["jdl__x"], row["jdl__y"], row["jdl__never_seen_again"]) == (None, "x", "y", None)


@pytest.mark.parametrize("lookup_size", [10_000, 1])
def test_a_bare_row_does_not_erase_what_was_fetched_before(landing, lake, monkeypatch, lookup_size):
    # Size 1: many lookups in the lake, some of which find nothing.
    monkeypatch.setattr(retention, "LAKE_LOOKUP_SIZE", lookup_size)
    add_job(landing, 1)
    add_job(landing, 2)
    nightly(landing, lake)

    # Retention has removed both jobs; both send an event again. For one the
    # collector gets a new status, for the other no answer at all.
    landing.execute("TRUNCATE job_info, trace, mon_jdls")
    landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (1, 'CERN', %s), (2, 'CERN', %s)", (NOW, NOW))
    landing.execute("UPDATE job_info SET status = 'KILLED', job_submit_timestamp = 7 WHERE job_id = 2")
    landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (3, 'CERN', %s)", (NOW,))
    nightly(landing, lake)

    rows = {row.pop("job_id"): row for row in lake.rows("job_info")}
    unchanged = {"jdl_set": True, "trace_set": True, "last_update": NOW, "site": "CERN"}
    assert rows[1] == {"status": "DONE", "job_submit_timestamp": 1790000000, **unchanged}
    assert rows[2] == {"status": "KILLED", "job_submit_timestamp": 7, **unchanged}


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
        landing.execute("INSERT INTO mon_jdls VALUES (%s, NULL, %s)", (job_id, jdl))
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

    # 2 and 3: the lake has no way to hold these numbers, so they stay.
    assert retention.run(landing.env) == 1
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
    landing.execute("INSERT INTO mon_jdls VALUES (1, '1', %s)", (JDL % "newer",))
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
        assert retention.run(landing.env) == 1  # job 2 is not in the lake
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

    def test_a_later_answer_replaces_done(self, landing, lake):
        """Only a row that is NOT newer than the lake's is held back."""
        add_job(landing, 1)
        nightly(landing, lake)
        landing.execute("UPDATE job_info SET status = 'KILLED' WHERE job_id = 1")
        nightly(landing, lake)
        assert served(lake, "job_info", "status") == {1: "KILLED"}


def test_empty_landing_tables(landing, lake):
    nightly(landing, lake)
    add_job(landing, 1)
    nightly(landing, lake)
    assert set(served(lake, "job_info")) == set(served(lake, "trace")) == set(served(lake, "mon_jdls_parsed")) == {1}
