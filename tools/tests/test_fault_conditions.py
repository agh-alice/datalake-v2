"""The conditions and cures of `docs/data/faults.yaml`, run as they are written over made-up tables in DuckDB: SQL of
columns that exist, and a condition true or false but never NULL, so that `WHERE NOT (condition)` loses no row unsaid.
What DuckDB lacks of Trino's is given to it as macros. How many rows each condition finds was counted once on the real
lake (the pull request that brought it).

Run with: python -m unittest discover -s tools/tests
CI sets REQUIRE_DUCKDB=1: a test that would be skipped there fails instead.
"""

from __future__ import annotations

import os
import re
import unittest
from pathlib import Path

try:
    import duckdb
    import yaml
except ImportError:
    duckdb = None
if os.environ.get("REQUIRE_DUCKDB") and duckdb is None:
    raise ImportError("REQUIRE_DUCKDB is set, and duckdb or yaml cannot be imported")

LIST = Path(__file__).resolve().parents[2] / "docs" / "data" / "faults.yaml"
# The columns that conditions use, in the lake's names. A new condition brings its column here.
TABLES = {
    "job_info": "job_id BIGINT, status VARCHAR, last_update TIMESTAMP, trace_read_at TIMESTAMPTZ, "
    "resubmissions INTEGER, trace_set BOOLEAN",
    "trace": "job_id BIGINT, site VARCHAR, host VARCHAR, walltime DOUBLE, cputime DOUBLE, "
    "aliencpuefficiency DOUBLE, requestedcpus INTEGER, requestedttl INTEGER, "
    "masterjobid BIGINT, startedtimestamp BIGINT, finaltimestamp BIGINT, savingtimestamp BIGINT, "
    "laststatuschangetimestamp BIGINT",
    "trace_usage": "job_id BIGINT, cpu_seconds DOUBLE[], core_seconds DOUBLE[], rss_max_mb DOUBLE[]",
    "trace_text": "job_id BIGINT, text VARCHAR",
    "job_status_changes": "job_id BIGINT, status VARCHAR, status_time TIMESTAMPTZ",
}
RAL = "ALICE::RAL::LCG"


@unittest.skipIf(duckdb is None, "duckdb or yaml is not installed")
class Conditions(unittest.TestCase):
    def setUp(self):
        self.faults = {fault["id"]: fault for fault in yaml.safe_load(LIST.read_text())["faults"]}
        self.con = con = duckdb.connect()
        con.execute("SET TimeZone = 'UTC'")  # the cluster's
        con.execute("ATTACH ':memory:' AS lake")
        con.execute("CREATE SCHEMA lake.alice")
        for table, columns in TABLES.items():
            con.execute(f"CREATE TABLE lake.alice.{table} ({columns})")
        con.execute("CREATE MACRO element_at(list, n) AS list_extract(list, n)")
        con.execute("CREATE MACRO to_unixtime(moment) AS epoch(moment)")

    def add(self, table, **row):
        names = ", ".join(row)
        marks = ", ".join("?" * len(row))
        self.con.execute(f"INSERT INTO lake.alice.{table} ({names}) VALUES ({marks})", [*row.values()])

    def found(self, fault, table="") -> list:
        """The job_ids for which the fault's condition is true."""
        table = table or next(iter(self.faults[fault]["rows"]))
        condition = self.faults[fault]["rows"][table]
        answer = self.con.execute(f"SELECT job_id FROM lake.alice.{table} WHERE {condition} ORDER BY job_id")
        return [job_id for (job_id,) in answer.fetchall()]

    def test_each_runs_and_is_never_null(self):
        for table in TABLES:
            self.add(table, job_id=1)  # a row of which nothing else is known
        ran = 0
        for fault in self.faults.values():
            for table, condition in fault["rows"].items():
                with self.subTest(fault["id"], table=table):
                    ((value,),) = self.con.execute(f"SELECT ({condition}) FROM lake.alice.{table}").fetchall()
                    self.assertIn(value, (True, False))
                    ran += 1
            for table, cures in fault["cure"].items():
                for column, cure in cures.items():
                    with self.subTest(fault["id"], table=table, column=column):
                        self.con.execute(f"SELECT {cure} AS {column} FROM lake.alice.{table}").fetchall()
        self.assertGreaterEqual(ran, 10)

    def test_walltime_cut_off_and_no_longer_once_mended(self):
        ran = {"requestedcpus": 64, "startedtimestamp": 1_000, "finaltimestamp": 1_000 + 20_000 * 1_000}
        short = ran | {"finaltimestamp": 1_000 + 1_000 * 1_000}
        self.add("trace", job_id=1, walltime=600_000, **ran)  # cut
        self.add("trace", job_id=2, walltime=64 * 20_000, **ran)  # mended
        self.add("trace", job_id=3, walltime=64_000, **short)
        # Never started: no run time to multiply.
        self.add("trace", job_id=4, walltime=0, requestedcpus=8, startedtimestamp=-1, finaltimestamp=1_798_000_000_000)
        self.assertEqual(self.found("walltime-cut-off-at-seven-days-of-core-time"), [1])

    def test_cputime_short_of_cerns_own_figure(self):
        """CERN's efficiency times the core time is its CPU time: a cputime below that by over 1 % is short."""
        cases = {  # job_id: (cputime, walltime, aliencpuefficiency, found)
            1: (100, 1_000, 90, True),  # an earlier run's CPU time was taken off
            2: (890, 1_000, 90, True),
            3: (892, 1_000, 90, False),  # short by less than 1 %
            4: (900, 1_000, 90, False),
            5: (-1, -1, -1, True),  # no line with core time: no CPU time at all
            6: (543_600, 604_000, 90, False),  # cut at seven days: all three of one line
            7: (950, 1_000, 90, False),  # mended, CERN's figure of an earlier line beside it
            8: (0.2, 2, 50, True),  # a run of seconds, short by under a second: short all the same
            9: (0, 1_000, 90, True),
        }
        for job_id, (cputime, walltime, alien, _) in cases.items():
            self.add("trace", job_id=job_id, cputime=cputime, walltime=walltime, aliencpuefficiency=alien)
        expected = [job_id for job_id, (*_, found) in cases.items() if found]
        self.assertEqual(self.found("cputime-short-of-cerns-last-value"), expected)

    def test_the_hours_with_holes_in_the_history(self):
        self.con.execute(
            "INSERT INTO lake.alice.job_status_changes "
            "SELECT 1, 'RUNNING', TIMESTAMPTZ '2026-12-29 09:00:00+00' FROM range(45001)"
        )
        self.add("job_status_changes", job_id=2, status="DONE", status_time="2026-12-29 09:59:59+00")
        self.add("job_status_changes", job_id=3, status="DONE", status_time="2026-12-29 10:00:00+00")
        found = set(self.found("holes-in-the-history-at-peaks"))
        self.assertEqual(found, {1, 2})

    def test_each_finds_its_rows_and_leaves_the_others(self):
        """(fault, table): the rows that the condition is true for, and rows that it is not."""
        text = (LIST.parents[2] / "ingest" / "src" / "alice_ingest" / "texts.py").read_text()
        names = ("WITHHELD", "NOT_MADE")
        withheld, not_made = (re.search(rf'^{name} = "(.*)"$', text, re.MULTILINE)[1] for name in names)
        ttl = "requested-ttl-and-master-job-not-kept"
        cpu = "cpu-time-of-an-earlier-job-at-four-sites"
        cases = {
            ("status-lacking-on-22-december", "job_info"): ([{"status": None}], [{"status": "DONE"}]),
            (ttl, "trace"): (
                [{"requestedttl": -1, "masterjobid": 5}, {"requestedttl": 100, "masterjobid": -1}],
                [{"requestedttl": 100, "masterjobid": 5}]),
            ("site-of-the-first-run", "job_info"): (
                [{"trace_read_at": None}, {"trace_read_at": "2026-12-27 10:07:22+00"}],
                [{"trace_read_at": "2026-12-27 10:07:24+00"}]),
            ("peaks-of-memory-and-disk-from-28-december", "trace_usage"): (
                [{"rss_max_mb": None}], [{"rss_max_mb": [1.0]}]),
            ("queue-columns-from-28-december", "job_info"): ([{"resubmissions": None}], [{"resubmissions": 0}]),
            ("end-of-killed-jobs-estimated", "trace"): (
                [{"savingtimestamp": 0}, {"savingtimestamp": 5, "laststatuschangetimestamp": 1, "finaltimestamp": 2}],
                [{"savingtimestamp": 5, "laststatuschangetimestamp": 3, "finaltimestamp": 2}]),
            (cpu, "trace"): ([{"site": "ALICE::ORNL::ORNL"}], [{"site": "ALICE::CERN::CERN"}]),
            (cpu, "trace_usage"): (
                [{"cpu_seconds": [5_000.0, 6_000.0], "core_seconds": [10.0, 600.0]}],
                [{"cpu_seconds": [5.0, 600.0], "core_seconds": [10.0, 600.0]},
                 {"cpu_seconds": [], "core_seconds": []}]),
            ("texts-not-kept", "trace_text"): (
                [{"text": withheld + "a pass"}, {"text": not_made}], [{"text": "a job's own text"}, {"text": ""}]),
            ("hosts-at-ral-have-a-longer-name", "trace"): ([{"site": RAL}], [{"site": "ALICE::CERN::CERN"}]),
        }  # fmt: skip
        for (fault, table), (matching, others) in cases.items():
            with self.subTest(fault, table=table):
                self.con.execute(f"DELETE FROM lake.alice.{table}")
                for job_id, row in enumerate([*matching, *others], 1):
                    self.add(table, job_id=job_id, **row)
                self.assertEqual(self.found(fault, table), list(range(1, len(matching) + 1)))

    def test_the_history_of_killed_jobs(self):
        for job_id, status in ((1, "KILLED"), (2, "DONE")):
            self.add("job_info", job_id=job_id, status=status)
            self.add("job_status_changes", job_id=job_id, status="RUNNING")
        self.assertEqual(self.found("killed-is-not-in-the-history"), [1])

    def test_killed_after_its_end(self):
        """An ending with no run after it: how that run ended, whatever the queue says since."""
        cases = {  # job_id: (status in job_info, its history in order, found)
            1: ("KILLED", ["STARTED", "RUNNING", "ERROR_E"], True),
            2: ("KILLED", ["STARTED", "SAVING", "DONE"], True),
            3: ("KILLED", ["RUNNING", "EXPIRED"], True),
            4: ("KILLED", ["RUNNING", "ERROR_SV", "WAITING"], True),  # put back, and killed before it ran again
            5: ("KILLED", ["RUNNING", "ERROR_E", "STARTED", "RUNNING"], False),  # killed while it ran again
            6: ("KILLED", ["STARTED", "RUNNING"], False),
            7: ("KILLED", ["RUNNING", "ZOMBIE"], False),  # its agent was lost: not an end of its own
            8: ("KILLED", ["WAITING"], False),
            9: ("KILLED", [], False),  # from before the history
            10: ("DONE", ["RUNNING", "DONE"], False),
        }
        for job_id, (status, history, _) in cases.items():
            self.add("job_info", job_id=job_id, status=status)
            for hour, state in enumerate(history):
                self.add("job_status_changes", job_id=job_id, status=state, status_time=f"2026-12-29 0{hour}:00:00+00")
        # The same moment for the run's last state and its end: it has ended.
        self.add("job_info", job_id=11, status="KILLED")
        for state in ("SAVING", "DONE"):
            self.add("job_status_changes", job_id=11, status=state, status_time="2026-12-29 00:00:00+00")
        # Before the history began: a trace is of a run that ended, as a job killed while it ran got none then.
        before_the_history = {  # job_id: (status, its day, has a trace, found)
            12: ("KILLED", "2026-12-23", True, True),
            13: ("KILLED", "2026-12-23", False, False),
            14: ("KILLED", "2026-12-29", True, False),  # by then the history says how a run ended
            15: ("DONE", "2026-12-23", True, False),
        }
        for job_id, (status, day, trace, _) in before_the_history.items():
            self.add("job_info", job_id=job_id, status=status, last_update=f"{day} 12:00:00", trace_set=trace)
        expected = [job_id for job_id, (_, _, found) in cases.items() if found] + [11, 12]
        self.assertEqual(self.found("killed-after-its-end"), expected)

    def test_the_cure_of_the_hosts_at_ral(self):
        cure = self.faults["hosts-at-ral-have-a-longer-name"]["cure"]["trace"]["host"]
        self.add("trace", job_id=1, site=RAL, host="slot1-batch-lcg2000.example")
        self.add("trace", job_id=2, site="ALICE::CERN::LCG", host="node-7.example")
        self.add("trace", job_id=3, site=None, host="node-8.example")
        answer = self.con.execute(f"SELECT {cure} FROM lake.alice.trace ORDER BY job_id").fetchall()
        self.assertEqual([host for (host,) in answer], ["lcg2000.example", "node-7.example", "node-8.example"])


if __name__ == "__main__":
    unittest.main()
