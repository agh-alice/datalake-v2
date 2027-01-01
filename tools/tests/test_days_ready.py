"""`docs/data/days_ready.sql`, the view that says which day is ready, run as it is written over made-up rows of the
logbook and of `site_sonar`, in DuckDB with the two catalogues attached in memory. What DuckDB lacks of Trino's is
given to it as macros: the engine is fitted to the SQL, not the SQL to the engine. Trino itself is asked by hand.

Run with: python -m unittest discover -s tools/tests
CI sets REQUIRE_DUCKDB=1: a test that would be skipped there fails instead.
"""

from __future__ import annotations

import json
import os
import re
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ingest" / "src"))
from alice_ingest import runs  # noqa: E402  (the standard library only)

try:
    import duckdb
except ImportError:
    duckdb = None
if os.environ.get("REQUIRE_DUCKDB") and duckdb is None:
    raise ImportError("REQUIRE_DUCKDB is set, and duckdb cannot be imported")

SQL = (ROOT / "docs" / "data" / "days_ready.sql").read_text()
NIGHTLY = ("job_info", "job_status_changes", "mon_jdls_parsed", "trace", "trace_usage", "trace_text")
# Every day of these tests is over, whenever they are run: the view has no day after today.
D = date(2026, 12, 27)


def limit_of_the_check(judged: int) -> int:
    """descriptions.py, read as text: the module cannot be imported without the ingest's packages."""
    text = (ROOT / "ingest" / "src" / "alice_ingest" / "descriptions.py").read_text()
    names = ("RED_SHARE", "RED_AT_LEAST")
    share, at_least = (re.search(rf"^{name} = ([\d_.]+)$", text, re.MULTILINE)[1] for name in names)
    return int(max(int(at_least), float(share) * judged))


def clean(**changes) -> dict:
    """The numbers of a check that found all there; `changes`: {table: {name: number}}, None: not asked."""
    numbers = {
        "job_info": {"asked": 900, "missing": 0, "older_in_lake": 0, "done": 50, "done_without_a_row": 0},
        "trace": {"asked": 800, "missing": 0},
        "mon_jdls_parsed": {"asked": 800, "missing": 0, "judged": 5000, "unreadable": 0, "empty": 0},
        "trace_usage": {"asked": 700, "missing": 0},
        "trace_text": {"asked": 700, "missing": 0},
        "job_status_changes": {"rows_landing": 9000, "rows_lake": 9000, "days_lacking": 0},
    }
    for table, found in changes.items():
        if found is None:
            del numbers[table]
        else:
            numbers[table] = numbers[table] | found
    return numbers


def at(text: str) -> datetime:
    return datetime.fromisoformat(text)


@unittest.skipIf(duckdb is None, "duckdb is not installed")
class View(unittest.TestCase):
    def setUp(self):
        self.con = con = duckdb.connect()
        # Not UTC, whatever the machine's is: a day the SQL forgets to take in UTC would shift.
        con.execute("SET TimeZone = 'Pacific/Auckland'")
        con.execute("ATTACH ':memory:' AS lake")
        con.execute("CREATE SCHEMA lake.contract")
        con.execute("CREATE SCHEMA lake.alice")
        con.execute("CREATE TABLE lake.alice.site_sonar (source_file BIGINT)")
        con.execute("ATTACH ':memory:' AS landing")
        con.execute("CREATE SCHEMA landing.public")
        con.execute(
            "CREATE TABLE landing.public.pipeline_runs (run VARCHAR, step VARCHAR, outcome VARCHAR, "
            "started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ, numbers JSON)"
        )
        con.execute("CREATE MACRO json_extract_scalar(j, p) AS json_extract_string(j, p)")
        con.execute("CREATE MACRO from_unixtime(seconds) AS to_timestamp(seconds)")
        con.execute(
            "CREATE MACRO sequence(a, b) AS "
            "list_transform(generate_series(a, b, INTERVAL 1 DAY), lambda t: CAST(t AS DATE))"
        )
        con.execute(SQL)

    def step(self, run, step, started, numbers=None, outcome="ok", minutes=5):
        """One row of the logbook. `outcome` None: the step was killed, and its row stays open."""
        ended = None if outcome is None else f"{started + timedelta(minutes=minutes)}+00"
        self.con.execute(
            "INSERT INTO landing.public.pipeline_runs VALUES (?, ?, ?, ?, ?, ?)",
            [run, step, outcome, f"{started}+00", ended, json.dumps(numbers or {})],
        )

    def night(self, run, began, numbers=None):
        """A whole run: the load, and 30 minutes later the check."""
        self.step(run, "run-nightly", at(began))
        self.step(run, "check-freshness", at(began) + timedelta(minutes=30), clean() if numbers is None else numbers)

    def sonar(self, run, started, outcome="ok"):
        self.step(run, "run-sitesonar", at(started), outcome=outcome)

    def sonar_file(self, made, hosts=2):
        """The rows of a file of CERN's in the lake, a host each; `made`: when CERN made it (UTC)."""
        seconds = int(at(made).replace(tzinfo=timezone.utc).timestamp())
        self.con.execute("INSERT INTO lake.alice.site_sonar SELECT ? FROM range(?)", [seconds, hosts])

    def rows(self, day) -> dict:
        """{table: its row of the day, by column}"""
        # Times with a zone would need pytz in Python; as UTC's wall clock they do not.
        utc = "checked_at AT TIME ZONE 'UTC' AS checked_at"
        answer = self.con.execute(f"SELECT * REPLACE ({utc}) FROM lake.contract.days_ready WHERE day = ?", [day])
        names = [column[0] for column in answer.description]
        return {row[1]: dict(zip(names, row)) for row in answer.fetchall()}

    def ready(self, day, tables=NIGHTLY) -> dict:
        found = self.rows(day)
        return {table: found[table]["ready"] for table in tables}

    def all_of(self, value) -> dict:
        return dict.fromkeys(NIGHTLY, value)


class Nights(View):
    def test_the_next_night_speaks_for_jobs_and_history_and_the_one_after_for_the_rest(self):
        self.night("n28", "2026-12-28 02:00")
        expected = self.all_of(None) | {"job_info": True, "job_status_changes": True}
        self.assertEqual(self.ready(D), expected)
        self.night("n29", "2026-12-29 02:00")
        self.assertEqual(self.ready(D), self.all_of(True))
        rows = self.rows(D)
        self.assertEqual((rows["job_info"]["run"], rows["trace"]["run"]), ("n28", "n29"))
        # When the check ended: 02:30 and five minutes.
        self.assertEqual(rows["job_info"]["checked_at"], at("2026-12-28 02:35"))
        self.assertIsNone(rows["job_info"]["missing"])

    def test_a_night_whose_load_failed_gives_no_sign_and_the_next_brings_both_days(self):
        self.step("n28", "run-nightly", at("2026-12-28 02:00"), outcome="failed")
        self.assertEqual(self.ready(D), self.all_of(None))
        self.night("n29", "2026-12-29 09:00")  # late, too
        two = ["job_info", "job_status_changes"]
        self.assertEqual(self.ready(D, two), dict.fromkeys(two, True))
        self.assertTrue(self.rows(D + timedelta(days=1))["job_info"]["ready"])

    def test_a_half_night_stops_the_table_that_failed_and_a_ready_day_stays_ready(self):
        self.night("n29", "2026-12-29 02:00", clean(trace_text={"missing": 3}))
        self.assertEqual(self.ready(D), self.all_of(True) | {"trace_text": False})
        row = self.rows(D)["trace_text"]
        self.assertEqual((row["run"], row["missing"]), ("n29", "missing=3"))

        self.night("n30", "2026-12-30 02:00")
        row = self.rows(D)["trace_text"]
        self.assertEqual((row["ready"], row["run"], row["missing"]), (True, "n30", None))

        self.night("n31", "2026-12-31 02:00", clean(job_info={"missing": 5}))
        self.assertTrue(self.rows(D)["job_info"]["ready"])
        self.assertTrue(self.rows(date(2026, 12, 29))["job_info"]["ready"])  # the 30th's night had found all there
        row = self.rows(date(2026, 12, 30))["job_info"]
        self.assertEqual((row["ready"], row["run"], row["missing"]), (False, "n31", "missing=5"))

    def test_older_rows_and_days_of_the_history_that_lack_are_not_ready_either(self):
        self.night("n29", "2026-12-29 02:00",
                   clean(job_info={"older_in_lake": 2}, job_status_changes={"days_lacking": 1}))
        rows = self.rows(D)
        self.assertEqual((rows["job_info"]["ready"], rows["job_info"]["missing"]), (False, "older_in_lake=2"))
        self.assertEqual((rows["job_status_changes"]["ready"], rows["job_status_changes"]["missing"]),
                         (False, "days_lacking=1"))

    def test_a_killed_check_says_nothing(self):
        self.step("n29", "run-nightly", at("2026-12-29 02:00"))
        self.step("n29", "check-freshness", at("2026-12-29 02:30"), outcome=None)
        self.assertEqual(self.ready(D), self.all_of(None))

    def test_a_killed_load_with_a_good_second_try_counts(self):
        self.step("n29", "run-nightly", at("2026-12-29 02:00"), outcome=None)
        self.night("n29", "2026-12-29 02:10")
        self.assertEqual(self.ready(D), self.all_of(True))

    def test_what_the_check_could_not_ask_is_unknown(self):
        # Trino or landing away: the numbers of the tables are not there. The descriptions' own question can still
        # answer, and says nothing of what landing has.
        self.night("n29", "2026-12-29 02:00",
                   clean(job_info=None, trace=None, trace_usage=None, job_status_changes=None,
                         mon_jdls_parsed=None) | {"mon_jdls_parsed": {"judged": 5000, "unreadable": 0, "empty": 0}})
        self.assertEqual(self.ready(D), self.all_of(None) | {"trace_text": True})

    def test_nothing_asked_is_unknown(self):
        self.night("n29", "2026-12-29 02:00", clean(trace_text={"asked": 0}, job_status_changes={"rows_landing": 0}))
        self.assertEqual(self.ready(D), self.all_of(True) | {"trace_text": None, "job_status_changes": None})

    def test_descriptions_without_the_checks_look_at_them_are_unknown(self):
        self.night("n29", "2026-12-29 02:00",
                   clean(mon_jdls_parsed=None) | {"mon_jdls_parsed": {"asked": 800, "missing": 0}})
        self.assertIsNone(self.rows(D)["mon_jdls_parsed"]["ready"])

    def test_by_hand_a_whole_run_counts_and_the_check_alone_does_not(self):
        self.step("try-ingest-101112", "check-freshness", at("2026-12-29 10:11"), clean())
        self.assertEqual(self.ready(D), self.all_of(None))
        self.night("ingest-nightly-hand-abcde", "2026-12-29 12:31")
        self.assertEqual(self.ready(D), self.all_of(True))

    def test_a_check_alone_of_a_pod_named_as_an_earlier_one_is_no_night(self):
        # hack/try-ingest.sh names its pods by the time of day only.
        self.step("try-ingest-101112", "run-nightly", at("2026-12-27 10:11"))
        self.step("try-ingest-101112", "check-freshness", at("2026-12-29 10:11"), clean())
        # Paired with the old load it would vouch for the days before it.
        self.assertEqual(self.ready(D - timedelta(days=1)), self.all_of(None))

    def test_a_night_counts_from_its_first_step(self):
        # The check asks about what was quiet 15 minutes before the load began, however late it runs.
        for run, began in (("before", "2026-12-27 23:50"), ("too-early", "2026-12-28 00:14")):
            self.step(run, "run-nightly", at(began))
            self.step(run, "check-freshness", at("2026-12-28 03:00"), clean())
        self.assertIsNone(self.rows(D)["job_info"]["ready"])
        self.night("early-enough", "2026-12-28 00:15")
        self.assertEqual(self.rows(D)["job_info"]["run"], "early-enough")

    def test_descriptions_within_the_checks_limit_are_ready(self):
        for judged in (100, 5000):
            limit = limit_of_the_check(judged)
            for number in ("unreadable", "empty"):
                for found, ready in ((limit, True), (limit + 1, False)):
                    with self.subTest(judged=judged, number=number, found=found):
                        self.con.execute("DELETE FROM landing.public.pipeline_runs")
                        self.night("n29", "2026-12-29 02:00",
                                   clean(mon_jdls_parsed={"judged": judged, number: found}))
                        row = self.rows(D)["mon_jdls_parsed"]
                        self.assertEqual((row["ready"], row["missing"]),
                                         (ready, None if ready else f"{number}={found}"))

    def test_the_history_is_not_spoken_for_once_landing_has_dropped_the_day(self):
        # Rows of a night after today's date: the view does not care when a check was.
        self.night("n10", "2027-01-10 02:00")
        self.assertTrue(self.rows(D)["job_status_changes"]["ready"])
        self.con.execute("DELETE FROM landing.public.pipeline_runs")
        self.night("n11", "2027-01-11 02:00")
        self.assertEqual(self.ready(D), self.all_of(True) | {"job_status_changes": None})

    def test_jobs_done_that_we_lack_are_of_the_day_the_night_counted(self):
        self.night("n28", "2026-12-28 02:00", clean(job_info={"done_without_a_row": 7}))
        self.night("n29", "2026-12-29 02:00", clean(job_info={"done_without_a_row": 3}))
        rows = self.rows(D)
        self.assertEqual(rows["job_info"]["done_without_a_row"], 7)
        self.assertTrue(rows["job_info"]["ready"])  # a number beside it, no verdict
        self.assertIsNone(rows["trace"]["done_without_a_row"])
        self.assertEqual(self.rows(date(2026, 12, 28))["job_info"]["done_without_a_row"], 3)
        self.assertIsNone(self.rows(date(2026, 12, 29))["job_info"]["done_without_a_row"])


class SiteSonar(View):
    def site(self, day):
        row = self.rows(day)["site_sonar"]
        return row["ready"], row["missing"]

    def test_a_day_is_ready_when_the_table_has_its_file(self):
        self.sonar_file("2026-12-27 21:59")
        row = self.rows(D)["site_sonar"]
        self.assertEqual((row["ready"], row["run"], row["checked_at"], row["missing"]), (True, None, None, None))
        self.assertEqual(self.site(D - timedelta(days=1)), (None, None))

    def test_the_day_of_a_file_is_the_utc_day_it_was_made(self):
        self.sonar_file("2026-12-27 00:00")
        self.sonar_file("2026-12-28 23:59:59")
        self.assertEqual([self.site(date(2026, 12, n))[0] for n in (26, 27, 28, 29)], [None, True, True, None])

    def test_a_day_without_a_file_stops_none_of_the_days_after_it(self):
        self.sonar_file("2026-12-26 21:59")
        self.sonar_file("2026-12-28 21:59")
        self.sonar("s28", "2026-12-28 23:30")
        self.assertEqual(self.site(D - timedelta(days=1)), (True, None))
        self.assertEqual(self.site(D), (None, "no file"))
        self.assertEqual(self.site(D + timedelta(days=1)), (True, None))

    def test_no_file_is_said_once_it_was_due_and_a_run_since_ended_ok(self):
        self.sonar("early", "2026-12-27 22:59")
        self.sonar("failed", "2026-12-27 23:30", outcome="failed")
        self.sonar("killed", "2026-12-28 23:30", outcome=None)
        self.assertEqual(self.site(D), (None, None))
        self.sonar("s29", "2026-12-29 23:30")
        self.assertEqual(self.site(D), (None, "no file"))
        self.assertEqual(self.site(D + timedelta(days=2)), (None, "no file"))
        self.assertEqual(self.site(D + timedelta(days=3)), (None, None))


class Form(View):
    def test_a_row_for_each_day_since_the_25th_and_each_table(self):
        self.sonar_file("2026-12-27 21:59", hosts=3)  # a row a host: the day still has one row here
        found = self.con.execute(
            "SELECT count(*), count(DISTINCT (day, table_name)), count(DISTINCT day), min(day), count(ready) "
            "FROM lake.contract.days_ready"
        ).fetchone()
        rows, distinct, days, first, said = found
        self.assertEqual((rows, distinct, first, said), (7 * days, 7 * days, date(2026, 12, 25), 1))
        self.assertGreaterEqual(days, 7)
        self.assertEqual(sorted(self.rows(D)), sorted((*NIGHTLY, "site_sonar")))

    def test_the_numbers_it_reads_are_numbers_of_the_logbook(self):
        read = set(re.findall(r"'\$\.(?:[a-z_]+\.)?([a-z_]+)'", SQL))
        self.assertIn("done_without_a_row", read)
        self.assertEqual(read - runs.NAMES, set())


if __name__ == "__main__":
    unittest.main()
