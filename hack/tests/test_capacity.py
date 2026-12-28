"""hack/capacity.py: the arithmetic, and that the document shows what it computes."""

import importlib.util
import re
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("capacity", ROOT / "hack/capacity.py")
capacity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(capacity)
MODEL = yaml.safe_load((ROOT / "docs/capacity/model.yaml").read_text())
LIMIT = capacity.limits()


def forecast(ingest=True, limit=LIMIT, model=MODEL, **options):
    return capacity.forecast(model, limit, capacity.load(model, capacity.options(**options)), ingest)


class Capacity(unittest.TestCase):
    def test_by_hand(self):
        """One table of 1 MB a second, nothing else."""
        model = {**MODEL, "jobs_per_s": {"now": 1000}, "tables": {"mon_jdls": {"bytes": 1000}}, "updates_per_job": 0,
                 "dropped_tables": {}, "by_the_clock_gb_per_year": 0}
        limit = {"disk": 1000, "wal": 136, "max_wal": 4, "slot": 20, "connections": 100, "retention_days": 5, "backup_days": 7, "stop_below": 15, "nightly_hours": 6, "old_version_days": 28}
        f = forecast(limit=limit, model=model)
        self.assertAlmostEqual(f["per_day"], 86.4)
        self.assertAlmostEqual(f["wal"], 86.4 * MODEL["wal_bytes_per_new_byte"])
        self.assertAlmostEqual(f["days_without_ingest"], 10)
        self.assertAlmostEqual(f["days_after_ingest_fails"], 10 - 5 * MODEL["table_bloat"])
        # The guard's mark is what lies between giving the backups up and a full disk.
        self.assertAlmostEqual(f["hours_until_backups_are_given_up"] + f["hours_left_then"], 24 * f["days_after_s3_refuses_backups"])

    def test_the_day_it_was_measured_on(self):
        """27 December 13:45 to 28 December 12:38 UTC: 7.9 jobs a second, without trace_text and mostly without the peaks."""
        f = forecast(jobs=7.9, without=["trace_text"])
        self.assertAlmostEqual(f["wal"], 11.0, delta=0.5)  # GB a day, cnpg_collector_wal_bytes
        self.assertAlmostEqual(f["cpus"] / MODEL["peak_over_average"], 0.11, delta=0.01)
        self.assertAlmostEqual(f["questions"], 16.8, delta=0.2)

    def test_more_data_never_looks_better(self):
        steps = [forecast(v1x=n) for n in (1, 2, 3, 5, 8)]
        for less, more in zip(steps, steps[1:]):
            for worse_up in ("per_day", "tables", "wal", "backups", "backup_objects", "volume", "changes_peak", "lake_per_year"):
                self.assertGreater(more[worse_up], less[worse_up], worse_up)
            self.assertLessEqual(more["days_after_ingest_fails"], less["days_after_ingest_fails"])

    def test_fewer_days_give_room_and_change_nothing_that_comes_in(self):
        ten, seven = forecast(limit=capacity.limits(10)), forecast(limit=capacity.limits(7))
        self.assertAlmostEqual(ten["tables"] - seven["tables"], 3 * ten["per_day"] * MODEL["table_bloat"])
        self.assertGreater(seven["days_after_ingest_fails"], ten["days_after_ingest_fails"])
        self.assertLess(seven["volume"], ten["volume"])
        for same in ("per_day", "wal", "room", "lake_per_year", "nightly_hours"):
            self.assertEqual(ten[same], seven[same], same)

    def test_a_new_field_and_a_new_table_count(self):
        base = forecast()
        field = forecast(add_field=[("mon_jdls", 400.0)])
        self.assertAlmostEqual(field["per_day"] - base["per_day"], MODEL["jobs_per_s"]["now"] * 400 * 86400 / 1e9)
        table = forecast(add_table=[capacity.table("samples=50,120")])
        self.assertAlmostEqual(table["per_day"] - base["per_day"], 50 * 120 * 86400 / 1e9)
        # Rows that are only added cost their bytes, not a change of a row that is there.
        self.assertAlmostEqual(table["wal"] - base["wal"], 50 * 120 * MODEL["wal_bytes_per_new_byte"] * 86400 / 1e9)
        changed = forecast(add_table=[capacity.table("samples=50,120,30")])
        self.assertAlmostEqual(changed["wal"] - table["wal"], 30 * MODEL["wal_bytes_per_update"] * 86400 / 1e9)

    def test_a_table_less(self):
        text = MODEL["tables"]["trace_text"]
        less = forecast()["per_day"] - forecast(without=["trace_text"])["per_day"]
        self.assertAlmostEqual(less, MODEL["jobs_per_s"]["now"] * text["bytes"] * 86400 / 1e9)
        with self.assertRaises(SystemExit):
            forecast(without=["no_such_table"])

    def test_what_is_packed_already_counts_whole_in_the_backups(self):
        loose = {**MODEL, "tables": {**MODEL["tables"], "trace_text": {**MODEL["tables"]["trace_text"], "packed": False}}}
        a_day, days = MODEL["jobs_per_s"]["now"] * MODEL["tables"]["trace_text"]["bytes"] * 86400 / 1e9, LIMIT["retention_days"]
        more = a_day * days * (1 - MODEL["table_bloat"] * MODEL["base_backup_ratio"])
        self.assertAlmostEqual(forecast()["base"] - forecast(model=loose)["base"], more)
        self.assertGreater(forecast()["logged"], forecast(model=loose)["logged"])

    def test_a_table_takes_its_own_bytes_in_the_lake_where_they_are_given(self):
        """trace_usage is numbers that pack poorly: the share of the other tables would be far too little."""
        own = MODEL["tables"]["trace_usage"]
        shared = {**MODEL, "tables": {**MODEL["tables"], "trace_usage": {k: v for k, v in own.items() if k != "lake_bytes"}}}
        more = MODEL["jobs_per_s"]["now"] * (own["lake_bytes"] - own["bytes"] * MODEL["lake_bytes_per_db_byte"])
        self.assertAlmostEqual(forecast()["lake_per_year"] - forecast(model=shared)["lake_per_year"], more * 86400 * 365 / 1e9)

    def test_what_landing_drops_and_the_lake_keeps_grows_the_lake(self):
        one = MODEL["dropped_tables"]["job_status_changes"]
        without = {**MODEL, "dropped_tables": {"job_status_changes": {k: v for k, v in one.items() if k != "lake_bytes"}}}
        more = MODEL["jobs_per_s"]["now"] * one["rows_per_job"] * one["lake_bytes"] * 86400 * 365 / 1e9
        self.assertAlmostEqual(forecast()["lake_per_year"] - forecast(model=without)["lake_per_year"], more)

    def of_a_job(self):
        """{table: (bytes a job adds to the lake, the days of them a night writes anew)}."""
        ratio = MODEL["lake_bytes_per_db_byte"]
        found = {n: (t.get("lake_bytes", t["bytes"] * ratio), t["rewritten_days"]) for n, t in MODEL["tables"].items()}
        kept = {n: t for n, t in MODEL["dropped_tables"].items() if "lake_bytes" in t}
        return found | {n: (t["lake_bytes"] * t["rows_per_job"], t["rewritten_days"]) for n, t in kept.items()}

    def test_a_year_grows_the_lake_by_its_new_rows_and_no_factor(self):
        """Old versions are removed after some days, whatever the year brings."""
        new = MODEL["jobs_per_s"]["now"] * sum(size for size, _ in self.of_a_job().values())
        self.assertAlmostEqual(forecast()["lake_per_year"], new * 86400 * 365 / 1e9)

    def test_old_versions_are_what_the_nights_write_anew_for_as_long_as_they_are_held(self):
        a_night = MODEL["jobs_per_s"]["now"] * sum(size * days for size, days in self.of_a_job().values()) * 86400 / 1e9
        self.assertAlmostEqual(forecast()["lake_old_versions"], a_night * LIMIT["old_version_days"])
        self.assertGreater(forecast(v1x=5)["lake_old_versions"], forecast(v1x=1)["lake_old_versions"])

    def test_a_longer_row_is_longer_in_the_lake_too(self):
        base, more = forecast(), forecast(add_field=[("mon_jdls", 400.0)])
        for worse_up in ("lake_per_year", "lake_old_versions"):
            self.assertGreater(more[worse_up], base[worse_up], worse_up)

    def test_the_days_a_replaced_file_is_held_go_by_the_maintenance_and_the_bucket(self):
        """7 days before the maintenance may take a snapshot's files, up to 7 until its Sunday, then the bucket's."""
        script = (ROOT / "hack/lake-versioning.sh").read_text()
        kept = int(re.search(r"^OLD_VERSION_DAYS=(\d+)$", script, re.M).group(1))
        threshold = re.search(r'^DEFAULT_TRINO_MAINTENANCE_RETENTION_THRESHOLD = "(\d+)d"$',
                              (ROOT / "ingest/src/alice_ingest/maintenance.py").read_text(), re.M).group(1)
        self.assertEqual(LIMIT["old_version_days"], int(threshold) + 7 + kept)

    def test_the_old_versions_take_from_what_is_free_for_the_years(self):
        f = forecast()
        free = MODEL["limits"]["s3_gb"] - f["backups"] - f["lake_old_versions"]
        self.assertAlmostEqual(f["years_of_s3"], free / f["lake_per_year"])

    def test_a_table_that_drops_its_days_takes_space_but_no_night(self):
        """About 48 rows a second for 14 days: some 10 GB for good."""
        none, with_it = forecast(model={**MODEL, "dropped_tables": {}}), forecast()
        one = MODEL["dropped_tables"]["job_status_changes"]
        self.assertAlmostEqual(none["room"] - with_it["room"], MODEL["jobs_per_s"]["now"] * one["rows_per_job"] * one["bytes"] * one["days"] * 86400 / 1e9)
        self.assertGreater(with_it["wal"], none["wal"])
        for same in ("per_day", "tables", "nightly_hours"):  # not the lake: it keeps what `lake_bytes` says
            self.assertEqual(with_it[same], none[same], same)

    def test_a_new_table_takes_time_at_night(self):
        table = forecast(add_table=[capacity.table("samples=500,150")])
        self.assertGreater(table["nightly_hours"], forecast()["nightly_hours"] + 0.3)

    def test_questions_to_cern(self):
        """Peaks above the ceiling wait, an average close to it never catches up."""
        def said(**options):
            return next(state for state, what, *_ in capacity.report(forecast(**options), MODEL, LIMIT) if what == "questions to CERN")
        self.assertEqual([said(), said(v1x=5), said(jobs=50)], ["ok", "tight", "FULL"])

    def test_the_document_shows_what_the_model_says(self):
        """So that new measurements cannot leave the README behind: `hack/capacity.py table`."""
        text = (ROOT / "docs/capacity/README.md").read_text()
        for row in capacity.forecast_table():
            self.assertIn(row, text)
        self.assertIn(f"full after about {forecast(ingest=False)['days_without_ingest']:.0f} days", text)

    def test_the_plan_for_the_disk_is_what_the_model_says(self):
        """`docs/capacity/README.md`, "`landing`'s disk: the plan": up to how many jobs a second each number of days fits."""
        text = (ROOT / "docs/capacity/README.md").read_text()
        for days in capacity.PLANNED_DAYS:
            limit, most = capacity.limits(days), {}
            for share in (1.0, 0.75):  # of the room, in tenths of a job a second
                most[share] = next(n for n in range(1, 1000) if (f := forecast(limit=limit, jobs=(n + 1) / 10))["tables"] > share * f["room"]) / 10
            self.assertIn(f"| {days} | {most[1.0]:.1f}", text)
            self.assertRegex(text, rf"\| {days} \| {most[1.0]:.1f}[^|]*\| {most[0.75]:.1f} \|")


if __name__ == "__main__":
    unittest.main()
