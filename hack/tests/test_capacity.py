"""hack/capacity.py: the arithmetic, and that the document shows what it computes."""

import argparse
import importlib.util
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("capacity", ROOT / "hack/capacity.py")
capacity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(capacity)
MODEL = yaml.safe_load((ROOT / "docs/capacity/model.yaml").read_text())
LIMIT = capacity.limits()


def forecast(ingest=True, **options):
    args = argparse.Namespace(**{"v1x": None, "today": None, "add_field": [], "add_table": [], "all_details": False, **options})
    return capacity.forecast(MODEL, LIMIT, capacity.load(MODEL, args), ingest)


class Capacity(unittest.TestCase):
    def test_by_hand(self):
        """One table of 1 MB a second, no events."""
        model = {**MODEL, "tables": {"mon_jdls": {"now": 1000, "v1": 1, "bytes": 1000}}, "events_per_s": {"now": 0, "v1": 0},
                 "monalisa_gb": {"now": 0, "v1": 0}}
        limit = {"disk": 1000, "wal": 136, "max_wal": 4, "slot": 20, "connections": 100, "retention_days": 5, "backup_days": 7, "stop_below": 15, "nightly_hours": 6}
        f = capacity.forecast(model, limit, {"tables": {"mon_jdls": [1000, 1000.0], "job_info": [0, 0.0]}, "events": 0, "monalisa": 0}, True)
        self.assertAlmostEqual(f["per_day"], 86.4)
        self.assertAlmostEqual(f["days_without_ingest"], 10)
        self.assertAlmostEqual(f["days_after_ingest_fails"], 10 - 5 * MODEL["table_bloat"])
        # The guard's mark is what lies between giving the backups up and a full disk.
        self.assertAlmostEqual(f["hours_until_backups_are_given_up"] + f["hours_left_then"], 24 * f["days_after_s3_refuses_backups"])

    def test_more_data_never_looks_better(self):
        steps = [forecast(v1x=n) for n in (1, 2, 3, 5, 8)]
        for less, more in zip(steps, steps[1:]):
            for worse_up in ("per_day", "tables", "wal", "backups", "backup_objects", "connections", "lake_per_year"):
                self.assertGreaterEqual(more[worse_up], less[worse_up], worse_up)
            self.assertLessEqual(more["days_after_ingest_fails"], less["days_after_ingest_fails"])

    def test_a_new_field_and_a_new_table_count(self):
        base = forecast()
        field = forecast(add_field=[("mon_jdls", 400.0)])
        rate = MODEL["tables"]["mon_jdls"]["now"]
        self.assertAlmostEqual(field["per_day"] - base["per_day"], rate * 400 * 86400 / 1e9)
        table = forecast(add_table=[capacity.table("samples=50,120")])
        self.assertAlmostEqual(table["per_day"] - base["per_day"], 50 * 120 * 86400 / 1e9)
        self.assertGreater(table["wal"], base["wal"])

    def test_a_table_takes_its_own_bytes_in_the_lake_where_they_are_given(self):
        """trace_usage is numbers that pack poorly: the share of the other tables would be far too little."""
        own = MODEL["tables"]["trace_usage"]
        shared = {**MODEL, "tables": {**MODEL["tables"], "trace_usage": {k: v for k, v in own.items() if k != "lake_bytes"}}}
        today = argparse.Namespace(v1x=None, today=None, add_field=[], add_table=[], all_details=False)
        a_year = lambda model: capacity.forecast(model, LIMIT, capacity.load(model, today), True)["lake_per_year"]  # noqa: E731
        more = own["now"] * (own["lake_bytes"] - own["bytes"] * MODEL["lake_bytes_per_db_byte"])
        self.assertAlmostEqual(a_year(MODEL) - a_year(shared), more * MODEL["lake_overhead"] * 86400 * 365 / 1e9)

    def test_what_landing_drops_and_the_lake_keeps_grows_the_lake(self):
        one = MODEL["dropped_tables"]["job_status_changes"]
        without = {**MODEL, "dropped_tables": {"job_status_changes": {k: v for k, v in one.items() if k != "lake_bytes"}}}
        today = argparse.Namespace(v1x=None, today=None, add_field=[], add_table=[], all_details=False)
        a_year = lambda model: capacity.forecast(model, LIMIT, capacity.load(model, today), True)["lake_per_year"]  # noqa: E731
        more = one["now"] * one["lake_bytes"] * MODEL["lake_overhead"] * 86400 * 365 / 1e9
        self.assertAlmostEqual(a_year(MODEL) - a_year(without), more)

    def test_a_table_that_drops_its_days_takes_space_but_no_night(self):
        """About 43 rows a second for 14 days: some 10 GB for good."""
        none = capacity.forecast({**MODEL, "dropped_tables": {}}, LIMIT, capacity.load({**MODEL, "dropped_tables": {}}, argparse.Namespace(
            v1x=None, today=None, add_field=[], add_table=[], all_details=False)), True)
        with_it = forecast()
        one = MODEL["dropped_tables"]["job_status_changes"]
        self.assertAlmostEqual(none["room"] - with_it["room"], one["now"] * one["bytes"] * one["days"] * 86400 / 1e9)
        self.assertGreater(with_it["wal"], none["wal"])
        for same in ("per_day", "tables", "nightly_hours"):  # not the lake: it keeps what `lake_bytes` says
            self.assertEqual(with_it[same], none[same], same)

    def test_a_new_table_takes_time_at_night(self):
        table = forecast(add_table=[capacity.table("samples=500,150")])
        self.assertGreater(table["nightly_hours"], forecast()["nightly_hours"] + 0.3)

    def test_questions_to_cern(self):
        """Peaks above the ceiling wait, an average close to it never catches up."""
        def said(**options):
            f = forecast(all_details=True, **options)
            return next(state for state, what, *_ in capacity.report(f, MODEL, LIMIT) if what == "questions to CERN")
        self.assertEqual([said(), said(v1x=5), said(today=5)], ["ok", "tight", "FULL"])

    def test_the_document_shows_what_the_model_says(self):
        """So that new measurements cannot leave the README behind: `hack/capacity.py table`."""
        text = (ROOT / "docs/capacity/README.md").read_text()
        for row in capacity.forecast_table():
            self.assertIn(row, text)
        without = [round(forecast(ingest=False, all_details=details)["days_without_ingest"]) for details in (False, True)]
        self.assertIn(f"full after about {without[0]} days with the collector's own loops, {without[1]} with all details", text)


if __name__ == "__main__":
    unittest.main()
