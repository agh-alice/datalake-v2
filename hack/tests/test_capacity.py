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
    args = argparse.Namespace(**{"v1x": None, "add_field": [], "add_table": [], **options})
    return capacity.forecast(MODEL, LIMIT, capacity.load(MODEL, args), ingest)


class Capacity(unittest.TestCase):
    def test_by_hand(self):
        """One table of 1 MB a second, no events."""
        model = {**MODEL, "tables": {"mon_jdls": {"now": 1000, "v1": 1, "bytes": 1000}}, "events_per_s": {"now": 0, "v1": 0},
                 "monalisa_gb": {"now": 0, "v1": 0}}
        limit = {"disk": 1000, "wal": 136, "max_wal": 4, "connections": 100, "retention_days": 5, "backup_days": 7}
        f = capacity.forecast(model, limit, {"tables": {"mon_jdls": [1000, 1000.0], "job_info": [0, 0.0]}, "events": 0, "monalisa": 0}, True)
        self.assertAlmostEqual(f["per_day"], 86.4)
        self.assertAlmostEqual(f["days_without_ingest"], 10)
        self.assertAlmostEqual(f["days_after_ingest_fails"], 10 - 5 * MODEL["table_bloat"])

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

    def test_the_document_shows_what_the_model_says(self):
        """The table in the README, so that new measurements cannot leave it behind."""
        text = (ROOT / "docs/capacity/README.md").read_text()
        row = lambda start: [c.strip(" *") for c in next(x for x in text.splitlines() if x.startswith(start)).split("|")[2:5]]  # noqa: E731
        f = [forecast(), forecast(v1x=3), forecast(v1x=5)]
        self.assertEqual(row("| `landing`, disk for"), [f"{x['tables']:.0f} of {x['room']:.0f} GB" for x in f])
        self.assertEqual(row("| full, after the nightly"), [f"{x['days_after_ingest_fails']:.0f} days" for x in f])
        self.assertEqual(row("| full, after S3 refuses"), [f"{x['days_after_s3_refuses_backups']:.1f} days" for x in f])
        self.assertEqual([c.split(",")[0] for c in row("| collectors, as many")], [f"{x['collectors']:.0f}" for x in f])
        self.assertEqual(row("| collectors, details of every"), [f"{x['collectors_for_all']:.0f}" for x in f])
        self.assertEqual(row("| `landing`, connections"), [f"{x['connections']:.0f}" for x in f])
        self.assertEqual(row("| S3, files in the backup"), [f"{round(x['backup_objects'], -3):,.0f}" for x in f])
        self.assertIn(f"full after about {round(forecast(ingest=False)['days_without_ingest'], -1):.0f} days", text)


if __name__ == "__main__":
    unittest.main()
