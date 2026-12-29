"""The metrics of the pipeline's logbook reach CloudNativePG: the ConfigMap `landing-metrics` of the storage chart
has the queries of files/pipeline-metrics.yaml (what they return is tried against PostgreSQL in
ingest/tests/test_pipeline_metrics.py)."""

from __future__ import annotations

import unittest

import yaml

import _render as r

NAMES = ("pipeline_step", "pipeline_number")


class PipelineMetrics(unittest.TestCase):
    def test_every_environment_has_the_queries_and_the_database_reads_them(self):
        written = yaml.safe_load((r.chart_dir("storage") / "files" / "pipeline-metrics.yaml").read_text())
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "storage")
            (config,) = [d for d in r.of_kind(docs, "ConfigMap") if d["metadata"]["name"] == "landing-metrics"]
            queries = yaml.safe_load(config["data"]["queries"])
            with self.subTest(env=env):
                self.assertIn("landing_tables", queries)  # what was there before
                for name in NAMES:
                    self.assertEqual(queries[name], written[name])
                    self.assertEqual((queries[name]["primary"], queries[name]["target_databases"]), (True, ["mon_data"]))
                    self.assertIn("to_regclass('public.pipeline_runs')", queries[name]["predicate_query"])
        landing = [
            d for d in r.of_kind(r.render_env("prod", "storage"), "Cluster") if "landing-metrics" in str(d["spec"])
        ]
        self.assertEqual(len(landing), 1)


if __name__ == "__main__":
    unittest.main()
