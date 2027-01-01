"""What Trino tells of itself: a trace of each query, and every finished query (envs/prod/compute)."""

from __future__ import annotations

import unittest

import _render as r


def files(env: str) -> dict[str, dict[str, str]]:
    """The coordinator's *.properties, as rendered."""
    (data,) = [
        d["data"] for d in r.of_kind(r.render_env(env, "compute"), "ConfigMap") if "config.properties" in (d.get("data") or {})
    ]
    return {
        name: dict(line.split("=", 1) for line in text.split("\n") if "=" in line and not line.startswith("#"))
        for name, text in data.items()
        if name.endswith(".properties")
    }


class TrinoCanBeSeen(unittest.TestCase):
    def test_in_production_it_sends_traces(self):
        config = files("prod")["config.properties"]
        self.assertEqual(config["tracing.enabled"], "true")
        self.assertRegex(config["otel.exporter.endpoint"], r"^http://[a-z.-]+\.monitoring\.svc\.cluster\.local:4317$")

    def test_in_production_the_storage_is_among_its_metrics(self):
        names = files("prod")["config.properties"]["openmetrics.jmx-object-names"].split("|")
        self.assertIn("io.trino.filesystem.s3:*", names)
        self.assertNotIn("*:*", names)  # answers 500: no metric at all

    def test_in_production_it_reports_finished_queries_and_only_those(self):
        listener = files("prod")["event-listener.properties"]
        self.assertEqual(listener["event-listener.name"], "http")
        self.assertEqual(listener["http-event-listener.log-completed"], "true")
        # A created query has its whole text and nothing else that the finished one lacks.
        self.assertNotIn("http-event-listener.log-created", listener)
        self.assertIn(".monitoring.svc.cluster.local:", listener["http-event-listener.connect-ingest-uri"])

    def test_not_on_kind_where_nobody_receives_it(self):
        kind = files("kind")
        self.assertNotIn("event-listener.properties", kind)
        self.assertNotIn("tracing.enabled", kind["config.properties"])


if __name__ == "__main__":
    unittest.main()
