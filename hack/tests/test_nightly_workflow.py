"""What becomes of a night that fails, and what a night leaves behind to read
(envs/prod/orchestration/templates/ingest-cronworkflows.yaml, ingest-nightly).

Argo compiles `retryStrategy.expression` only when a step has failed, so no lint
says whether it is valid. It is pinned here: whoever changes it evaluates it
again with the expr release of the running Argo (1.18.2 in Argo 4.1.8).
"""

from __future__ import annotations

import unittest

import _render as r

WEEK = 7 * 24 * 3600


def nightly():
    (workflow,) = [
        d for d in r.of_kind(r.render_env("prod", "orchestration"), "CronWorkflow") if d["metadata"]["name"] == "ingest-nightly"
    ]
    return workflow["spec"]


def templates():
    return {t["name"]: t for t in nightly()["workflowSpec"]["templates"]}


def steps_of_the_ingest(env: str) -> dict[tuple[str, str], dict]:
    """{(CronWorkflow, template): its container}, for every step that runs the ingest."""
    return {
        (workflow["metadata"]["name"], template["name"]): template["container"]
        for workflow in r.of_kind(r.render_env(env, "orchestration", (r.SITESONAR_PINNED,)), "CronWorkflow")
        if workflow["metadata"]["name"].startswith("ingest-")
        for template in workflow["spec"]["workflowSpec"]["templates"]
        if "container" in template
    }


class Logbook(unittest.TestCase):
    """What each step writes into its row of the logbook (ingest/src/alice_ingest/runs.py) and tells Trino."""

    def test_every_step_is_told_its_run_and_its_image(self):
        rendered = {env: steps_of_the_ingest(env) for env in r.ENVIRONMENTS}
        self.assertEqual(
            {name for name, _ in rendered["prod"]}, {"ingest-nightly", "ingest-sitesonar", "ingest-maintenance"}
        )
        for env, steps in rendered.items():
            for step, container in steps.items():
                with self.subTest(env=env, step=step):
                    given = {e["name"]: e.get("value") for e in container["env"]}
                    self.assertEqual(given.get("RUN_NAME"), "{{workflow.name}}")  # Argo fills it in
                    self.assertEqual(given.get("IMAGE"), container["image"])

    def test_dlt_reports_to_nobody(self):
        """On by default, and it goes out of the cluster to dlt's maker."""
        for env in r.ENVIRONMENTS:
            for step, container in steps_of_the_ingest(env).items():
                with self.subTest(env=env, step=step):
                    given = {e["name"]: e.get("value") for e in container["env"]}
                    self.assertEqual(given.get("RUNTIME__DLTHUB_TELEMETRY"), "false")

    def test_where_the_spans_go(self):
        """A variable of our own: Argo puts OTEL_EXPORTER_OTLP_TRACES_ENDPOINT into every step, for gRPC, and the
        pipeline sends over HTTP (tracing.py). Kind has no collector."""
        collector = "http://otel-node-collector-collector.monitoring.svc.cluster.local:4318/v1/traces"
        for env in r.ENVIRONMENTS:
            kind = (None, None, None)
            expected = kind if env.startswith("kind") else (collector, "development", "datalake-orchestration")
            for step, container in steps_of_the_ingest(env).items():
                with self.subTest(env=env, step=step):
                    given = {e["name"]: e.get("value") for e in container["env"]}
                    names = ("TRACES_URL", "DEPLOYMENT_ENVIRONMENT", "POD_NAMESPACE")
                    found = tuple(given.get(name) for name in names)
                    self.assertEqual(found, expected)
                    # Nor any other of OpenTelemetry's: `argoexec` runs in the same container and reads them, and
                    # its own span called itself alice-ingest by OTEL_SERVICE_NAME (30 December 2026).
                    self.assertEqual([name for name in given if name.startswith("OTEL_")], [])

    def test_the_pods_say_whose_they_are(self):
        """For the map of the network, which knows a pod by this label."""
        for workflow in r.of_kind(r.render_env("prod", "orchestration"), "CronWorkflow"):
            if workflow["metadata"]["name"].startswith("ingest-"):
                labels = workflow["spec"]["workflowSpec"]["podMetadata"]["labels"]
                self.assertEqual(labels, {"app.kubernetes.io/name": "alice-ingest"})


class Nightly(unittest.TestCase):
    def test_only_the_loads_are_tried_again_and_not_after_a_kill_for_memory(self):
        retried = {name: t["retryStrategy"] for name, t in templates().items() if "retryStrategy" in t}
        the_same = {
            "limit": "2",
            "retryPolicy": "Always",
            "backoff": {"duration": "5m", "factor": "2"},
            "expression": '!(lastRetry.message matches "OOMKilled")',
        }
        self.assertEqual(retried, {"run-nightly": the_same, "run-events": the_same, "run-texts": the_same})

    def test_the_tries_share_one_deadline(self):
        self.assertEqual(nightly()["workflowSpec"]["activeDeadlineSeconds"], 21600)
        # But the history's and the texts': the check waits for them, and a hang there would take the check with
        # it. A step's deadline is one try's (its pod's), and three of them fit the shared one.
        own = {name: t["activeDeadlineSeconds"] for name, t in templates().items() if "activeDeadlineSeconds" in t}
        self.assertEqual(own, {"run-events": 1200, "run-texts": 3600})

    def test_a_red_retention_stops_neither_the_check_nor_the_views(self):
        dag = templates()["main"]["dag"]
        self.assertEqual(
            {t["name"]: t.get("depends", "") for t in dag["tasks"]},
            {
                "run-nightly": "",
                "run-events": "run-nightly",
                "run-retention": "run-nightly && (run-texts || run-texts.Failed || run-texts.Errored)",
                "run-texts": "run-nightly && (run-events || run-events.Failed || run-events.Errored)",
                "check-freshness": "run-nightly && (run-events || run-events.Failed || run-events.Errored) "
                "&& (run-texts || run-texts.Failed || run-texts.Errored)",
                "apply-views": "run-nightly",
            },
        )
        # Argo's default starts nothing new once any task has failed.
        self.assertIs(dag.get("failFast"), False)

    def test_the_pods_of_a_week_of_nights_are_kept(self):
        spec = nightly()
        ttl = spec["workflowSpec"]["ttlStrategy"]
        self.assertGreaterEqual(ttl["secondsAfterSuccess"], WEEK)
        self.assertGreaterEqual(ttl["secondsAfterFailure"], WEEK)
        # A CronWorkflow keeps 3 good runs and 1 failed one unless told otherwise, whatever the ttl says.
        self.assertGreaterEqual(spec.get("successfulJobsHistoryLimit", 3), 7)
        self.assertGreaterEqual(spec.get("failedJobsHistoryLimit", 1), 7)


if __name__ == "__main__":
    unittest.main()
