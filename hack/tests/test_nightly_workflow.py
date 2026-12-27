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


class Nightly(unittest.TestCase):
    def test_only_the_load_is_tried_again_and_not_after_a_kill_for_memory(self):
        retried = {name: t["retryStrategy"] for name, t in templates().items() if "retryStrategy" in t}
        self.assertEqual(
            retried,
            {
                "run-nightly": {
                    "limit": "2",
                    "retryPolicy": "Always",
                    "backoff": {"duration": "5m", "factor": "2"},
                    "expression": '!(lastRetry.message matches "OOMKilled")',
                }
            },
        )

    def test_the_tries_share_one_deadline(self):
        self.assertEqual(nightly()["workflowSpec"]["activeDeadlineSeconds"], 21600)
        self.assertEqual([name for name, t in templates().items() if "activeDeadlineSeconds" in t], [])

    def test_a_red_retention_stops_neither_the_check_nor_the_views(self):
        dag = templates()["main"]["dag"]
        self.assertEqual(
            {t["name"]: t.get("dependencies", []) for t in dag["tasks"]},
            {
                "run-nightly": [],
                "run-retention": ["run-nightly"],
                "check-freshness": ["run-nightly"],
                "apply-views": ["run-nightly"],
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
