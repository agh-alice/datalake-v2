"""The ingest CronWorkflows and the `ingest-env` ExternalSecret are gated by
ONE value, `ingest.enabled` (envs/prod/orchestration/values.yaml). Off in
production until Cyfronet S3 exists (nothing the pipeline writes to can be
provided before that, so a synced CronWorkflow would just fail every night
and an `ingest-env` ExternalSecret with no remote secret would sit red);
on in kind, where MinIO stands in. `lake` catalog: only ever present in the
kind (MinIO) state and the prod+lake (G2) state.
"""

from __future__ import annotations

import unittest

import _render as r

CRON_NAMES = {"ingest-nightly", "ingest-sitesonar", "ingest-maintenance"}


def names(docs, kind):
    return {d["metadata"]["name"] for d in r.of_kind(docs, kind)}


class IngestGate(unittest.TestCase):
    def test_prod_has_no_ingest_workloads(self):
        docs = r.render_env("prod", "orchestration")
        self.assertEqual(names(docs, "CronWorkflow") & CRON_NAMES, set())
        self.assertNotIn("ingest-env", names(docs, "ExternalSecret"))

    def test_prod_has_no_ingest_dependent_leftovers(self):
        # nothing renders that exists only to serve the ingest workflows'
        # missing secret; the generic workflow alerts and the pipeline-runner
        # RBAC stay (they are harmless and the RBAC is shared).
        docs = r.render_env("prod", "orchestration")
        self.assertEqual(names(docs, "CronWorkflow"), set(), "prod runs no CronWorkflow at all until S3 exists")

    def test_kind_has_all_three_cronworkflows_and_the_secret(self):
        docs = r.render_env("kind", "orchestration")
        self.assertEqual(names(docs, "CronWorkflow") & CRON_NAMES, CRON_NAMES)
        self.assertIn("ingest-env", names(docs, "ExternalSecret"))

    def test_kind_no_s3_matches_prod_for_ingest(self):
        docs = r.render_env("kind-no-s3", "orchestration")
        self.assertEqual(names(docs, "CronWorkflow") & CRON_NAMES, set())
        self.assertNotIn("ingest-env", names(docs, "ExternalSecret"))
        # ...but the kind canary and alert receiver stay, so the Argo
        # Workflows / Alertmanager pipeline is still verified without S3.
        self.assertIn("hello", names(docs, "CronWorkflow"))

    def test_the_gate_is_one_value(self):
        vals = r.values_of("orchestration", ["values.yaml"])
        self.assertIs(vals["ingest"]["enabled"], False)
        kind = r.values_of("orchestration", r.ENVIRONMENTS["kind"]["orchestration"])
        self.assertIs(kind["ingest"]["enabled"], True)
        no_s3 = r.values_of("orchestration", r.ENVIRONMENTS["kind-no-s3"]["orchestration"])
        self.assertIs(no_s3["ingest"]["enabled"], False)


class LakeCatalog(unittest.TestCase):
    @staticmethod
    def catalogs(env):
        cms = [d for d in r.of_kind(r.render_env(env, "compute"), "ConfigMap") if d["metadata"]["name"].endswith("catalog")]
        out = {k.removesuffix(".properties"): v for cm in cms for k, v in cm["data"].items()}
        return out

    def test_lake_is_absent_in_prod(self):
        self.assertNotIn("lake", self.catalogs("prod"))

    def test_lake_present_only_where_s3_exists(self):
        self.assertIn("lake", self.catalogs("prod+lake"))
        self.assertIn("lake", self.catalogs("kind"))
        self.assertNotIn("lake", self.catalogs("kind-no-s3"))

    def test_landing_catalog_present_everywhere(self):
        for env in r.ENVIRONMENTS:
            self.assertIn("landing", self.catalogs(env), env)


if __name__ == "__main__":
    unittest.main()
