"""The lake's one gate, `global.lake.enabled` in envs/prod/compute/values.yaml.

Off (production until the bucket exists) the compute tier renders what it
rendered before the gate existed; the pull request carries the byte-for-byte
proof, and these tests keep the parts of it that can be stated. On (the
`prod+lake` state, values-lake.yaml) Trino gets a `lake` catalog with static S3
keys and one Secret that has them.

What a wrong Secret does was seen on a real Trino 480 (2026-12-22): an unset
`${ENV:...}` in ANY catalog file stops the whole coordinator, `landing` included.
Hence `test_every_variable_a_catalog_reads_is_in_the_secret`.
"""

from __future__ import annotations

import re
import subprocess
import unittest

import yaml

import _render as r

ON = "prod+lake"


def catalogs(docs):
    (cm,) = [d for d in r.of_kind(docs, "ConfigMap") if d["metadata"]["name"] == "trino-catalog"]
    return {k.removesuffix(".properties"): v for k, v in cm["data"].items()}


def properties(text):
    return dict(line.split("=", 1) for line in text.splitlines() if line.strip())


def coordinator_secrets(docs):
    (dep,) = [d for d in r.of_kind(docs, "Deployment") if d["metadata"]["name"] == "trino-coordinator"]
    (container,) = dep["spec"]["template"]["spec"]["containers"]
    return [e["secretRef"]["name"] for e in container["envFrom"]]


def secret_sources(docs):
    """{target Secret: {key in it: (remote Secret, property)}}"""
    return {
        e["spec"]["target"]["name"]: {
            d["secretKey"]: (d["remoteRef"]["key"], d["remoteRef"]["property"]) for d in e["spec"]["data"]
        }
        for e in r.of_kind(docs, "ExternalSecret")
    }


def on(*sets):
    return r.render("compute", tuple(r.ENVIRONMENTS[ON]["compute"]), sets)


class Off(unittest.TestCase):
    def test_production_is_pinned_off(self):
        # Switching it on is a deliberate edit of values.yaml AND of this test
        # (docs/runbooks/bootstrap-cyfronet.md says when).
        self.assertIs(r.values_of("compute", ["values.yaml"])["global"]["lake"]["enabled"], False)

    def test_off_renders_nothing_of_the_lake(self):
        docs = r.render_env("prod", "compute")
        self.assertEqual(set(catalogs(docs)), {"landing"})
        self.assertEqual(coordinator_secrets(docs), ["landing-ro"])
        self.assertEqual(set(secret_sources(docs)), {"landing-ro"})
        self.assertNotIn("lake-s3", yaml.safe_dump_all(docs))

    def test_kind_does_not_follow_production(self):
        # kind has neither the key nor Cyfronet's S3: its own overlay adds a
        # `lake` catalog with STS. Flipping production's gate must not reach it.
        for env in ("kind", "kind-no-s3"):
            files = r.ENVIRONMENTS[env]["compute"]
            self.assertIs(r.values_of("compute", [f for f in files if f != "values.yaml"])["global"]["lake"]["enabled"], False)
        self.assertIn("vended-credentials-enabled=true", catalogs(r.render_env("kind", "compute"))["lake"])


class On(unittest.TestCase):
    def test_only_the_lake_catalog_is_added(self):
        off, enabled = catalogs(r.render_env("prod", "compute")), catalogs(on())
        self.assertEqual(set(enabled), {"landing", "lake"}, "importing values must not bring tpch/tpcds back")
        self.assertEqual(enabled["landing"], off["landing"])

    def test_the_catalog_uses_static_keys(self):
        lake = properties(catalogs(on())["lake"])
        self.assertEqual(lake["iceberg.rest-catalog.vended-credentials-enabled"], "false")
        self.assertEqual(lake["s3.aws-access-key"], "${ENV:LAKE_S3_ACCESS_KEY_ID}")
        self.assertEqual(lake["s3.aws-secret-key"], "${ENV:LAKE_S3_SECRET_ACCESS_KEY}")
        self.assertEqual(lake["s3.path-style-access"], "true")

    def test_the_catalog_and_the_warehouse_get_the_same_settings(self):
        # hack/lake-warehouse.sh reads the same block of values.yaml.
        settings = r.values_of("compute", r.ENVIRONMENTS[ON]["compute"])["global"]["lake"]
        lake = properties(catalogs(on())["lake"])
        self.assertEqual(lake["s3.endpoint"], settings["endpoint"])
        self.assertEqual(lake["s3.region"], settings["region"])
        self.assertEqual(lake["iceberg.rest-catalog.warehouse"], settings["warehouse"])

    def test_every_variable_a_catalog_reads_is_in_the_secret(self):
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "compute")
            sources = secret_sources(docs)
            available = {key for name in coordinator_secrets(docs) for key in sources[name]}
            wanted = {v for text in catalogs(docs).values() for v in re.findall(r"\$\{ENV:(\w+)\}", text)}
            self.assertLessEqual(wanted, available, env)

    def test_the_landing_secret_stays_as_it_is(self):
        # The new pod waits for a Secret of its own; a missing S3 key must not
        # touch the one the running pod was started from.
        off, enabled = secret_sources(r.render_env("prod", "compute")), secret_sources(on())
        self.assertEqual(enabled["landing-ro"], off["landing-ro"])
        self.assertEqual(coordinator_secrets(on()), ["landing-ro-and-lake"])

    def test_which_key_trino_gets(self):
        for sets, remote in (((), "lake-s3"), (("global.lake.readOnlyKey=true",), "lake-s3-ro")):
            source = secret_sources(on(*sets))["landing-ro-and-lake"]
            self.assertEqual(source["LAKE_S3_ACCESS_KEY_ID"], (remote, "access-key-id"))
            self.assertEqual(source["LAKE_S3_SECRET_ACCESS_KEY"], (remote, "secret-access-key"))

    def test_an_unset_bucket_fails_the_render(self):
        with self.assertRaisesRegex(AssertionError, "global.lake.bucket is empty"):
            r.render("compute", ("values.yaml",), ("global.lake.enabled=true",))

    def test_the_ingest_stays_off(self):
        docs = r.render_env(ON, "orchestration")
        self.assertEqual(r.of_kind(docs, "CronWorkflow"), [])
        self.assertNotIn("ingest-env", secret_sources(docs))


class LocalChart(unittest.TestCase):
    def test_the_values_only_chart_is_in_git_and_renders_nothing(self):
        # Without it in Git the hydrator cannot build the chart at all.
        chart = r.chart_dir("compute") / "charts" / "lake-catalog"
        tracked = subprocess.run(
            ["git", "ls-files", "--", str(chart)], cwd=r.REPO_ROOT, capture_output=True, text=True, check=True
        ).stdout.split()
        self.assertEqual({p.rsplit("/", 1)[1] for p in tracked}, {"Chart.yaml", "values.yaml"})


if __name__ == "__main__":
    unittest.main()
