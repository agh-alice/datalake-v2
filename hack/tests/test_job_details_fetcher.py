"""The job details fetcher in the charts (docs/runbooks/job-details-fetcher.md): off, it leaves no trace; on, it is one pod
with the limits CERN has been told about, and never beside the collector's own loops. The program has tests of its own,
collector/tests."""

from __future__ import annotations

import re
import unittest

import yaml

import _render as r

ON = "prod+fetcher"
NAME = "job-details-fetcher"
FILES = tuple(r.ENVIRONMENTS[ON]["orchestration"])


def named(docs, kind, name=NAME):
    return next((d for d in r.of_kind(docs, kind) if d["metadata"]["name"] == name), None)


def pod(docs, name=NAME):
    return named(docs, "Deployment", name)["spec"]["template"]["spec"]


def env_of(container):
    return {e["name"]: e.get("value", e.get("valueFrom")) for e in container["env"]}


class Off(unittest.TestCase):
    def test_production_has_it_off_with_limits_of_zero(self):
        # On the owner's word only, after CERN's: then change this test in the same commit.
        values = r.values_of("orchestration", ["values.yaml"])
        self.assertEqual({k: values["fetcher"][k] for k in ("enabled", "maxRequestsPerSecond", "maxConnections")},
                         {"enabled": False, "maxRequestsPerSecond": 0, "maxConnections": 0})
        self.assertIs(values["mlclient"]["detailLoops"], True)

    def test_off_nothing_of_it_is_rendered(self):
        for env in set(r.ENVIRONMENTS) - {ON}:
            for chart in ("storage", "orchestration"):
                self.assertNotIn(NAME, yaml.safe_dump_all(r.render_env(env, chart)), f"{env}/{chart}")

    def test_the_two_charts_agree(self):
        for env, files in r.ENVIRONMENTS.items():
            self.assertEqual(*(r.values_of(c, files[c])["fetcher"]["enabled"] for c in ("storage", "orchestration")), env)


class Guards(unittest.TestCase):
    def fails(self, message, *sets, files=FILES):
        with self.assertRaisesRegex(AssertionError, message):
            r.render("orchestration", files, sets)

    def test_never_beside_the_collectors_own_loops(self):
        self.fails("both would ask CERN", "mlclient.detailLoops=true")
        r.render("orchestration", FILES, ("mlclient.detailLoops=true", "fetcher.maxRequestsPerSecond=0"))  # it only looks

    def test_somebody_has_to_fetch(self):
        self.fails("nobody would fetch", "fetcher.enabled=false")

    def test_never_more_than_cern_has_been_told(self):
        self.fails("ask first", "fetcher.maxRequestsPerSecond=121")
        self.fails("ask first", "fetcher.maxConnections=9")
        r.render("orchestration", FILES, ("fetcher.maxRequestsPerSecond=120", "fetcher.maxConnections=8"))

    def test_it_needs_the_image_and_the_collector(self):
        self.fails("images.fetcher", "images.fetcher=")
        self.fails("needs mlclient.enabled", "mlclient.enabled=false")


class On(unittest.TestCase):
    docs = property(lambda self: r.render_env(ON, "orchestration"))

    def test_one_pod_at_a_time(self):
        spec = named(self.docs, "Deployment")["spec"]
        self.assertEqual((spec["replicas"], spec["strategy"]), (1, {"type": "Recreate"}))

    def test_the_limits_reach_the_program(self):
        (container,) = pod(self.docs)["containers"]
        env = env_of(container)
        self.assertEqual((env["MAX_REQUESTS_PER_SECOND"], env["MAX_CONNECTIONS"]), ("25", "2"))
        source = (r.REPO_ROOT / "collector/src/Fetcher.java").read_text()
        self.assertEqual(set(re.findall(r'(?:need|number)\("(\w+)"\)', source)) - set(env), set(), "a setting the program needs is missing")

    def test_same_database_and_secrets_as_the_collector(self):
        spec = pod(self.docs)
        ours, theirs = env_of(spec["containers"][0]), env_of(pod(self.docs, "mlclient")["containers"][0])
        for name in ("POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_DB", "POSTGRES_PASSWORD", "PEM_PASSPHRASE"):
            self.assertEqual(ours[name], theirs[name], name)
        index_step = env_of(spec["initContainers"][0])
        self.assertEqual((index_step["PGHOST"], index_step["PGUSER"], index_step["PGDATABASE"]), (theirs["POSTGRES_HOST"], theirs["POSTGRES_USER"], theirs["POSTGRES_DB"]))

    def test_locked_down(self):
        spec = pod(self.docs)
        self.assertIs(spec["automountServiceAccountToken"], False)
        self.assertIs(spec["securityContext"]["runAsNonRoot"], True)
        for c in spec["containers"] + spec["initContainers"]:
            self.assertIs(c["securityContext"]["readOnlyRootFilesystem"], True)
            self.assertEqual(c["securityContext"]["capabilities"], {"drop": ["ALL"]})
        limit = r.k8s_bytes(spec["containers"][0]["resources"]["limits"]["memory"])
        heap = r.k8s_bytes(re.search(r"-Xmx(\d+)g", spec["containers"][0]["command"][2]).group(1) + "Gi")
        state = r.k8s_bytes(next(v for v in spec["volumes"] if v["name"] == "state")["emptyDir"]["sizeLimit"])
        self.assertGreater(limit, heap + state, "the traces in memory count, too")

    def test_index_script_does_not_block_the_collector(self):
        sql = named(self.docs, "ConfigMap")["data"]["indexes.sql"]
        statements = [line for line in sql.splitlines() if line.startswith("CREATE INDEX")]
        self.assertEqual(len(statements), 2)
        for s in statements:
            self.assertIn("CONCURRENTLY IF NOT EXISTS", s)
            self.assertNotIn("last_update", s)

    def test_prometheus_finds_it(self):
        service, monitor = named(self.docs, "Service"), named(self.docs, "ServiceMonitor")
        self.assertEqual(monitor["metadata"]["labels"]["release"], "monitoring")
        self.assertEqual(monitor["spec"]["selector"]["matchLabels"], service["metadata"]["labels"])
        self.assertEqual(service["spec"]["selector"], named(self.docs, "Deployment")["spec"]["template"]["metadata"]["labels"])
        metrics = (r.REPO_ROOT / "collector/src/Metrics.java").read_text()
        for rule in named(self.docs, "PrometheusRule")["spec"]["groups"][0]["rules"]:
            for metric in re.findall(r"job_details_\w+", rule["expr"]):
                self.assertIn(f'"{metric}', metrics)


class Collector(unittest.TestCase):
    """The off switch changes the image and the class that is started, and nothing else."""

    def test_the_switch(self):
        on, off = (pod(r.render_env(env, "orchestration"), "mlclient") for env in ("prod", ON))
        a, b = on["containers"][0], off["containers"][0]
        self.assertTrue(b["image"].startswith("ghcr.io/agh-alice/datalake-v2-collector@sha256:"))
        self.assertIn('-classpath "fetcher:bin:lib/*"', b["command"][2])
        self.assertRegex(b["command"][2], r"(?m)^\s*CollectorWithoutLoops ;$")
        b["command"][2] = b["command"][2].replace("fetcher:bin", "bin").replace("CollectorWithoutLoops", "SimpleClient")
        b["image"] = a["image"]
        self.assertEqual(on, off)

    def test_our_image_is_the_collectors_plus_our_classes(self):
        base = re.search(r"^FROM (\S+) AS base$", (r.REPO_ROOT / "collector/Dockerfile").read_text(), re.M).group(1)
        self.assertEqual(base, r.values_of("orchestration", ["values.yaml"])["images"]["mlclient"])


if __name__ == "__main__":
    unittest.main()
