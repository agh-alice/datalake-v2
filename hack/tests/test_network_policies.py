"""Who may connect to our pods, evaluated from the rendered NetworkPolicies.

A small evaluator of the NetworkPolicy semantics used here answers "can X reach
Y on port P", so the tests state access in plain terms and fail whether a rule
is missing, too wide, or selects nothing because a label or name changed. It
refuses anything it does not model rather than guess. Pod labels are taken from
the rendered workloads where the charts set them.

The same table was checked with real connections on kind (its kindnet enforces
policies), 2026-12-22, including re-cloning a destroyed replica.
"""

from __future__ import annotations

import re
import unittest

import _render as r

ON = "prod+mlclient"
S, C, O = "datalake-storage", "datalake-compute", "datalake-orchestration"
HELPER = {"datalake.agh.edu.pl/lake-client": "true"}
WORKFLOW = {"workflows.argoproj.io/workflow": "ingest-nightly-123"}  # set by Argo Workflows
PROMETHEUS = {"app.kubernetes.io/name": "prometheus"}  # set by prometheus-operator
OPERATOR = {"app.kubernetes.io/name": "cloudnative-pg"}


def pod_labels(tier: str, kind: str, name: str) -> dict:
    (found,) = [d for d in r.of_kind(r.render_env(ON, tier), kind) if d["metadata"]["name"].startswith(name)]
    return found["spec"]["template"]["metadata"]["labels"]


def instance_of(database: str) -> dict:
    """What CloudNativePG puts on the pods of the cluster holding `database`."""
    (found,) = [c for c in r.of_kind(r.render_env(ON, "storage"), "Cluster")
                if r.bootstrap(c)["database"] == database]
    return {"cnpg.io/cluster": found["metadata"]["name"]}


def matches(selector: dict, labels: dict) -> bool:
    unknown = set(selector) - {"matchLabels", "matchExpressions"}
    assert not unknown, f"evaluator does not model {unknown}"
    for e in selector.get("matchExpressions") or []:
        assert e["operator"] in ("Exists", "In"), f"evaluator does not model {e}"
        if e["key"] not in labels or (e["operator"] == "In" and labels[e["key"]] not in e["values"]):
            return False
    return all(labels.get(k) == v for k, v in (selector.get("matchLabels") or {}).items())


def peer_matches(peer: dict, src_ns: str, src: dict, dst_ns: str) -> bool:
    unknown = set(peer) - {"namespaceSelector", "podSelector"}
    assert peer and not unknown, f"evaluator does not model {peer}"
    in_ns = (matches(peer["namespaceSelector"], {"kubernetes.io/metadata.name": src_ns})
             if "namespaceSelector" in peer else src_ns == dst_ns)
    return in_ns and matches(peer.get("podSelector", {}), src)


def allowed(policies: list[dict], src_ns: str, src: dict, dst_ns: str, dst: dict, port: int) -> bool:
    selecting = [p["spec"] for p in policies
                 if p["metadata"]["namespace"] == dst_ns and matches(p["spec"]["podSelector"], dst)]
    if not selecting:
        return True  # not isolated
    for spec in selecting:
        assert spec["policyTypes"] == ["Ingress"], spec
        for rule in spec.get("ingress") or []:
            if "ports" in rule and port not in [p["port"] for p in rule["ports"]]:
                continue
            # No `from` means EVERYONE, inside and outside the cluster.
            if not rule.get("from") or any(peer_matches(p, src_ns, src, dst_ns) for p in rule["from"]):
                return True
    return False


class NetworkPolicies(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.policies = [p for t in ("storage", "compute", "orchestration")
                        for p in r.of_kind(r.render_env(ON, t), "NetworkPolicy")]
        cls.landing, cls.catalog = instance_of("mon_data"), instance_of("lakekeeper")
        cls.lakekeeper = pod_labels("storage", "Deployment", "lakekeeper")
        cls.migration = pod_labels("storage", "Job", "lakekeeper-db-migration")
        cls.trino = pod_labels("compute", "Deployment", "trino-coordinator")
        (collector,) = [d for d in r.of_kind(r.render_env(ON, "orchestration"), "Deployment") if d["metadata"]["name"] == "mlclient"]
        cls.collector = collector["spec"]["template"]["metadata"]["labels"]
        cls.watch = pod_labels("orchestration", "Deployment", "mlclient-cert-exporter")

    def can(self, *args) -> bool:
        return allowed(self.policies, *args)

    def services(self):
        return ((S, self.landing, 5432), (S, self.catalog, 5432), (S, self.lakekeeper, 8181), (C, self.trino, 8080))

    def test_strangers_reach_nothing(self):
        strangers = [("default", {}), ("vc-someone", {"app": "x"}), ("argo-workflows", {}), ("monitoring", {"app": "grafana"}),
                     # a label alone is not enough outside our namespaces
                     ("default", HELPER), ("default", WORKFLOW), ("default", self.trino), ("default", self.landing),
                     # nor is the namespace alone
                     (S, {}), (C, {}), (O, {}), (O, self.watch)]
        for ns, labels in strangers:
            for dst in self.services():
                self.assertFalse(self.can(ns, labels, *dst), (ns, labels, dst))

    def test_every_other_pod_is_closed(self):
        for ns in (S, C, O):
            self.assertFalse(self.can("default", {}, ns, {"some": "new-pod"}, 1234), ns)

    def test_what_has_to_work(self):
        for src_ns, src, dst_ns, dst, port, why in (
            (C, self.trino, S, self.landing, 5432, "Trino reads landing"),
            (C, self.trino, S, self.lakekeeper, 8181, "Trino reads the lake"),
            (C, self.trino, C, self.trino, 8080, "Trino workers"),
            (O, WORKFLOW, S, self.landing, 5432, "ingest and retention"),
            (O, WORKFLOW, S, self.lakekeeper, 8181, "ingest writes the lake"),
            (O, WORKFLOW, C, self.trino, 8080, "maintenance and freshness"),
            (O, self.collector, S, self.landing, 5432, "the collector writes landing"),
            (S, self.lakekeeper, S, self.catalog, 5432, "Lakekeeper's own database"),
            (S, self.migration, S, self.catalog, 5432, "Lakekeeper's migration hook"),
            (S, self.landing, S, self.landing, 5432, "replication"),
            (S, {**self.landing, "cnpg.io/jobRole": "join"}, S, self.landing, 5432, "cloning a new replica"),
            (S, self.catalog, S, self.catalog, 8000, "instance status"),
            ("cnpg-system", OPERATOR, S, self.landing, 8000, "the operator"),
            ("cnpg-system", OPERATOR, S, self.catalog, 5432, "the operator"),
            ("monitoring", PROMETHEUS, S, self.catalog, 9187, "database metrics"),
            ("monitoring", PROMETHEUS, S, self.lakekeeper, 9000, "Lakekeeper metrics"),
            ("monitoring", PROMETHEUS, O, self.watch, 9793, "certificate expiry"),
            (O, HELPER, S, self.lakekeeper, 8181, "helper pods that opt in"),
        ):
            self.assertTrue(self.can(src_ns, src, dst_ns, dst, port), why)

    def test_the_job_details_fetcher_when_it_is_on(self):
        on = [p for t in ("storage", "orchestration") for p in r.of_kind(r.render_env("prod+fetcher", t), "NetworkPolicy")]
        (deployment,) = [d for d in r.of_kind(r.render_env("prod+fetcher", "orchestration"), "Deployment") if d["metadata"]["name"] == "job-details-fetcher"]
        fetcher = deployment["spec"]["template"]["metadata"]["labels"]
        self.assertTrue(allowed(on, O, fetcher, S, self.landing, 5432))
        self.assertTrue(allowed(on, "monitoring", PROMETHEUS, O, fetcher, 9404))
        for dst in ((S, self.catalog, 5432), (S, self.lakekeeper, 8181)):
            self.assertFalse(allowed(on, O, fetcher, *dst), dst)
        self.assertFalse(allowed(on, "default", {}, O, fetcher, 9404))
        self.assertFalse(self.can(O, fetcher, S, self.landing, 5432), "off: no door for it")

    def test_the_new_collector_when_it_is_on(self):
        on = [p for t in ("storage", "orchestration") for p in r.of_kind(r.render_env("prod+collector", t), "NetworkPolicy")]
        (deployment,) = [d for d in r.of_kind(r.render_env("prod+collector", "orchestration"), "Deployment") if d["metadata"]["name"] == "jobs-collector"]
        collector = deployment["spec"]["template"]["metadata"]["labels"]
        self.assertTrue(allowed(on, O, collector, S, self.landing, 5432))
        self.assertTrue(allowed(on, "monitoring", PROMETHEUS, O, collector, 9405))
        for dst in ((S, self.catalog, 5432), (S, self.lakekeeper, 8181)):
            self.assertFalse(allowed(on, O, collector, *dst), dst)
        self.assertFalse(allowed(on, "default", {}, O, collector, 9405))
        self.assertFalse(self.can(O, collector, S, self.landing, 5432), "off: no door for it")

    def test_nobody_gets_more_than_they_need(self):
        for src_ns, src, dst_ns, dst, port, why in (
            (S, self.landing, S, self.catalog, 5432, "the two databases are separate"),
            (S, self.catalog, S, self.landing, 8000, "the two databases are separate"),
            (C, self.trino, S, self.catalog, 5432, "only Lakekeeper uses the catalog database"),
            (O, WORKFLOW, S, self.catalog, 5432, "only Lakekeeper uses the catalog database"),
            (O, HELPER, S, self.catalog, 5432, "only Lakekeeper uses the catalog database"),
            (O, self.collector, S, self.lakekeeper, 8181, "the collector has no business in the lake"),
            (O, self.collector, C, self.trino, 8080, "the collector has no business in Trino"),
            ("monitoring", PROMETHEUS, S, self.landing, 5432, "metrics only"),
            # a plain allow here would win over the HTTP rule (below) and open every query
            ("monitoring", PROMETHEUS, C, self.trino, 8080, "Trino's metrics only, by the CiliumNetworkPolicy"),
        ):
            self.assertFalse(self.can(src_ns, src, dst_ns, dst, port), why)

    def test_prometheus_may_ask_trino_for_its_numbers_and_nothing_else(self):
        """The CiliumNetworkPolicy, which the evaluator above does not model."""
        seen = 0
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "compute")
            rules = r.of_kind(docs, "CiliumNetworkPolicy")
            self.assertEqual(len(rules), len(r.of_kind(docs, "ServiceMonitor")), f"{env}: one without the other scrapes nothing")
            if not rules:
                continue
            seen += 1
            # alone it would deny every other client
            self.assertIn("trino", [p["metadata"]["name"] for p in r.of_kind(docs, "NetworkPolicy")], env)
            (spec,) = [p["spec"] for p in rules]
            self.assertTrue(matches(spec["endpointSelector"], self.trino))
            (ingress,) = spec["ingress"]
            self.assertEqual(ingress["fromEndpoints"], [{"matchLabels": {
                "io.kubernetes.pod.namespace": "monitoring", **PROMETHEUS}}])
            (to,) = ingress["toPorts"]
            self.assertEqual(to["ports"], [{"port": "8080", "protocol": "TCP"}])
            (http,) = to["rules"]["http"]
            self.assertEqual(set(http), {"method", "path"})
            self.assertEqual(http["method"], "GET")
            path = re.compile(http["path"])
            for ok in ("/metrics", "/metrics?name%5B%5D=a&name%5B%5D=b"):
                self.assertTrue(path.fullmatch(ok), ok)
            for closed in ("/v1/statement", "/metrics/../v1/statement", "/metrics/x", "/metricsx", "/v1/query",
                           "/v1/jmx/mbean", "/v1/status", "/ui/", "/x?/metrics"):
                self.assertFalse(path.fullmatch(closed), closed)
            # the rule's proxy adds x-forwarded-proto: without this setting Trino answers 406
            (config,) = [d for d in r.of_kind(docs, "ConfigMap") if d["metadata"]["name"] == "trino-coordinator"]
            self.assertIn("http-server.process-forwarded=ignore", config["data"]["config.properties"].split())
            (monitor,) = r.of_kind(docs, "ServiceMonitor")
            self.assertEqual(monitor["metadata"]["labels"].get("release"), "monitoring")
            (endpoint,) = monitor["spec"]["endpoints"]
            secrets = {d["metadata"]["name"]: d for d in r.of_kind(docs, "Secret")}
            for key, ref in endpoint["basicAuth"].items():
                self.assertIn(ref["key"], secrets[ref["name"]]["stringData"], key)
        self.assertGreaterEqual(seen, 1)

    def test_each_workload_gets_all_its_rules_at_once(self):
        """Rules of one workload spread over several policies would cut it off
        while they are applied one after the other."""
        for ns, labels, _ in self.services():
            names = [p["metadata"]["name"] for p in self.policies if p["metadata"]["namespace"] == ns
                     and p["spec"]["podSelector"] and matches(p["spec"]["podSelector"], labels)]
            self.assertEqual(len(names), 1, names)
        for p in self.policies:
            if not p["spec"]["podSelector"]:
                self.assertEqual(p["metadata"]["annotations"]["argocd.argoproj.io/sync-wave"], "1")

    def test_a_rule_without_a_source_is_caught(self):
        """The evaluator itself: omitting `from` opens the port to everyone."""
        spec = {"podSelector": {}, "policyTypes": ["Ingress"], "ingress": [{"ports": [{"port": 5432}]}]}
        self.assertTrue(allowed([{"metadata": {"namespace": S}, "spec": spec}], "default", {}, S, {}, 5432))


if __name__ == "__main__":
    unittest.main()
