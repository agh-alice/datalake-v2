"""Who may connect to our pods, evaluated from the rendered NetworkPolicies.

A small evaluator of the NetworkPolicy semantics used here (ingress only,
matchLabels, `Exists`, numeric ports) answers "can X reach Y on port P", so the
tests state access in plain terms and fail whether a rule is missing, too wide,
or selects nothing because a label or cluster name changed. The same table was
checked with real connections on kind, 2026-12-22, including re-cloning a
destroyed replica with the policies on.
"""

from __future__ import annotations

import unittest

import _render as r

TIERS = ("storage", "compute", "orchestration")
LANDING = {"cnpg.io/cluster": "landing", "cnpg.io/podRole": "instance"}
CATALOG = {"cnpg.io/cluster": "catalog", "cnpg.io/podRole": "instance"}
LAKEKEEPER = {"app.kubernetes.io/name": "lakekeeper"}
S, C, O = "datalake-storage", "datalake-compute", "datalake-orchestration"


def matches(selector: dict | None, labels: dict) -> bool:
    selector = selector or {}
    return all(labels.get(k) == v for k, v in (selector.get("matchLabels") or {}).items()) and all(
        e["operator"] == "Exists" and e["key"] in labels for e in selector.get("matchExpressions") or []
    )


def policies():
    return [p for t in TIERS for p in r.of_kind(r.render_env("prod", t), "NetworkPolicy")]


def allowed(src_ns: str, src: dict, dst_ns: str, dst: dict, port: int) -> bool:
    selecting = [p for p in policies() if p["metadata"]["namespace"] == dst_ns and matches(p["spec"]["podSelector"], dst)]
    if not selecting:
        return True  # not isolated
    for p in selecting:
        for rule in p["spec"].get("ingress") or []:
            if rule.get("ports") and port not in [x["port"] for x in rule["ports"]]:
                continue
            for peer in rule.get("from") or [{}]:
                ns_ok = (matches(peer["namespaceSelector"], {"kubernetes.io/metadata.name": src_ns})
                         if "namespaceSelector" in peer else src_ns == dst_ns)
                if ns_ok and matches(peer.get("podSelector"), src):
                    return True
    return False


class NetworkPolicies(unittest.TestCase):
    def test_every_tier_denies_by_default(self):
        for ns in (S, C, O):
            self.assertFalse(allowed("default", {}, ns, {"any": "pod"}, 1234), ns)

    def test_strangers_reach_nothing(self):
        for ns, labels in (("default", {}), ("vc-someone", {"app": "x"}), ("argo-workflows", {})):
            for dst_ns, dst, port in ((S, LANDING, 5432), (S, CATALOG, 5432), (S, LAKEKEEPER, 8181), (C, {}, 8080)):
                self.assertFalse(allowed(ns, labels, dst_ns, dst, port), (ns, dst, port))

    def test_what_has_to_work(self):
        for src_ns, src, dst_ns, dst, port, why in (
            (C, {}, S, LANDING, 5432, "Trino reads landing"),
            (O, {}, S, LANDING, 5432, "ingest, retention, the collector"),
            (C, {}, S, LAKEKEEPER, 8181, "Trino reads the lake"),
            (O, {}, S, LAKEKEEPER, 8181, "ingest writes the lake"),
            (O, {}, C, {}, 8080, "maintenance and freshness go through Trino"),
            (S, LAKEKEEPER, S, CATALOG, 5432, "Lakekeeper's own database"),
            (S, LANDING, S, LANDING, 5432, "replication"),
            (S, {"cnpg.io/cluster": "landing", "cnpg.io/jobRole": "join"}, S, LANDING, 5432, "cloning a new replica"),
            (S, CATALOG, S, CATALOG, 8000, "instance status"),
            ("cnpg-system", {}, S, LANDING, 8000, "the operator"),
            ("monitoring", {}, S, CATALOG, 9187, "database metrics"),
        ):
            self.assertTrue(allowed(src_ns, src, dst_ns, dst, port), why)

    def test_only_lakekeeper_reaches_the_catalog_database(self):
        for ns in (C, O, "monitoring"):
            self.assertFalse(allowed(ns, {}, S, CATALOG, 5432), ns)


if __name__ == "__main__":
    unittest.main()
