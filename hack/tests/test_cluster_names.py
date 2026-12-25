"""The two CloudNativePG cluster names are ONE value each
(`landingDb.name` / `lakekeeperDb.name` in envs/prod/storage/values.yaml)
and everything derived from them must follow: services `<cluster>-rw/-ro`,
the `<cluster>-app` credentials secret, PodMonitor names (the Prometheus
`job` label is `<namespace>/<podmonitor-name>`), the alert `job=` selectors
and `cluster` labels, Lakekeeper's DB connection, and Trino's landing host.

Production uses `landing` and `catalog`, deliberately NOT the old
`mon-data` / `lakekeeper-db`: those objects exist on the production
cluster, are broken, and cannot be deleted without the owner's consent, so
new names let the deployment create fresh clusters beside them. Nothing may
still reference the old names.

Two places cannot be templated from the one value -- the Lakekeeper
subchart does not `tpl` its externalDatabase.* keys, and the compute tier is
a separate chart -- so they hold literals/derived strings and THESE TESTS are
the guard that they still point at a rendered Cluster.
"""

from __future__ import annotations

import base64
import re
import unittest

import _render as r

# `lakekeeper-db-migration-1` is the Lakekeeper chart's own Job name, not
# our Cluster: the lookahead keeps it from being a false positive.
OLD_NAME_PATTERNS = (r"mon-data", r"lakekeeper-db(?!-migration)")
NS = "datalake-storage"


def cluster_names(env):
    out = {}
    for c in r.of_kind(r.render_env(env, "storage"), "Cluster"):
        db = r.bootstrap(c)["database"]
        out["landing" if db == "mon_data" else "catalog"] = c["metadata"]["name"]
    return out


class Names(unittest.TestCase):
    def test_production_names(self):
        # `-b`, `-c`, ... after a recovery (hack/recover_database.py).
        for database, name in cluster_names("prod").items():
            self.assertRegex(name, rf"^{database}(-[a-z0-9-]+)?$")

    def test_every_environment_uses_the_same_names(self):
        for env in r.ENVIRONMENTS:
            self.assertEqual(cluster_names(env), cluster_names("prod"), env)

    def test_the_names_are_one_value_each(self):
        vals = r.values_of("storage", ["values.yaml"])
        self.assertEqual({"landing": vals["landingDb"]["name"], "catalog": vals["lakekeeperDb"]["name"]}, cluster_names("prod"))

    def test_database_name_inside_stays_mon_data(self):
        for env in r.ENVIRONMENTS:
            dbs = {r.bootstrap(c)["database"] for c in r.of_kind(r.render_env(env, "storage"), "Cluster")}
            self.assertEqual(dbs, {"mon_data", "lakekeeper"}, env)

    def test_old_names_appear_nowhere_in_any_render(self):
        for env in r.ENVIRONMENTS:
            for chart in r.CHARTS:
                text = repr(r.render_env(env, chart))
                # also decode Secret data (Lakekeeper's config is base64)
                for d in r.render_env(env, chart):
                    for v in (d.get("data") or {}).values():
                        try:
                            text += base64.b64decode(v, validate=True).decode()
                        except Exception:  # noqa: BLE001 -- not base64, already covered by repr()
                            pass
                for pattern in OLD_NAME_PATTERNS:
                    hits = sorted(set(re.findall(r".{0,40}" + pattern + r".{0,40}", text)))
                    self.assertEqual(hits, [], f"{env}/{chart}: still references the old cluster name {pattern!r}")


class MonitoringFollowsTheName(unittest.TestCase):
    def test_podmonitor_per_cluster_named_and_selecting_the_cluster(self):
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "storage")
            clusters = {c["metadata"]["name"] for c in r.of_kind(docs, "Cluster")}
            pms = {p["metadata"]["name"]: p for p in r.of_kind(docs, "PodMonitor")
                   if p["metadata"]["name"] != "lakekeeper"}  # the program's, not a database's: below
            # the Prometheus `job` label is <namespace>/<podmonitor-name>; the
            # alert selectors rely on it equalling the Cluster name.
            self.assertEqual(set(pms), clusters, env)
            for name, pm in pms.items():
                self.assertEqual(pm["spec"]["selector"]["matchLabels"], {"cnpg.io/cluster": name}, f"{env}/{name}")
                self.assertEqual(pm["metadata"]["labels"].get("release"), "monitoring")

    def test_lakekeeper_podmonitor_finds_lakekeeper(self):
        # a selector or port name that matches nothing fails silently: Prometheus just has no target
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "storage")
            pm = {p["metadata"]["name"]: p for p in r.of_kind(docs, "PodMonitor")}["lakekeeper"]
            self.assertEqual(pm["metadata"]["labels"].get("release"), "monitoring")
            wanted = pm["spec"]["selector"]["matchLabels"]
            [endpoint] = pm["spec"]["podMetricsEndpoints"]
            # the program's own `endpoint` label (the route) must win over the target's
            self.assertIs(endpoint.get("honorLabels"), True, env)
            found = [d["metadata"]["name"] for d in r.of_kind(docs, "Deployment")
                     if wanted.items() <= d["spec"]["template"]["metadata"]["labels"].items()
                     for c in d["spec"]["template"]["spec"]["containers"]
                     if endpoint["port"] in [p.get("name") for p in c.get("ports", [])]]
            self.assertEqual(found, ["lakekeeper"], env)

    def test_alert_selectors_and_labels_follow_the_cluster_names(self):
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "storage")
            clusters = {c["metadata"]["name"] for c in r.of_kind(docs, "Cluster")}
            (rule,) = [d for d in r.of_kind(docs, "PrometheusRule") if d["metadata"]["name"] == "datalake-alerts"]
            jobs, cluster_labels = set(), set()
            for group in rule["spec"]["groups"]:
                for alert in group["rules"]:
                    if alert["alert"] == "DiskFullInThreeWeeks":
                        continue  # every volume in the namespace, whatever the clusters are called
                    found = re.findall(r'job="([^"]+)"', alert["expr"])
                    # WALArchivingOff asks no metric: it says what is in Git.
                    self.assertTrue(found or alert["expr"] == "vector(1)", f"{env}: alert {alert['alert']} has no job= selector")
                    jobs.update(found)
                    cluster_labels.add(alert["labels"]["cluster"])
                    self.assertNotIn("mon-data", alert["annotations"]["summary"])
            self.assertTrue(jobs <= {f"{NS}/{c}" for c in clusters}, f"{env}: {jobs} vs {clusters}")
            self.assertTrue(cluster_labels <= clusters, f"{env}: {cluster_labels} vs {clusters}")
            self.assertIn(f"{NS}/{cluster_names(env)['landing']}", jobs, f"{env}: the xid-age alert must select the landing job")


class ConnectionsFollowTheName(unittest.TestCase):
    def test_lakekeeper_db_connection_points_at_the_catalog_cluster(self):
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "storage")
            catalog = cluster_names(env)["catalog"]
            cfg = {}
            for s in r.of_kind(docs, "Secret"):
                if s["metadata"]["name"].endswith("config-envs"):
                    cfg = {k: base64.b64decode(v).decode() for k, v in s["data"].items()}
            self.assertEqual(cfg["LAKEKEEPER__PG_HOST_R"], f"{catalog}-rw.{NS}.svc", env)
            self.assertEqual(cfg["LAKEKEEPER__PG_HOST_W"], f"{catalog}-rw.{NS}.svc", env)
            self.assertEqual(cfg["LAKEKEEPER__PG_DATABASE"], "lakekeeper", env)
            secret_names = set()
            for d in r.of_kind(docs, "Deployment") + r.of_kind(docs, "Job"):
                spec = d["spec"]["template"]["spec"]
                for c in spec.get("containers", []) + spec.get("initContainers", []):
                    for e in c.get("env", []):
                        ref = (e.get("valueFrom") or {}).get("secretKeyRef")
                        if e["name"] in ("LAKEKEEPER__PG_USER", "LAKEKEEPER__PG_PASSWORD") and ref:
                            secret_names.add(ref["name"])
            self.assertEqual(secret_names, {f"{catalog}-app"}, f"{env}: Lakekeeper DB credentials secret")

    def test_trino_landing_host_points_at_the_landing_cluster(self):
        for env in r.ENVIRONMENTS:
            landing = cluster_names(env)["landing"]
            cm = [d for d in r.of_kind(r.render_env(env, "compute"), "ConfigMap") if d["metadata"]["name"].endswith("catalog")][0]
            props = cm["data"]["landing.properties"]
            self.assertIn(f"jdbc:postgresql://{landing}-rw.{NS}.svc:5432/mon_data", props, env)

    def test_orchestration_env_contract_documents_the_landing_host(self):
        # PG_URL is provisioned out-of-band (remote secret), but the values
        # file documents its shape -- keep that documentation on the new name.
        text = (r.chart_dir("orchestration") / "values.yaml").read_text()
        self.assertIn(f"@{cluster_names('prod')['landing']}-rw.datalake-storage:5432/mon_data", text)


if __name__ == "__main__":
    unittest.main()
