"""MLClient, the collector, as this repository runs it: its two switches, its database role and password, its Secrets, and the
settings that are only true here.

The program, its image and its chart come from https://github.com/agh-alice/cern-jobs-collector, a dependency of the
orchestration chart, and have their tests there: the command line, the watch script and the probe, the restarter, the
certificate watch, the alerts.

No secret value exists anywhere in this repository: the password, the certificate and the passphrase are Secrets that
ExternalSecrets materialise.
"""

from __future__ import annotations

import json
import re
import unittest


import _render as r

ON = "prod+mlclient"
NS_ORCH = "datalake-orchestration"
NS_STORAGE = "datalake-storage"

CHART = "cern-jobs-collector"
# CPUs a worker node can allocate in total (live, 2026-12-22): a request at or
# above this can never be scheduled.
WORKER_ALLOCATABLE_CPU = 16

DIGEST_PINNED = re.compile(r"^[\w./-]+@sha256:[0-9a-f]{64}$")


def by_name(docs, kind):
    return {d["metadata"]["name"]: d for d in r.of_kind(docs, kind)}


def landing_cluster(docs):
    found = [c for c in r.of_kind(docs, "Cluster") if r.bootstrap(c)["database"] == "mon_data"]
    assert len(found) == 1
    return found[0]


def deployment():
    return by_name(r.render_env(ON, "orchestration"), "Deployment")["mlclient"]


def container(dep):
    """The collector itself (or an only container), not its companion `watch`."""
    (c,) = [c for c in dep["spec"]["template"]["spec"]["containers"] if c["name"] != "watch"]
    return c


def env_of(c):
    return {e["name"]: e for e in c["env"]}


def enabled(env, chart):
    """The merged switch of one chart in one environment."""
    values = r.values_of(chart, r.ENVIRONMENTS[env][chart])
    return (values[CHART] if chart == "orchestration" else values)["mlclient"]["enabled"]


class Gate(unittest.TestCase):
    """One switch per chart. Everything below keys on the MERGED value of each
    environment, not on the environment's name."""

    def test_production_is_on_in_both_charts(self):
        # Switched on 2026-12-22, on the owner's word. Both gates or neither:
        # the collector without its database half cannot log in.
        for chart in ("storage", "orchestration"):
            self.assertIs(enabled("prod", chart), True, chart)

    def test_kind_states_are_always_off(self):
        # no grid certificate on kind, and hack/kind-up.sh provisions neither
        # remote secret: kind's values-kind.yaml states `false` explicitly so
        # that flipping production's gate cannot turn kind on
        for env in ("kind", "kind-no-s3"):
            for chart in ("storage", "orchestration"):
                self.assertIs(enabled(env, chart), False, f"{env}/{chart}")

    def test_the_two_charts_agree_in_every_environment(self):
        # half a switch-on (collector without its database role, or the role
        # without the collector) is a broken state, not an intermediate one
        for env in r.ENVIRONMENTS:
            self.assertEqual(enabled(env, "storage"), enabled(env, "orchestration"), env)

    def test_the_overlay_is_the_enabled_state(self):
        for chart in ("storage", "orchestration"):
            self.assertIs(enabled(ON, chart), True, chart)

    def test_objects_render_exactly_when_enabled(self):
        for env in r.ENVIRONMENTS:
            on = enabled(env, "orchestration")
            orch = r.render_env(env, "orchestration")
            for kind, name in [("Deployment", "mlclient"), ("CronJob", "mlclient-restarter"),
                               ("ServiceAccount", "mlclient-restarter"), ("Role", "mlclient-restarter"),
                               ("RoleBinding", "mlclient-restarter"), ("ExternalSecret", "mlclient-grid"),
                               ("ExternalSecret", "landing-mon-user"), ("Deployment", "mlclient-cert-exporter"),
                               ("ConfigMap", "mlclient-cert-exporter"), ("ServiceAccount", "mlclient-cert-exporter"),
                               ("Service", "mlclient-cert-exporter"), ("ServiceMonitor", "mlclient-cert-exporter"),
                               ("PrometheusRule", "mlclient-cert-exporter")]:
                self.assertEqual(name in by_name(orch, kind), on, f"{env}: {kind}/{name}")
            storage = r.render_env(env, "storage")
            self.assertEqual("landing-mon-user" in by_name(storage, "ExternalSecret"), on, env)
            cluster = landing_cluster(storage)
            roles = [x["name"] for x in cluster["spec"]["managed"]["roles"]]
            self.assertEqual(roles, ["landing_ro", "mon_user"] if on else ["landing_ro"], env)
            self.assertEqual("secret" in r.bootstrap(cluster), on, env)

    def test_enabled_without_external_secrets_fails_the_render(self):
        # a Deployment whose Secrets nothing materialises would crash-loop
        with self.assertRaises(AssertionError):
            r.render("orchestration", ("values.yaml",), ("externalSecrets.enabled=false",))


class Collector(unittest.TestCase):
    """What the chart is told, against what is only true here."""

    def test_the_database_is_the_landing_cluster_and_the_user_its_owner(self):
        # the chart cannot know these names; hack/recover_database.py changes both together
        storage = r.values_of("storage", ["values.yaml"])
        database = r.values_of("orchestration", ["values.yaml"])[CHART]["database"]
        self.assertEqual(database["host"], f"{storage['landingDb']['name']}-rw.{NS_STORAGE}.svc")
        self.assertEqual(database["user"], storage["landingDb"]["owner"])
        self.assertEqual(database["name"], "mon_data")
        e = env_of(container(deployment()))
        self.assertEqual((e["POSTGRES_HOST"]["value"], e["POSTGRES_PORT"]["value"], e["POSTGRES_DB"]["value"], e["POSTGRES_USER"]["value"]),
                         (database["host"], "5432", "mon_data", database["user"]))

    def test_the_secrets_are_the_ones_that_external_secrets_make(self):
        docs = r.render_env(ON, "orchestration")
        made = {(name, d["secretKey"]) for name, es in by_name(docs, "ExternalSecret").items() for d in es["spec"].get("data", [])}
        used = set()
        for name in ("mlclient", "mlclient-cert-exporter"):
            pod = by_name(docs, "Deployment")[name]["spec"]["template"]["spec"]
            for c in pod["containers"] + pod.get("initContainers", []):
                used |= {(e["valueFrom"]["secretKeyRef"]["name"], e["valueFrom"]["secretKeyRef"]["key"]) for e in c.get("env", []) if "valueFrom" in e}
            used |= {(v["secret"]["secretName"], i["key"]) for v in pod["volumes"] if "secret" in v for i in v["secret"]["items"]}
        self.assertEqual(used, {("landing-mon-user", "password")} | {("mlclient-grid", k) for k in ("usercert.pem", "userkey.pem", "pem-passphrase")})
        self.assertLessEqual(used, made)

    def test_psql_is_that_of_the_database(self):
        (init,) = deployment()["spec"]["template"]["spec"]["initContainers"]
        self.assertEqual(init["image"], landing_cluster(r.render_env(ON, "storage"))["spec"]["imageName"])

    def test_every_image_is_pinned_by_digest(self):
        for env in ("prod", "prod+mlclient", "prod+collector"):
            for d in r.of_kind(r.render_env(env, "orchestration"), "Deployment") + r.of_kind(r.render_env(env, "orchestration"), "CronJob"):
                spec = d["spec"]["template"]["spec"] if d["kind"] == "Deployment" else d["spec"]["jobTemplate"]["spec"]["template"]["spec"]
                for c in spec["containers"] + spec.get("initContainers", []):
                    if (env, d["metadata"]["name"]) == ("prod+collector", "jobs-collector"):
                        continue  # the image that contains it comes with the change that switches it on
                    self.assertRegex(c["image"], r"@sha256:[0-9a-f]{64}$", d["metadata"]["name"])

    def test_resources_fit_a_worker_node(self):
        resources = container(deployment())["resources"]
        self.assertLess(int(resources["limits"]["cpu"]), WORKER_ALLOCATABLE_CPU, "must not be able to take a whole node")
        # Not V1's 8.1: with -XX:+DisableExplicitGC, 99% of two hours were below 2.1 CPUs here (2026-12-23).
        self.assertGreater(float(resources["requests"]["cpu"]), 2.1, "below what the collector was measured to use")
        self.assertLess(float(resources["requests"]["cpu"]), WORKER_ALLOCATABLE_CPU - 1, "would never schedule on a worker node")

    def test_it_keeps_the_names_it_had_before_the_chart(self):
        """The labels by which the Deployments find their pods, which cannot be changed, and by which the storage chart lets them in."""
        deployments = by_name(r.render_env("prod", "orchestration"), "Deployment")
        for name in ("mlclient", "job-details-fetcher", "mlclient-cert-exporter"):
            self.assertEqual(deployments[name]["spec"]["selector"], {"matchLabels": {"app": name}})
            self.assertEqual(deployments[name]["spec"]["template"]["metadata"]["labels"], {"app": name})
        self.assertIn("mlclient-restarter", by_name(r.render_env("prod", "orchestration"), "CronJob"))


class Alerts(unittest.TestCase):
    """The chart's own, tested there. Here: that the platform's Prometheus adopts them, and what only we know."""

    def test_the_platforms_prometheus_adopts_them(self):
        docs = r.render_env("prod", "orchestration")
        for kind in ("ServiceMonitor", "PrometheusRule"):
            for name in ("job-details-fetcher", "mlclient-cert-exporter"):
                self.assertEqual(by_name(docs, kind)[name]["metadata"]["labels"]["release"], "monitoring", f"{kind}/{name}")

    def test_the_alerts_on_the_certificate_say_where_it_is_replaced_here(self):
        rule = by_name(r.render_env("prod", "orchestration"), "PrometheusRule")["mlclient-cert-exporter"]
        alerts = {a["alert"]: a["annotations"]["description"] for g in rule["spec"]["groups"] for a in g["rules"]}
        for name in ("GridCertificateExpiresInAMonth", "GridCertificateExpiresInAWeek"):
            for word in ("CERN CA portal", "same DN", "mlclient-grid", "eso-secret-source-datalake", "Generation 1"):
                self.assertIn(word, alerts[name], name)


class ExternalSecrets(unittest.TestCase):
    def es(self, chart, name):
        return by_name(r.render_env(ON, chart), "ExternalSecret")[name]

    def check_common(self, es, ns, name):
        self.assertEqual(es["metadata"]["namespace"], ns)
        spec = es["spec"]
        self.assertEqual(spec["secretStoreRef"], {"name": "datalake", "kind": "ClusterSecretStore"})
        self.assertEqual(spec["refreshInterval"], "1h")
        self.assertEqual(spec["target"]["name"], name)
        self.assertEqual(spec["target"]["deletionPolicy"], "Retain")
        # API-server defaults written out so Argo shows no drift (live-verified
        # on the production `landing-ro` ExternalSecret)
        self.assertEqual(spec["target"]["creationPolicy"], "Owner")
        for d in spec["data"]:
            for field, default in (("conversionStrategy", "Default"), ("decodingStrategy", "None"), ("metadataPolicy", "None")):
                self.assertEqual(d["remoteRef"][field], default, d["secretKey"])

    def test_grid_secret_carries_gen1s_three_keys_from_one_remote_secret(self):
        es = self.es("orchestration", "mlclient-grid")
        self.check_common(es, NS_ORCH, "mlclient-grid")
        got = {d["secretKey"]: (d["remoteRef"]["key"], d["remoteRef"]["property"]) for d in es["spec"]["data"]}
        self.assertEqual(got, {k: ("mlclient-grid", k) for k in ("usercert.pem", "userkey.pem", "pem-passphrase")})

    def test_db_password_in_the_orchestration_namespace(self):
        es = self.es("orchestration", "landing-mon-user")
        self.check_common(es, NS_ORCH, "landing-mon-user")
        got = {d["secretKey"]: (d["remoteRef"]["key"], d["remoteRef"]["property"]) for d in es["spec"]["data"]}
        self.assertEqual(got, {"password": ("landing-mon-user", "password")})

    def test_storage_copy_is_basic_auth_labelled_for_cnpg_reload(self):
        es = self.es("storage", "landing-mon-user")
        self.check_common(es, NS_STORAGE, "landing-mon-user")
        tmpl = es["spec"]["target"]["template"]
        self.assertEqual(tmpl["type"], "kubernetes.io/basic-auth")
        self.assertEqual(tmpl["metadata"]["labels"], {"cnpg.io/reload": "true"})
        self.assertEqual(tmpl["engineVersion"], "v2")
        self.assertEqual(tmpl["mergePolicy"], "Replace")
        self.assertEqual(tmpl["data"]["username"], "mon_user")
        got = {d["secretKey"]: (d["remoteRef"]["key"], d["remoteRef"]["property"]) for d in es["spec"]["data"]}
        self.assertEqual(got, {"password": ("landing-mon-user", "password")})


class OwnerRole(unittest.TestCase):
    """mon_user is the database owner CNPG creates at bootstrap
    (`CREATE ROLE mon_user LOGIN`, pkg/management/postgres/initdb.go,
    release-1.30). Bringing it under spec.managed.roles is accepted by the
    webhook (only postgres, streaming_replica, cnpg_* and pg_* are reserved)
    and is what CNPG's own sample cluster-example-with-roles.yaml does with
    `app`. Role attributes are reconciled to the spec with the CREATE ROLE
    defaults for everything omitted, so `login: true` MUST be stated: omitted
    it is false and CNPG would ALTER the owner to NOLOGIN."""

    def cluster(self):
        return landing_cluster(r.render_env(ON, "storage"))

    def role(self):
        roles = {x["name"]: x for x in self.cluster()["spec"]["managed"]["roles"]}
        self.assertEqual(set(roles), {"landing_ro", "mon_user"})
        return roles["mon_user"]

    def test_attributes_keep_the_bootstrap_owner_exactly_as_it_is(self):
        role = self.role()
        self.assertEqual(role["ensure"], "present")
        self.assertIs(role["login"], True, "omitted login defaults to false: CNPG would make the owner NOLOGIN")
        # the CRD defaults, written out so the rendered object equals the live one
        self.assertIs(role["inherit"], True)
        self.assertEqual(role["connectionLimit"], -1)
        # nothing that could widen or narrow the owner: no superuser/createdb/
        # createrole/replication/bypassrls, no memberships, no expiry
        self.assertLessEqual(set(role), {"name", "ensure", "comment", "login", "inherit", "connectionLimit", "passwordSecret"})

    def test_role_is_the_bootstrap_owner(self):
        c = self.cluster()
        self.assertEqual(self.role()["name"], r.bootstrap(c)["owner"])
        self.assertEqual(r.bootstrap(c)["owner"], "mon_user")

    def test_one_password_source_for_both_cnpg_writers(self):
        # CNPG has TWO writers for the owner's password: the role synchronizer
        # (managed.roles[].passwordSecret) and the instance manager's own
        # owner-password reconciler, which applies the application secret
        # (bootstrap.initdb.secret, else `<cluster>-app`) whenever its in-memory
        # cache is empty, i.e. after every instance-manager start and
        # failover. Both must point at the same Secret or a restart briefly
        # resets the password to the stale `<cluster>-app` one.
        c = self.cluster()
        self.assertEqual(self.role()["passwordSecret"], {"name": "landing-mon-user"})
        self.assertEqual(r.bootstrap(c)["secret"], {"name": "landing-mon-user"})

    def test_landing_ro_is_untouched(self):
        ro = {x["name"]: x for x in self.cluster()["spec"]["managed"]["roles"]}["landing_ro"]
        self.assertEqual(ro["passwordSecret"], {"name": "landing-ro"})
        self.assertEqual(ro["inRoles"], ["pg_read_all_data"])


class NoSecretMaterial(unittest.TestCase):
    """Nothing secret-shaped in any render of the enabled state, nor in the
    repository's chart sources."""

    FORBIDDEN = (
        re.compile(r"-----BEGIN"),
        re.compile(r"PRIVATE KEY"),
        re.compile(r"BEGIN CERTIFICATE"),
        re.compile(r"LS0tLS1CRUdJTi"),  # base64 of "-----BEGIN"
        re.compile(r"MII[A-Za-z0-9+/]{40,}"),  # DER/PEM body
    )
    SECRET_ENV = re.compile(r"PASS|SECRET|TOKEN|KEY|CRED", re.I)

    def test_no_pem_or_key_material_in_any_rendered_document(self):
        for chart in r.CHARTS:
            for d in r.render_env(ON, chart):
                text = json.dumps(d)
                for pat in self.FORBIDDEN:
                    self.assertIsNone(pat.search(text), f"{chart}: {d['kind']}/{d['metadata']['name']} matches {pat.pattern}")

    def test_no_secret_object_is_rendered_by_the_new_templates(self):
        off = {(d["kind"], d["metadata"]["name"]) for d in r.render("orchestration", ("values.yaml",), tuple(f"{CHART}.{part}.enabled=false" for part in ("mlclient", "fetcher", "certificateWatch")))}
        on = {(d["kind"], d["metadata"]["name"]) for d in r.render_env(ON, "orchestration")}
        self.assertEqual([k for k, _ in on - off if k == "Secret"], [])
        self.assertNotIn("Secret", {k for k, _ in on})
        off_s = {(d["kind"], d["metadata"]["name"]) for d in r.render("storage", ("values.yaml",), ("mlclient.enabled=false", "fetcher.enabled=false"))}
        on_s = {(d["kind"], d["metadata"]["name"]) for d in r.render_env(ON, "storage")}
        self.assertEqual([k for k, _ in on_s - off_s if k == "Secret"], [])

    def test_every_secret_looking_env_var_is_a_secretkeyref(self):
        for d in r.render_env(ON, "orchestration"):
            if d["kind"] not in ("Deployment", "CronJob"):
                continue
            tpl = d["spec"]["template"] if d["kind"] == "Deployment" else d["spec"]["jobTemplate"]["spec"]["template"]
            for c in tpl["spec"]["containers"]:
                for e in c.get("env", []):
                    if self.SECRET_ENV.search(e["name"]):
                        self.assertIn("secretKeyRef", e.get("valueFrom", {}), f"{d['metadata']['name']}: {e['name']} is a literal")

    def test_chart_sources_carry_no_pem_or_key_material(self):
        for chart in r.CHARTS:
            for p in sorted(r.chart_dir(chart).rglob("*")):
                if p.is_file() and p.suffix in {".yaml", ".tpl", ".txt", ""} and "charts" not in p.parts:
                    text = p.read_text(errors="replace")
                    for pat in self.FORBIDDEN:
                        self.assertIsNone(pat.search(text), f"{p.relative_to(r.REPO_ROOT)} matches {pat.pattern}")


if __name__ == "__main__":
    unittest.main()
