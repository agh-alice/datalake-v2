"""MLClient, the inherited collector, as this repository has it: off since the new collector writes job_info, its switches, the
database role and password and the Secrets that the other programs need although they bear its name, the way back, and the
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
BESIDE = "prod+mlclient-beside"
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


def orchestration_names(env):
    return {(d["kind"], d["metadata"]["name"]) for d in r.render_env(env, "orchestration")}


def secrets_used(docs, name):
    """{(Secret, key)} that the pods of one Deployment read."""
    pod = by_name(docs, "Deployment")[name]["spec"]["template"]["spec"]
    used = set()
    for c in pod["containers"] + pod.get("initContainers", []):
        used |= {(e["valueFrom"]["secretKeyRef"]["name"], e["valueFrom"]["secretKeyRef"]["key"]) for e in c.get("env", []) if "valueFrom" in e}
    return used | {(v["secret"]["secretName"], i["key"]) for v in pod["volumes"] if "secret" in v for i in v["secret"]["items"]}


def container(dep):
    """The collector itself (or an only container), not its companion `watch`."""
    (c,) = [c for c in dep["spec"]["template"]["spec"]["containers"] if c["name"] != "watch"]
    return c


def env_of(c):
    return {e["name"]: e for e in c["env"]}


def storage_switches(env):
    """The merged `mlclient` of the storage chart in one environment."""
    return r.values_of("storage", r.ENVIRONMENTS[env]["storage"])["mlclient"]


def user(env):
    """Whether the database has MLClient's user with its password: the fetcher and the new collector log in as it, too."""
    return storage_switches(env)["enabled"]


def running(env):
    """Whether the program runs, by the orchestration chart."""
    return r.values_of("orchestration", r.ENVIRONMENTS[env]["orchestration"])[CHART]["mlclient"]["enabled"]


class Gate(unittest.TestCase):
    """One switch in the orchestration chart, and its twin `mlclient.running` in the storage chart, whose `mlclient.enabled`
    is the database's user. Everything below keys on the MERGED value of each environment, not on the environment's name."""

    def test_production_has_it_off_and_keeps_its_user(self):
        # Switched off with this test on the owner's word only: the CPU use over time (monitor_s_*) has no other writer.
        # Whoever brings it back changes this test in the same commit (docs/runbooks/mlclient.md).
        self.assertIs(running("prod"), False)
        self.assertIs(storage_switches("prod")["running"], False)
        self.assertIs(user("prod"), True, "the fetcher and the new collector would lose their password")

    def test_kind_states_are_always_off(self):
        # no grid certificate on kind, and hack/kind-up.sh provisions neither
        # remote secret: kind's values-kind.yaml states `false` explicitly so
        # that flipping production's gate cannot turn kind on
        for env in ("kind", "kind-no-s3"):
            self.assertIs(running(env), False, env)
            self.assertIs(storage_switches(env)["running"], False, env)
            self.assertIs(user(env), False, env)

    def test_the_two_charts_agree_in_every_environment(self):
        # half a switch-on (MLClient without its door into the database, or the
        # other way round) is a broken state, not an intermediate one
        for env in r.ENVIRONMENTS:
            self.assertEqual(storage_switches(env)["running"], running(env), env)
            if running(env):
                self.assertIs(user(env), True, f"{env}: it cannot log in without its user")

    def test_both_ways_back_are_the_enabled_state(self):
        for env in (ON, BESIDE):
            self.assertEqual((running(env), storage_switches(env)["running"], user(env)), (True, True, True), env)

    def test_the_way_back_is_its_two_switches(self):
        # one commit: nothing else has to change for MLClient to run beside the new collector again
        for chart, switch in (("orchestration", f"{CHART}.mlclient.enabled=true"), ("storage", "mlclient.running=true")):
            self.assertEqual(r.render(chart, ("values.yaml",), (switch,)), r.render_env(BESIDE, chart), chart)
        self.assertNotIn("JOB_INFO", r.values_of("orchestration", ["values-mlclient-beside.yaml"])[CHART].get("collector", {}))

    def test_the_programs_objects_render_exactly_when_it_runs(self):
        program = {("Deployment", "mlclient"), ("ConfigMap", "mlclient-jdbc"), ("ConfigMap", "mlclient-watch"),
                   ("CronJob", "mlclient-restarter"), ("ServiceAccount", "mlclient-restarter"), ("Role", "mlclient-restarter"),
                   ("RoleBinding", "mlclient-restarter")}
        for env in r.ENVIRONMENTS:
            self.assertEqual(program & orchestration_names(env), program if running(env) else set(), env)

    def test_what_the_other_programs_need_stays_without_it(self):
        # these bear MLClient's name and serve the fetcher and the new collector: everywhere but on kind, MLClient or not
        shared = {("ExternalSecret", "mlclient-grid"), ("ExternalSecret", "landing-mon-user"),
                  *((kind, "mlclient-cert-exporter") for kind in ("Deployment", "ConfigMap", "ServiceAccount", "Service",
                                                                   "ServiceMonitor", "PrometheusRule", "NetworkPolicy"))}
        for env in r.ENVIRONMENTS:
            kind = env.startswith("kind")
            self.assertEqual(shared & orchestration_names(env), set() if kind else shared, env)

    def test_the_database_keeps_its_user_without_it(self):
        for env in r.ENVIRONMENTS:
            on = user(env)
            storage = r.render_env(env, "storage")
            self.assertEqual("landing-mon-user" in by_name(storage, "ExternalSecret"), on, env)
            cluster = landing_cluster(storage)
            roles = [x["name"] for x in cluster["spec"]["managed"]["roles"]]
            self.assertEqual(roles, ["landing_ro", "mon_user"] if on else ["landing_ro"], env)
            self.assertEqual("secret" in r.bootstrap(cluster), on, env)

    def test_the_certificate_does_not_hang_on_it(self):
        # nor on the watch of its expiry: the fetcher reads it
        docs = r.render("orchestration", ("values.yaml",), (f"{CHART}.certificateWatch.enabled=false",))
        self.assertIn("mlclient-grid", by_name(docs, "ExternalSecret"))

    def test_enabled_without_external_secrets_fails_the_render(self):
        # a Deployment whose Secrets nothing materialises would crash-loop
        with self.assertRaises(AssertionError):
            r.render("orchestration", ("values.yaml",), ("externalSecrets.enabled=false",))

    def test_running_without_its_user_fails_the_render(self):
        with self.assertRaisesRegex(AssertionError, "mlclient.running needs mlclient.enabled"):
            r.render("storage", ("values.yaml",), ("mlclient.enabled=false", "mlclient.running=true"))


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
        every = {("landing-mon-user", "password")} | {("mlclient-grid", k) for k in ("usercert.pem", "userkey.pem", "pem-passphrase")}
        for env, programs in ((ON, ("mlclient", "mlclient-cert-exporter")), ("prod", ("job-details-fetcher", "jobs-collector", "mlclient-cert-exporter"))):
            docs = r.render_env(env, "orchestration")
            made = {(name, d["secretKey"]) for name, es in by_name(docs, "ExternalSecret").items() for d in es["spec"].get("data", [])}
            used = set().union(*(secrets_used(docs, name) for name in programs))
            self.assertEqual(used, every, env)
            self.assertLessEqual(used, made, env)

    def test_psql_is_that_of_the_database(self):
        (init,) = deployment()["spec"]["template"]["spec"]["initContainers"]
        self.assertEqual(init["image"], landing_cluster(r.render_env(ON, "storage"))["spec"]["imageName"])

    def test_every_image_is_pinned_by_digest(self):
        for env in ("prod", "prod+mlclient"):
            for d in r.of_kind(r.render_env(env, "orchestration"), "Deployment") + r.of_kind(r.render_env(env, "orchestration"), "CronJob"):
                spec = d["spec"]["template"]["spec"] if d["kind"] == "Deployment" else d["spec"]["jobTemplate"]["spec"]["template"]["spec"]
                for c in spec["containers"] + spec.get("initContainers", []):
                    self.assertRegex(c["image"], r"@sha256:[0-9a-f]{64}$", d["metadata"]["name"])

    def test_resources_fit_a_worker_node(self):
        resources = container(deployment())["resources"]
        self.assertLess(int(resources["limits"]["cpu"]), WORKER_ALLOCATABLE_CPU, "must not be able to take a whole node")
        # Not V1's 8.1: with -XX:+DisableExplicitGC, 99% of two hours were below 2.1 CPUs here (2026-12-23).
        self.assertGreater(float(resources["requests"]["cpu"]), 2.1, "below what the collector was measured to use")
        self.assertLess(float(resources["requests"]["cpu"]), WORKER_ALLOCATABLE_CPU - 1, "would never schedule on a worker node")

    def test_it_keeps_the_names_it_had_before_the_chart(self):
        """The labels by which the Deployments find their pods, which cannot be changed, and by which the storage chart lets them in."""
        for env, names in (("prod", ("job-details-fetcher", "mlclient-cert-exporter")), (BESIDE, ("mlclient", "job-details-fetcher"))):
            deployments = by_name(r.render_env(env, "orchestration"), "Deployment")
            for name in names:
                self.assertEqual(deployments[name]["spec"]["selector"], {"matchLabels": {"app": name}})
                self.assertEqual(deployments[name]["spec"]["template"]["metadata"]["labels"], {"app": name})
        self.assertIn("mlclient-restarter", by_name(r.render_env(BESIDE, "orchestration"), "CronJob"))

    def test_the_fetcher_leaves_running_jobs_alone_only_without_it(self):
        # without MLClient's reports every running job is silent: asked again and again they would be too many
        # (decision 10 of cern-jobs-collector)
        for env in r.ENVIRONMENTS:
            deployments = by_name(r.render_env(env, "orchestration"), "Deployment")
            if "job-details-fetcher" not in deployments:
                continue
            (c,) = [c for c in deployments["job-details-fetcher"]["spec"]["template"]["spec"]["containers"] if c["name"] == "fetcher"]
            seconds = env_of(c).get("RUNNING_ASK_SECONDS", {}).get("value")
            self.assertEqual(seconds, None if running(env) else "3600", env)


class Alerts(unittest.TestCase):
    """The chart's own, tested there. Here: that the platform's Prometheus adopts them, and what only we know."""

    def test_the_platforms_prometheus_adopts_them(self):
        docs = r.render_env("prod", "orchestration")
        for kind in ("ServiceMonitor", "PrometheusRule"):
            for name in ("job-details-fetcher", "jobs-collector", "mlclient-cert-exporter"):
                self.assertEqual(by_name(docs, kind)[name]["metadata"]["labels"]["release"], "monitoring", f"{kind}/{name}")

    def test_somebody_watches_whoever_writes_job_info(self):
        # Without MLClient there is no LandingWritesStalled (hack/tests/test_alert_rules.py): these, of the new collector's
        # chart and tested there, take its place.
        rule = by_name(r.render_env("prod", "orchestration"), "PrometheusRule")["jobs-collector"]
        alerts = {a["alert"] for g in rule["spec"]["groups"] for a in g["rules"]}
        self.assertLessEqual({"JobsCollectorGone", "JobsCollectorDeaf", "JobsCollectorBehind", "JobsCollectorJobInfo"}, alerts)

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
        off = {(d["kind"], d["metadata"]["name"]) for d in r.render("orchestration", ("values.yaml",), tuple(f"{CHART}.{part}.enabled=false" for part in ("mlclient", "fetcher", "collector", "certificateWatch")))}
        on = {(d["kind"], d["metadata"]["name"]) for d in r.render_env(ON, "orchestration")}
        self.assertEqual([k for k, _ in on - off if k == "Secret"], [])
        self.assertNotIn("Secret", {k for k, _ in on})
        off_s = {(d["kind"], d["metadata"]["name"]) for d in r.render("storage", ("values.yaml",), ("mlclient.running=false", "mlclient.enabled=false", "fetcher.enabled=false"))}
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
