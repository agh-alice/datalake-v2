"""The generation-1 MLClient collector, ported unchanged in behaviour into the
orchestration tier (envs/prod/orchestration/templates/mlclient*.yaml) with its
database role and password plumbing in the storage tier.

Everything is gated by ONE value per chart, `mlclient.enabled`, default false:
the owner has to provision the remote secrets (the grid certificate gen-1 runs
with, and the database password) and accept the doubled JAliEn load before the
collector runs; the certificate's expiry is watched once it does. With the gate off, production renders
exactly what it rendered before this feature existed (the PR carries the
byte-for-byte before/after proof); the overlay `values-mlclient.yaml` (one
line, `mlclient.enabled: true`, in both charts) is the `prod+mlclient`
environment of hack/tests/_render.py, so the enabled state goes through the
same render tests, kubeconform and seam gate as every deployed state.

The reference is the Deployment that RUNS on gen-1 (mlclient-site-all, read live
2026-12-22), not the Helm chart in agh-alice/MLClient_postgres, which is stale:
a first port built from that chart had the wrong sites, a quarter of the memory
the JVM is told to use, and a start script the live collector bypasses. The
constants below were read off the live object. Gen-1 has the database password
as a literal in the Deployment; here it and the passphrase come from
Secrets that ExternalSecrets materialise, and no secret value exists anywhere
in this repository.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

import yaml

import _render as r

ON = "prod+mlclient"
NS_ORCH = "datalake-orchestration"
NS_STORAGE = "datalake-storage"

# groundnuty/mlclient:66ff27d (Docker Hub, pushed 2025-10-29, linux/amd64),
# the build gen-1 ran in production; digest resolved from the registry API.
MLCLIENT_DIGEST = "sha256:6a254de3263160ada63b9ecf9ab9e601a38950081acd22579241e4b7390ca06d"
SITES = "*"
# Lines of the live command that decide what the collector does. `-Xmx16G` is
# also what the memory limit has to leave room for.
LIVE_COMMAND_LINES = [
    "cp /root/certs/..data/userkey.pem /root/.globus/",
    "cp -r /root/certs/..data/usercert.pem /root/.globus/",
    'echo "$PEM_PASSPHRASE" | java',
    '-Dsites="${SITES}"',
    "-Xmx16G",
    # Ours, not gen-1's: without it the collector stands still 40% of the time.
    "-XX:+DisableExplicitGC",
    "-Xms16G",
    "-XX:ActiveProcessorCount=32",
    "SimpleClient",
]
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
    """The merged `mlclient.enabled` of one chart in one environment."""
    return r.values_of(chart, r.ENVIRONMENTS[env][chart])["mlclient"]["enabled"]


class Gate(unittest.TestCase):
    """One gate per chart, default off. Everything below keys on the MERGED
    value of each environment, not on the environment's name: the switch-on
    commit is a flip of `mlclient.enabled` in the two values.yaml files
    (docs/runbooks/mlclient.md section 5), and that commit must leave lint
    green except for the one deliberate pin below."""

    def test_production_is_on_in_both_charts(self):
        # Switched on 2026-12-22, on the owner's word. Both gates or neither:
        # the collector without its database half cannot log in.
        for chart in ("storage", "orchestration"):
            self.assertIs(r.values_of(chart, ["values.yaml"])["mlclient"]["enabled"], True, chart)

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
            r.render("orchestration", ("values.yaml", "values-mlclient.yaml"), ("externalSecrets.enabled=false",))


class Collector(unittest.TestCase):
    def test_one_replica_recreate_in_the_orchestration_namespace(self):
        dep = deployment()
        self.assertEqual(dep["metadata"]["namespace"], NS_ORCH)
        self.assertEqual(dep["spec"]["replicas"], 1)
        # a rolling update would run two collectors on the same grid identity
        # and database for a while; gen-1's restart was delete-then-recreate
        self.assertEqual(dep["spec"]["strategy"], {"type": "Recreate"})
        self.assertEqual(dep["spec"]["selector"]["matchLabels"], dep["spec"]["template"]["metadata"]["labels"])

    def test_image_is_the_gen1_build_pinned_by_digest(self):
        img = container(deployment())["image"]
        self.assertRegex(img, DIGEST_PINNED)
        self.assertEqual(img, f"groundnuty/mlclient@{MLCLIENT_DIGEST}")

    def test_command_is_the_live_collectors(self):
        c = container(deployment())
        self.assertEqual(c["command"][:2], ["/bin/sh", "-c"])
        self.assertNotIn("args", c)
        for line in LIVE_COMMAND_LINES:
            self.assertIn(line, c["command"][2])
        self.assertNotIn("run.sh", c["command"][2], "the live collector bypasses run.sh")

    def test_sites_and_apmon_are_the_live_collectors(self):
        e = env_of(container(deployment()))
        self.assertEqual(e["SITES"]["value"], SITES)
        self.assertEqual(e["APMON_CONFIG"]["value"], "alice-box.grid.cyfronet.pl")

    def test_schema_step_gives_mon_jdls_the_index_retention_needs(self):
        (init,) = deployment()["spec"]["template"]["spec"]["initContainers"]
        sql = " ".join(init["args"])
        self.assertIn("CREATE TABLE IF NOT EXISTS mon_jdls (job_id bigint NOT NULL, LPMJobTypeID VARCHAR (255), full_jdl text NOT NULL)", sql)
        self.assertIn("IS NULL THEN CREATE INDEX mon_jdls_job_id_idx ON mon_jdls (job_id)", sql)
        self.assertIn("ALTER TABLE mon_jdls ADD COLUMN seq bigint GENERATED ALWAYS AS IDENTITY", sql, "the ingest orders duplicate JDLs by it")
        self.assertNotIn("CREATE INDEX IF NOT EXISTS", sql, "takes a lock on the table even when the index is there")
        self.assertNotIn("$", sql, "Kubernetes expands $ in args")
        self.assertNotIn("last_update", sql, "indexing job_info.last_update would disable HOT updates on the ~530/s upsert path")
        e = env_of(init)
        collector = env_of(container(deployment()))
        for init_key, key in (("PGHOST", "POSTGRES_HOST"), ("PGPORT", "POSTGRES_PORT"), ("PGUSER", "POSTGRES_USER"),
                              ("PGDATABASE", "POSTGRES_DB")):
            self.assertEqual(e[init_key]["value"], collector[key]["value"], init_key)
        self.assertEqual(e["PGPASSWORD"], {"name": "PGPASSWORD", "valueFrom": collector["POSTGRES_PASSWORD"]["valueFrom"]})
        self.assertEqual(init["image"], landing_cluster(r.render_env(ON, "storage"))["spec"]["imageName"])

    def test_database_target_is_derived_from_the_landing_cluster_name(self):
        landing = landing_cluster(r.render_env(ON, "storage"))["metadata"]["name"]
        e = env_of(container(deployment()))
        self.assertEqual(e["POSTGRES_HOST"]["value"], f"{landing}-rw.{NS_STORAGE}.svc")
        self.assertEqual(e["POSTGRES_PORT"]["value"], "5432")
        self.assertEqual(e["POSTGRES_DB"]["value"], "mon_data")
        self.assertEqual(e["POSTGRES_USER"]["value"], "mon_user")

    def test_host_follows_the_landing_name_value(self):
        docs = r.render("orchestration", ("values.yaml", "values-mlclient.yaml"), ("landingDbCluster=elsewhere",))
        dep = by_name(docs, "Deployment")["mlclient"]
        self.assertEqual(env_of(container(dep))["POSTGRES_HOST"]["value"], f"elsewhere-rw.{NS_STORAGE}.svc")

    def test_the_two_charts_agree_on_the_landing_name_and_user(self):
        storage = r.values_of("storage", ["values.yaml"])
        orch = r.values_of("orchestration", ["values.yaml"])
        self.assertEqual(orch["landingDbCluster"], storage["landingDb"]["name"])
        self.assertEqual(orch["mlclient"]["postgres"]["user"], storage["landingDb"]["owner"])
        self.assertEqual(orch["mlclient"]["postgres"]["database"], "mon_data")

    def test_secrets_come_from_secretkeyrefs_never_literals(self):
        e = env_of(container(deployment()))
        self.assertEqual(e["POSTGRES_PASSWORD"]["valueFrom"]["secretKeyRef"], {"name": "landing-mon-user", "key": "password"})
        self.assertEqual(e["PEM_PASSPHRASE"]["valueFrom"]["secretKeyRef"], {"name": "mlclient-grid", "key": "pem-passphrase"})
        for name in ("POSTGRES_PASSWORD", "PEM_PASSPHRASE"):
            self.assertNotIn("value", e[name], name)

    def test_certificate_volume_is_gen1s_mount_path_and_file_names(self):
        dep = deployment()
        c = container(dep)
        (mount,) = [m for m in c["volumeMounts"] if m["mountPath"] == "/root/certs"]
        (vol,) = [v for v in dep["spec"]["template"]["spec"]["volumes"] if v["name"] == mount["name"]]
        self.assertEqual(vol["secret"]["secretName"], "mlclient-grid")
        # only the two PEMs are projected: the passphrase has no business as a file
        # in a container that gets it through its environment
        self.assertEqual(vol["secret"]["items"], [{"key": "usercert.pem", "path": "usercert.pem"},
                                                  {"key": "userkey.pem", "path": "userkey.pem"}])

    def test_resources_fit_the_heap_and_a_worker_node(self):
        c = container(deployment())
        heap = r.k8s_bytes(re.search(r"-Xmx(\d+)G", c["command"][2]).group(1) + "Gi")
        self.assertEqual(c["resources"]["limits"]["memory"], "26Gi")  # gen-1's, live
        self.assertLess(int(c["resources"]["limits"]["cpu"]), WORKER_ALLOCATABLE_CPU, "must not be able to take a whole node")
        self.assertGreater(r.k8s_bytes(c["resources"]["limits"]["memory"]), heap * 1.25, "no room beside the Java heap")
        self.assertGreaterEqual(r.k8s_bytes(c["resources"]["requests"]["memory"]), heap)
        cpu = float(c["resources"]["requests"]["cpu"])
        # Not gen-1's 8.1 any more: with -XX:+DisableExplicitGC, 99% of two hours
        # were below 2.1 CPUs here (2026-12-23).
        self.assertGreater(cpu, 2.1, "below what the collector was measured to use")
        self.assertLess(cpu, WORKER_ALLOCATABLE_CPU - 1, "would never schedule on a worker node")

    def test_opening_a_connection_is_cheap(self):
        """With TLS on this link the collector cannot keep up."""
        docs = r.render_env(ON, "orchestration")
        dep = by_name(docs, "Deployment")["mlclient"]["spec"]["template"]["spec"]
        (mount,) = [m for m in dep["containers"][0]["volumeMounts"] if m["mountPath"].endswith(".properties")]
        # where the driver looks: org/postgresql/ on the class path "bin:lib/*", from /app
        self.assertEqual(mount["mountPath"], "/app/bin/org/postgresql/driverconfig.properties")
        (vol,) = [v for v in dep["volumes"] if v["name"] == mount["name"]]
        self.assertEqual(by_name(docs, "ConfigMap")[vol["configMap"]["name"]]["data"][mount["subPath"]].strip(), "sslmode=disable")

    def test_a_collector_that_stops_writing_is_restarted(self):
        """The probe and the script, run for real with a fake psql."""
        spec = deployment()["spec"]["template"]["spec"]
        (main,) = [c for c in spec["containers"] if c["name"] == "client"]
        (watch,) = [c for c in spec["containers"] if c["name"] == "watch"]
        self.assertEqual({m["name"] for m in main["volumeMounts"]} & {m["name"] for m in watch["volumeMounts"]}, {"watch-state"})
        script = by_name(r.render_env(ON, "orchestration"), "ConfigMap")["mlclient-watch"]["data"]["watch.sh"]
        probe = main["livenessProbe"]["exec"]["command"][2]
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp, "rows-arriving")
            Path(tmp, "psql").write_text(f"#!/bin/sh\ncat {tmp}/answer 2>/dev/null\n")
            Path(tmp, "psql").chmod(0o755)
            run = script.replace("/watch/", f"{tmp}/").replace("sleep 10", "sleep 0.05")
            alive = lambda: subprocess.run(["sh", "-c", probe.replace("/watch/", f"{tmp}/")]).returncode == 0  # noqa: E731
            def touched(answer, change=False):
                """Is the file kept fresh while the database gives this answer?"""
                answers = Path(tmp, "answer")
                answers.write_text(answer) if answer is not None else answers.unlink(missing_ok=True)
                time.sleep(0.4)  # the first new answer counts as movement
                os.utime(state, (0, 0))
                for n in range(8):
                    if change:
                        answers.write_text(str(n))
                    time.sleep(0.06)
                return alive()
            proc = subprocess.Popen(["bash", "-c", run], env={**os.environ, "PATH": f"{tmp}:{os.environ['PATH']}"})
            try:
                time.sleep(0.3)
                self.assertTrue(touched("1", change=True), "rows arrive")
                self.assertFalse(touched("77"), "the counter stands still")
                self.assertTrue(touched(None), "no answer from the database")
                self.assertTrue(touched("1", change=True), "rows arrive again")
            finally:
                proc.terminate()
                proc.wait(5)

    def test_general_purpose_placement_no_selector_no_tolerations(self):
        spec = deployment()["spec"]["template"]["spec"]
        self.assertNotIn("nodeSelector", spec)
        self.assertNotIn("tolerations", spec)
        self.assertNotIn("affinity", spec)


class Restarter(unittest.TestCase):
    def objs(self):
        docs = r.render_env(ON, "orchestration")
        return {k: by_name(docs, k).get("mlclient-restarter") for k in ("CronJob", "ServiceAccount", "Role", "RoleBinding")}

    def test_all_four_objects_exist_in_the_tenant_namespace(self):
        for kind, obj in self.objs().items():
            self.assertIsNotNone(obj, kind)
            self.assertEqual(obj["metadata"]["namespace"], NS_ORCH, kind)

    def test_role_can_only_get_and_patch_the_one_deployment(self):
        (rule,) = self.objs()["Role"]["rules"]
        self.assertEqual(rule["apiGroups"], ["apps"])
        self.assertEqual(rule["resources"], ["deployments"])
        self.assertEqual(rule["resourceNames"], ["mlclient"])
        self.assertEqual(sorted(rule["verbs"]), ["get", "patch"])

    def test_binding_ties_the_role_to_the_service_account(self):
        rb = self.objs()["RoleBinding"]
        self.assertEqual(rb["roleRef"]["kind"], "Role")
        self.assertEqual(rb["roleRef"]["name"], "mlclient-restarter")
        self.assertEqual(rb["subjects"], [{"kind": "ServiceAccount", "name": "mlclient-restarter", "namespace": NS_ORCH}])

    def test_daily_midnight_restart_of_the_deployment(self):
        cj = self.objs()["CronJob"]
        self.assertEqual(cj["spec"]["schedule"], "0 0 * * *")  # gen-1's
        self.assertEqual(cj["spec"]["concurrencyPolicy"], "Forbid")
        pod = cj["spec"]["jobTemplate"]["spec"]["template"]["spec"]
        self.assertEqual(pod["serviceAccountName"], "mlclient-restarter")
        (c,) = pod["containers"]
        self.assertRegex(c["image"], DIGEST_PINNED)
        self.assertEqual(c["args"], ["rollout", "restart", "deployment/mlclient", "-n", NS_ORCH])
        self.assertIn("requests", c["resources"])
        self.assertIn("memory", c["resources"]["limits"])

    def test_restart_target_is_the_collector_deployment(self):
        self.assertIn("mlclient", by_name(r.render_env(ON, "orchestration"), "Deployment"))


class CertificateWatch(unittest.TestCase):
    """Expiry watch on the grid certificate: the owner rotates it by hand and
    wants a month's warning. A tiny exporter reads the PEM through a read-only
    Secret volume; it has no Kubernetes API access of any kind. The alert
    expressions are unit-tested with promtool (test_alert_rules.py,
    hack/tests/alert-rules/grid-certificate.test.yaml)."""

    NAME = "mlclient-cert-exporter"

    def docs(self):
        return r.render_env(ON, "orchestration")

    def dep(self):
        return by_name(self.docs(), "Deployment")[self.NAME]

    def test_image_is_pinned_by_digest_to_the_verified_release(self):
        (c,) = self.dep()["spec"]["template"]["spec"]["containers"]
        self.assertRegex(c["image"], DIGEST_PINNED)
        self.assertEqual(c["image"], "quay.io/enix/x509-certificate-exporter@sha256:2b00f1cc16a0e942a91ca7e6683c796b7fcb0f599a6a5c86b585aa5557ebb92e")

    def test_zero_kubernetes_api_permissions(self):
        docs = self.docs()
        pod = self.dep()["spec"]["template"]["spec"]
        self.assertEqual(pod["serviceAccountName"], self.NAME)
        self.assertIs(pod["automountServiceAccountToken"], False)
        self.assertIs(by_name(docs, "ServiceAccount")[self.NAME]["automountServiceAccountToken"], False)
        # nothing binds a Role to it, and the exporter has no Role of its own
        for kind in ("RoleBinding", "ClusterRoleBinding"):
            for rb in r.of_kind(docs, kind):
                self.assertNotIn(self.NAME, [x.get("name") for x in rb.get("subjects", [])], rb["metadata"]["name"])
        self.assertNotIn(self.NAME, by_name(docs, "Role"))
        # the only Roles in the namespace are the pre-existing pipeline one and the restarter's
        self.assertEqual(set(by_name(docs, "Role")), {"pipeline-runner", "mlclient-restarter"})

    def test_locked_down_pod(self):
        pod = self.dep()["spec"]["template"]["spec"]
        self.assertIs(pod["securityContext"]["runAsNonRoot"], True)
        self.assertEqual(pod["securityContext"]["runAsUser"], 65534)
        (c,) = pod["containers"]
        sc = c["securityContext"]
        self.assertIs(sc["readOnlyRootFilesystem"], True)
        self.assertIs(sc["allowPrivilegeEscalation"], False)
        self.assertEqual(sc["capabilities"], {"drop": ["ALL"]})
        self.assertIn("requests", c["resources"])
        self.assertIn("memory", c["resources"]["limits"])
        self.assertNotIn("env", c, "the exporter takes no secret through the environment")

    def test_it_sees_the_certificate_only_through_a_read_only_volume_without_the_key(self):
        pod = self.dep()["spec"]["template"]["spec"]
        (c,) = pod["containers"]
        vols = {v["name"]: v for v in pod["volumes"]}
        mounts = {m["name"]: m for m in c["volumeMounts"]}
        self.assertEqual(set(vols), {"config", "grid"})
        self.assertEqual(vols["grid"]["secret"]["secretName"], "mlclient-grid")
        # usercert.pem only: not userkey.pem, not the passphrase
        self.assertEqual(vols["grid"]["secret"]["items"], [{"key": "usercert.pem", "path": "usercert.pem"}])
        for m in mounts.values():
            self.assertIs(m["readOnly"], True, m["name"])
        self.assertNotIn("subPath", mounts["grid"], "a subPath mount never receives the renewed Secret")

    def test_config_watches_exactly_the_mounted_pem(self):
        cm = by_name(self.docs(), "ConfigMap")[self.NAME]
        conf = yaml.safe_load(cm["data"]["config.yaml"])
        (src,) = conf["sources"]
        self.assertEqual((src["kind"], src["name"], src["formats"]), ("file", "grid-certificate", ["pem"]))
        pod = self.dep()["spec"]["template"]["spec"]
        (c,) = pod["containers"]
        mount = {m["name"]: m["mountPath"] for m in c["volumeMounts"]}
        self.assertEqual(src["paths"], [mount["grid"] + "/usercert.pem"])
        self.assertEqual(c["args"], [f"--config={mount['config']}/config.yaml"])
        # no personal name in an alert: subject cut to O, issuer to CN
        self.assertEqual(conf["metrics"], {"exposeSubjectFields": ["O"], "exposeIssuerFields": ["CN"]})

    def test_service_and_servicemonitor_are_adopted_by_the_platform_prometheus(self):
        docs = self.docs()
        svc = by_name(docs, "Service")[self.NAME]
        sm = by_name(docs, "ServiceMonitor")[self.NAME]
        self.assertEqual(sm["metadata"]["labels"]["release"], "monitoring")
        self.assertLessEqual(sm["spec"]["selector"]["matchLabels"].items(), svc["metadata"]["labels"].items())
        self.assertEqual([e["port"] for e in sm["spec"]["endpoints"]], [p["name"] for p in svc["spec"]["ports"]])
        self.assertEqual(svc["spec"]["selector"], self.dep()["spec"]["template"]["metadata"]["labels"])
        (cport,) = self.dep()["spec"]["template"]["spec"]["containers"][0]["ports"]
        self.assertEqual(svc["spec"]["ports"][0]["targetPort"], cport["name"])

    def test_rules_are_labelled_and_thresholded_as_the_owner_asked(self):
        rule = by_name(self.docs(), "PrometheusRule")[self.NAME]
        self.assertEqual(rule["metadata"]["labels"]["release"], "monitoring")
        alerts = {a["alert"]: a for g in rule["spec"]["groups"] for a in g["rules"]}
        self.assertEqual(set(alerts), {"GridCertificateExpiresInAMonth", "GridCertificateExpiresInAWeek",
                                       "GridCertificateReadErrors", "GridCertificateNotMonitored"})
        self.assertIn(f"< {30 * 86400}", alerts["GridCertificateExpiresInAMonth"]["expr"])
        self.assertEqual(alerts["GridCertificateExpiresInAMonth"]["labels"]["severity"], "warning")
        self.assertIn(f"< {7 * 86400}", alerts["GridCertificateExpiresInAWeek"]["expr"])
        self.assertEqual(alerts["GridCertificateExpiresInAWeek"]["labels"]["severity"], "critical")
        self.assertIn("absent(", alerts["GridCertificateNotMonitored"]["expr"])
        self.assertTrue(alerts["GridCertificateNotMonitored"]["for"])
        self.assertIn("x509_source_errors_total", alerts["GridCertificateReadErrors"]["expr"])
        for name, a in alerts.items():
            # every selector is scoped to this exporter, not to any certificate in the cluster
            self.assertIn(f'job="{self.NAME}"', a["expr"], name)
            self.assertIn('namespace="datalake-orchestration"', a["expr"], name)
            d = a["annotations"]["description"]
            self.assertIn("docs/runbooks/mlclient.md", d, name)
        for name in ("GridCertificateExpiresInAMonth", "GridCertificateExpiresInAWeek"):
            d = alerts[name]["annotations"]["description"]
            self.assertIn("CERN CA portal", d, name)
            self.assertIn("same DN", d, name)
            self.assertIn("mlclient-grid", d, name)
            self.assertIn("eso-secret-source-datalake", d, name)

    def test_thresholds_follow_the_values(self):
        docs = r.render("orchestration", ("values.yaml", "values-mlclient.yaml"),
                        ("mlclient.certWatch.warnDays=45", "mlclient.certWatch.criticalDays=10"))
        rule = by_name(docs, "PrometheusRule")[self.NAME]
        alerts = {a["alert"]: a for g in rule["spec"]["groups"] for a in g["rules"]}
        self.assertIn(f"< {45 * 86400}", alerts["GridCertificateExpiresInAMonth"]["expr"])
        self.assertIn(f"< {10 * 86400}", alerts["GridCertificateExpiresInAWeek"]["expr"])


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
        off = {(d["kind"], d["metadata"]["name"]) for d in r.render("orchestration", ("values.yaml",), ("mlclient.enabled=false", "fetcher.enabled=false"))}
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
