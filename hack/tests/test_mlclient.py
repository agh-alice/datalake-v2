"""The generation-1 MLClient collector, ported unchanged in behaviour into the
orchestration tier (envs/prod/orchestration/templates/mlclient*.yaml) with its
database role and password plumbing in the storage tier.

Everything is gated by ONE value per chart, `mlclient.enabled`, default false:
the grid certificate it authenticates with has expired and the owner has to
renew it before the collector can run. With the gate off, production renders
exactly what it rendered before this feature existed (the PR carries the
byte-for-byte before/after proof); the overlay `values-mlclient.yaml` (one
line, `mlclient.enabled: true`, in both charts) is the `prod+mlclient`
environment of hack/tests/_render.py, so the enabled state goes through the
same render tests, kubeconform and seam gate as every deployed state.

What gen-1 expects of the image (read off its Helm templates; values are never
read here): env PEM_PASSPHRASE, SITES, POSTGRES_HOST/PORT/USER/PASSWORD/DB;
a Secret volume at /root/certs holding usercert.pem and userkey.pem; command
`/bin/bash -c "sleep 10; yes $PEM_PASSPHRASE | ./run.sh"`. Gen-1 put the
database password and the passphrase into rendered values; here both come from
Secrets that ExternalSecrets materialise, and no secret value exists anywhere
in this repository.
"""

from __future__ import annotations

import json
import re
import unittest

import _render as r

ON = "prod+mlclient"
NS_ORCH = "datalake-orchestration"
NS_STORAGE = "datalake-storage"

# groundnuty/mlclient:66ff27d (Docker Hub, pushed 2025-10-29, linux/amd64),
# the build gen-1 ran in production; digest resolved from the registry API.
MLCLIENT_DIGEST = "sha256:6a254de3263160ada63b9ecf9ab9e601a38950081acd22579241e4b7390ca06d"
SITES = "CERN-ZENITH;CERN-SIRIUS;CERN-TRITON;CERN-CORONA;CERN-MIRAGE;CERN-AURORA"

DIGEST_PINNED = re.compile(r"^[\w./-]+@sha256:[0-9a-f]{64}$")


def by_name(docs, kind):
    return {d["metadata"]["name"]: d for d in r.of_kind(docs, kind)}


def landing_cluster(docs):
    found = [c for c in r.of_kind(docs, "Cluster") if c["spec"]["bootstrap"]["initdb"]["database"] == "mon_data"]
    assert len(found) == 1
    return found[0]


def deployment():
    return by_name(r.render_env(ON, "orchestration"), "Deployment")["mlclient"]


def container(dep):
    (c,) = dep["spec"]["template"]["spec"]["containers"]
    return c


def env_of(c):
    return {e["name"]: e for e in c["env"]}


class Gate(unittest.TestCase):
    """Off everywhere except the opt-in overlay: production, the conditional
    lake state and both kind modes (kind has no grid certificate)."""

    OFF = [e for e in r.ENVIRONMENTS if e != ON]

    def test_default_is_false_in_both_charts(self):
        for chart in ("storage", "orchestration"):
            vals = r.values_of(chart, ["values.yaml"])
            self.assertIs(vals["mlclient"]["enabled"], False, chart)

    def test_only_the_overlay_turns_it_on(self):
        for chart in ("storage", "orchestration"):
            for env in r.ENVIRONMENTS:
                vals = r.values_of(chart, r.ENVIRONMENTS[env][chart])
                self.assertIs(vals["mlclient"]["enabled"], env == ON, f"{env}/{chart}")

    def test_nothing_renders_when_off(self):
        for env in self.OFF:
            orch = r.render_env(env, "orchestration")
            for kind, name in [("Deployment", "mlclient"), ("CronJob", "mlclient-restarter"),
                               ("ServiceAccount", "mlclient-restarter"), ("Role", "mlclient-restarter"),
                               ("RoleBinding", "mlclient-restarter"), ("ExternalSecret", "mlclient-grid"),
                               ("ExternalSecret", "landing-mon-user")]:
                self.assertNotIn(name, by_name(orch, kind), f"{env}: {kind}/{name} rendered with the gate off")
            storage = r.render_env(env, "storage")
            self.assertNotIn("landing-mon-user", by_name(storage, "ExternalSecret"), env)
            cluster = landing_cluster(storage)
            self.assertEqual([x["name"] for x in cluster["spec"]["managed"]["roles"]], ["landing_ro"], env)
            self.assertNotIn("secret", cluster["spec"]["bootstrap"]["initdb"], env)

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

    def test_command_is_gen1s_verbatim(self):
        c = container(deployment())
        self.assertEqual(c["command"], ["/bin/bash"])
        self.assertEqual(c["args"], ["-c", "sleep 10; yes $PEM_PASSPHRASE | ./run.sh"])

    def test_sites_are_gen1s_single_entry(self):
        self.assertEqual(env_of(container(deployment()))["SITES"]["value"], SITES)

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
        (mount,) = c["volumeMounts"]
        self.assertEqual(mount["mountPath"], "/root/certs")
        (vol,) = dep["spec"]["template"]["spec"]["volumes"]
        self.assertEqual(vol["name"], mount["name"])
        self.assertEqual(vol["secret"]["secretName"], "mlclient-grid")
        # only the two PEMs are projected: run.sh copies /root/certs wholesale
        # into /root/.globus, and the passphrase must not land there
        self.assertEqual(vol["secret"]["items"], [{"key": "usercert.pem", "path": "usercert.pem"},
                                                  {"key": "userkey.pem", "path": "userkey.pem"}])

    def test_resources_are_gen1s_and_every_container_has_requests(self):
        res = container(deployment())["resources"]
        self.assertEqual(res["requests"], {"cpu": "500m", "memory": "256Mi"})
        self.assertEqual(res["limits"], {"cpu": "2", "memory": "4096Mi"})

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


class ExternalSecrets(unittest.TestCase):
    def es(self, chart, name):
        return by_name(r.render_env(ON, chart), "ExternalSecret")[name]

    def check_common(self, es, ns, name):
        self.assertEqual(es["metadata"]["namespace"], ns)
        spec = es["spec"]
        self.assertEqual(spec["secretStoreRef"], {"name": "datalake", "kind": "ClusterSecretStore"})
        self.assertEqual(spec["refreshInterval"], "1h")
        self.assertEqual(spec["target"]["name"], name)
        self.assertEqual(spec["target"]["deletionPolicy"], "Delete")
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
        self.assertEqual(self.role()["name"], c["spec"]["bootstrap"]["initdb"]["owner"])
        self.assertEqual(c["spec"]["bootstrap"]["initdb"]["owner"], "mon_user")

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
        self.assertEqual(c["spec"]["bootstrap"]["initdb"]["secret"], {"name": "landing-mon-user"})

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
        off = {(d["kind"], d["metadata"]["name"]) for d in r.render_env("prod", "orchestration")}
        on = {(d["kind"], d["metadata"]["name"]) for d in r.render_env(ON, "orchestration")}
        self.assertEqual([k for k, _ in on - off if k == "Secret"], [])
        self.assertNotIn("Secret", {k for k, _ in on})
        off_s = {(d["kind"], d["metadata"]["name"]) for d in r.render_env("prod", "storage")}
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
