"""The read-only role Trino's `landing` catalog logs in as is declarative:
the landing CNPG Cluster creates it (`spec.managed.roles`) from the Secret
`landing-ro`, which an ExternalSecret materialises in the Cluster's own
namespace, so provisioning the remote secret is enough. Only fields that
exist in CloudNativePG 1.30's RoleConfiguration are used (verified against
the release-1.30 API reference and declarative_role_management.md,
2026-12-22): name, ensure, comment, login, inherit, connectionLimit, inRoles,
passwordSecret.name. `inherit` and `connectionLimit` are the CRD defaults written
out so the rendered object equals the live one (otherwise Argo CD shows the
Cluster OutOfSync forever).
"""

from __future__ import annotations

import unittest

import _render as r

ALLOWED_ROLE_FIELDS = {"name", "ensure", "comment", "login", "inherit", "connectionLimit", "inRoles", "passwordSecret"}


class LandingRoRole(unittest.TestCase):
    def role(self, env):
        landing = [c for c in r.of_kind(r.render_env(env, "storage"), "Cluster") if r.bootstrap(c)["database"] == "mon_data"][0]
        roles = {x["name"]: x for x in landing["spec"]["managed"]["roles"]}
        # `mon_user` (the database owner) is added only where the MLClient gate
        # is on (hack/tests/test_mlclient.py owns that role's tests); every
        # other environment manages exactly this one role.
        mlclient = r.values_of("storage", r.ENVIRONMENTS[env]["storage"])["mlclient"]["enabled"]
        expected = {"landing_ro", "mon_user"} if mlclient else {"landing_ro"}
        self.assertEqual(set(roles), expected, env)
        return roles["landing_ro"]

    def test_role_is_declared_in_every_environment(self):
        for env in r.ENVIRONMENTS:
            role = self.role(env)
            self.assertEqual(role["name"], "landing_ro", env)
            self.assertEqual(role["ensure"], "present", env)
            self.assertIs(role["login"], True, f"{env}: `login` has no default in CNPG -- without it the role cannot connect")
            self.assertEqual(role["inRoles"], ["pg_read_all_data"], env)
            self.assertIs(role["inherit"], True, env)
            self.assertEqual(role["connectionLimit"], 20, env)  # Trino must not starve the collector
            self.assertEqual(role["passwordSecret"], {"name": "landing-ro"}, env)
            self.assertLessEqual(set(role), ALLOWED_ROLE_FIELDS, f"{env}: field(s) outside the verified set")

    def test_password_secret_is_materialised_in_the_clusters_namespace_as_basic_auth(self):
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "storage")
            es = [d for d in r.of_kind(docs, "ExternalSecret") if d["metadata"]["name"] == "landing-ro"]
            self.assertEqual(len(es), 1, env)
            es = es[0]
            self.assertEqual(es["metadata"]["namespace"], "datalake-storage")
            tmpl = es["spec"]["target"]["template"]
            self.assertEqual(tmpl["type"], "kubernetes.io/basic-auth")
            self.assertEqual(tmpl["data"]["username"], self.role(env)["name"], "Secret username must equal the role name")
            self.assertEqual(tmpl["metadata"]["labels"], {"cnpg.io/reload": "true"})
            self.assertEqual(es["spec"]["target"]["name"], self.role(env)["passwordSecret"]["name"])
            self.assertEqual(es["spec"]["secretStoreRef"], {"name": "datalake", "kind": "ClusterSecretStore"})
            self.assertEqual([(d["secretKey"], d["remoteRef"]["key"], d["remoteRef"]["property"]) for d in es["spec"]["data"]],
                             [("password", "landing-ro", "password")])

    def test_the_role_may_connect_also_to_a_database_made_anew(self):
        # CloudNativePG 1.31 revokes CONNECT from PUBLIC on what it creates; pg_read_all_data does not connect.
        for env in r.ENVIRONMENTS:
            docs = r.render_env(env, "storage")
            landing = [c for c in r.of_kind(docs, "Cluster") if r.bootstrap(c)["database"] == "mon_data"][0]
            databases = [d for d in r.of_kind(docs, "Database") if d["spec"]["cluster"]["name"] == landing["metadata"]["name"]]
            self.assertEqual(len(databases), 1, env)
            spec = databases[0]["spec"]
            self.assertEqual((spec["name"], spec["owner"]), (r.bootstrap(landing)["database"], r.bootstrap(landing)["owner"]), env)
            self.assertEqual(spec["databaseReclaimPolicy"], "retain", env)  # taking the object away must not drop the data
            self.assertIn({"name": self.role(env)["name"], "type": "grant"}, spec["permissions"]["connect"], env)

    def test_trino_keeps_its_own_copy_in_the_compute_namespace(self):
        for env in r.ENVIRONMENTS:
            es = [d for d in r.of_kind(r.render_env(env, "compute"), "ExternalSecret") if d["metadata"]["name"] == "landing-ro"]
            self.assertEqual(len(es), 1, env)
            self.assertEqual(es[0]["metadata"]["namespace"], "datalake-compute")
            keys = {d["secretKey"]: d["remoteRef"] for d in es[0]["spec"]["data"]}
            self.assertEqual(keys["LANDING_RO_USER"]["key"], "landing-ro")
            self.assertEqual(keys["LANDING_RO_USER"]["property"], "username")
            self.assertEqual(keys["LANDING_RO_PASSWORD"]["property"], "password")


if __name__ == "__main__":
    unittest.main()
