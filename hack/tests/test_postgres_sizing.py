"""Render-level guard for the CloudNativePG Cluster sizing.

Renders the storage chart in EVERY environment (hack/tests/_render.py's
ENVIRONMENTS matrix) and fails if a PostgreSQL would be configured so that
it cannot run inside its own pod: `shared_buffers` is allocated up front,
so a `shared_buffers` close to (or above) the container memory limit is an
instance that OOM-kills or refuses to start at the first checkpoint -- and
CNPG then loops on it. A values edit (a bigger `shared_buffers`, a smaller
limit in an environment overlay that forgot to scale both) must not be
able to ship that. Same for the other parameters the July design brief
(deliverables/2026-07-12-cyfronet-cluster-requirements.md, "PostgreSQL
configuration") makes mandatory for the landing database.

Run with: python3 -m unittest discover -s hack/tests
"""

from __future__ import annotations

import re
import unittest
import urllib.parse

import _render as r

# "Comfortably below": the brief's target is ~25% of the limit; anything
# above 40% leaves too little for per-backend memory (work_mem x
# max_connections), WAL buffers, the OS page cache the planner's
# effective_cache_size assumes, and the exporter sidecar.
MAX_SHARED_BUFFERS_FRACTION = 0.40


def clusters(env: str) -> dict[str, dict]:
    """name -> Cluster, from the storage chart rendered for `env`."""
    return {c["metadata"]["name"]: c for c in r.of_kind(r.render_env(env, "storage"), "Cluster")}


def landing(env: str) -> dict:
    found = [c for c in clusters(env).values() if r.bootstrap(c)["database"] == "mon_data"]
    assert len(found) == 1, f"{env}: expected exactly one landing (mon_data) Cluster, got {len(found)}"
    return found[0]


def catalog(env: str) -> dict:
    found = [c for c in clusters(env).values() if r.bootstrap(c)["database"] == "lakekeeper"]
    assert len(found) == 1, f"{env}: expected exactly one catalog (lakekeeper) Cluster, got {len(found)}"
    return found[0]


def trino_work_mem(env: str) -> int:
    """What Trino's connection to landing asks for, from the URL in its catalog file."""
    (cm,) = [d for d in r.of_kind(r.render_env(env, "compute"), "ConfigMap") if d["metadata"]["name"].endswith("catalog")]
    (url,) = re.findall(r"^connection-url=(.*)$", cm["data"]["landing.properties"], re.M)
    options = urllib.parse.parse_qs(urllib.parse.urlsplit(url.removeprefix("jdbc:")).query)["options"][0]
    return r.pg_bytes(re.fullmatch(r"-c work_mem=(\w+)", options)[1])


def limit_bytes(cluster: dict) -> int:
    return r.k8s_bytes(cluster["spec"]["resources"]["limits"]["memory"])


class UnitParsing(unittest.TestCase):
    def test_k8s_quantities(self):
        self.assertEqual(r.k8s_bytes("8Gi"), 8 * 1024**3)
        self.assertEqual(r.k8s_bytes("512Mi"), 512 * 1024**2)
        self.assertEqual(r.k8s_bytes("2G"), 2 * 1000**3)

    def test_pg_sizes(self):
        self.assertEqual(r.pg_bytes("2GB"), 2 * 1024**3)
        self.assertEqual(r.pg_bytes("16MB"), 16 * 1024**2)
        self.assertEqual(r.pg_bytes("128MB"), 128 * 1024**2)

    def test_unparseable_is_an_error_not_a_pass(self):
        for bad in ("2048", "2 gigs", "2Gi", "", "0.5GB", None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                r.pg_bytes(bad)
        for bad in ("8GB", "eight", "8 Gi", "1.5Gi"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                r.k8s_bytes(bad)


def assert_shared_buffers_fit(testcase: unittest.TestCase, label: str, cluster: dict) -> bool:
    """The guard itself, factored out so a test can prove it trips. Returns
    True if the cluster sets shared_buffers (and so was actually checked)."""
    params = cluster["spec"].get("postgresql", {}).get("parameters", {})
    if "shared_buffers" not in params:
        return False  # PostgreSQL default (128MB) -- cannot exceed any sane limit
    sb = r.pg_bytes(params["shared_buffers"])
    limit = limit_bytes(cluster)
    testcase.assertLessEqual(
        sb, MAX_SHARED_BUFFERS_FRACTION * limit,
        f"{label}: shared_buffers={params['shared_buffers']} is "
        f"{sb / limit:.0%} of the {cluster['spec']['resources']['limits']['memory']} "
        f"memory limit (max {MAX_SHARED_BUFFERS_FRACTION:.0%}); "
        "this PostgreSQL would be OOM-killed or refuse to start",
    )
    return True


class SharedBuffersFitInThePod(unittest.TestCase):
    def test_every_cluster_in_every_environment(self):
        checked = 0
        for env in r.ENVIRONMENTS:
            for name, c in clusters(env).items():
                checked += assert_shared_buffers_fit(self, f"{env}/{name}", c)
        self.assertGreaterEqual(checked, len(r.ENVIRONMENTS), "expected the landing cluster in every environment to set shared_buffers")

    def test_the_guard_trips_on_an_oversized_shared_buffers(self):
        # Prove the check is not vacuous: 17GB of shared_buffers in a 20Gi pod
        # (what a careless edit looks like) must fail it, as must a limit
        # shrunk under an unchanged shared_buffers.
        docs = r.render("storage", ("values.yaml",), sets=("landingDb.parameters.shared_buffers=17GB",))
        oversized = [c for c in r.of_kind(docs, "Cluster") if r.bootstrap(c)["database"] == "mon_data"][0]
        with self.assertRaises(AssertionError):
            assert_shared_buffers_fit(self, "negative-control", oversized)
        docs = r.render("storage", ("values.yaml",), sets=("landingDb.resources.limits.memory=9Gi",))
        shrunk = [c for c in r.of_kind(docs, "Cluster") if r.bootstrap(c)["database"] == "mon_data"][0]
        with self.assertRaises(AssertionError):
            assert_shared_buffers_fit(self, "negative-control", shrunk)

    def test_a_non_string_parameter_fails_the_render(self):
        # `--set` types bare integers (and true/false) as non-strings, which
        # is what an unquoted value in values.yaml looks like to the
        # template; its string guard must fail the render, not emit
        # `autovacuum_max_workers: "6"` from an int and hide an unquoted
        # `synchronous_commit: off` (YAML boolean) the same way.
        for override in ("landingDb.parameters.autovacuum_max_workers=6", "landingDb.parameters.synchronous_commit=false"):
            with self.assertRaises(AssertionError, msg=override) as cm:
                r.render("storage", ("values.yaml",), sets=(override,))
            self.assertIn("must be a string", str(cm.exception), override)

    def test_landing_sets_shared_buffers_explicitly_everywhere(self):
        # The brief: "never container defaults again" -- the landing DB must
        # carry explicit memory parameters in every environment, so kind
        # exercises the same code path as prod.
        for env in r.ENVIRONMENTS:
            params = landing(env)["spec"]["postgresql"]["parameters"]
            for key in ("shared_buffers", "effective_cache_size", "work_mem", "max_wal_size"):
                self.assertIn(key, params, f"{env}: landing Cluster does not set {key}")

    def test_effective_cache_size_is_a_sane_fraction_of_the_limit(self):
        for env in r.ENVIRONMENTS:
            c = landing(env)
            params = c["spec"]["postgresql"]["parameters"]
            ecs = r.pg_bytes(params["effective_cache_size"])
            limit = limit_bytes(c)
            self.assertGreater(ecs, r.pg_bytes(params["shared_buffers"]), f"{env}: effective_cache_size must exceed shared_buffers")
            self.assertGreaterEqual(ecs, 0.60 * limit, f"{env}: effective_cache_size below 60% of the limit")
            self.assertLessEqual(ecs, 0.75 * limit, f"{env}: effective_cache_size above 75% of the limit")

    def test_the_operator_accepts_the_request(self):
        # Its webhook: "Memory request is lower than PostgreSQL `shared_buffers` value".
        for env in r.ENVIRONMENTS:
            c = landing(env)
            request = r.k8s_bytes(c["spec"]["resources"]["requests"]["memory"])
            self.assertGreaterEqual(request, r.pg_bytes(c["spec"]["postgresql"]["parameters"]["shared_buffers"]), env)

    def test_a_restored_landing_fits_beside_the_old_one(self):
        # hack/recover_database.py makes a second Cluster while the first one still holds its
        # nodes. 31 GiB is what a db node has to give, 3 are for everything else there.
        self.assertLessEqual(2 * r.k8s_bytes(landing("prod")["spec"]["resources"]["requests"]["memory"]), 28 * 1024**3)

    def test_requests_do_not_exceed_limits(self):
        for env in r.ENVIRONMENTS:
            for name, c in clusters(env).items():
                res = c["spec"]["resources"]
                self.assertLessEqual(r.k8s_bytes(res["requests"]["memory"]), r.k8s_bytes(res["limits"]["memory"]), f"{env}/{name}")


class LandingDurabilityTradeoff(unittest.TestCase):
    def test_landing_synchronous_commit_is_the_string_off(self):
        # Unquoted `off` is YAML 1.1 boolean false; PostgreSQL parameters
        # must reach the CR as strings.
        for env in r.ENVIRONMENTS:
            value = landing(env)["spec"]["postgresql"]["parameters"].get("synchronous_commit")
            self.assertIsInstance(value, str, f"{env}: synchronous_commit must render as a string, got {value!r}")
            self.assertEqual(value, "off", f"{env}: landing synchronous_commit")

    def test_catalog_keeps_the_default_synchronous_commit(self):
        for env in r.ENVIRONMENTS:
            params = catalog(env)["spec"].get("postgresql", {}).get("parameters", {})
            self.assertNotIn("synchronous_commit", params, f"{env}: the catalog DB must keep PostgreSQL's durable default")

    def test_every_parameter_renders_as_a_string(self):
        for env in r.ENVIRONMENTS:
            for name, c in clusters(env).items():
                for k, v in c["spec"].get("postgresql", {}).get("parameters", {}).items():
                    self.assertIsInstance(v, str, f"{env}/{name}: parameter {k}={v!r} is not a string")

    def test_landing_documents_the_synchronous_commit_rationale(self):
        text = (r.chart_dir("storage") / "templates" / "landing-db.yaml").read_text()
        self.assertRegex(text, r"(?is)synchronous_commit.*refetchable|refetchable.*synchronous_commit")


class LandingMatchesJulyDesign(unittest.TestCase):
    """The tuning the July brief makes mandatory, as rendered for production.
    Deliberately pinned: changing the prod sizing should be a conscious edit
    to this test too (storage in particular cannot be revisited -- the
    cinder-perf class cannot expand)."""

    def test_prod_resources_and_storage(self):
        c = landing("prod")
        self.assertEqual(c["spec"]["instances"], 3)
        self.assertEqual(c["spec"]["resources"]["requests"]["memory"], "9Gi")
        self.assertEqual(c["spec"]["resources"]["limits"]["memory"], "20Gi")
        self.assertEqual(c["spec"]["storage"]["size"], "100Gi")
        self.assertEqual(c["spec"]["storage"]["storageClass"], "cinder-perf")

    def test_prod_parameters(self):
        p = landing("prod")["spec"]["postgresql"]["parameters"]
        self.assertEqual(p["shared_buffers"], "8GB")  # CERN's, on generation 1
        self.assertEqual(p["work_mem"], "1GB")  # CERN's; not for Trino, see LandingHeadroom
        self.assertEqual(p["effective_io_concurrency"], "20")  # CERN's
        self.assertEqual(p["max_wal_size"], "4GB")  # NOT CERN's 1GB: that writes 10% more change log
        self.assertEqual(p["checkpoint_completion_target"], "0.9")
        # Against the change log's full page images (2026-12-23).
        self.assertEqual(p["wal_compression"], "lz4")
        self.assertEqual(p["checkpoint_timeout"], "30min")
        # A dead client's session goes within minutes, not two hours (2026-12-23).
        self.assertLessEqual(int(p["tcp_keepalives_idle"]) + int(p["tcp_keepalives_interval"]) * int(p["tcp_keepalives_count"]), 180)
        self.assertEqual(p["tcp_user_timeout"], "180000")  # milliseconds
        self.assertEqual(p["idle_in_transaction_session_timeout"], "10min")
        self.assertGreater(int(p["autovacuum_max_workers"]), 3, "autovacuum_max_workers must exceed PostgreSQL's default of 3")
        self.assertLess(float(p["autovacuum_vacuum_scale_factor"]), 0.2, "autovacuum_vacuum_scale_factor must be below the 0.2 default")
        # CERN's, on generation 1. Never lower it without reading values.yaml: a restore
        # needs as many as the change log it replays.
        self.assertEqual(p["max_connections"], "250")

    def test_catalog_keeps_its_small_sizing(self):
        c = catalog("prod")
        self.assertEqual(c["spec"]["instances"], 2)
        self.assertEqual(c["spec"]["resources"]["limits"]["memory"], "1Gi")
        self.assertEqual(c["spec"]["storage"]["size"], "10Gi")



class LandingHeadroom(unittest.TestCase):
    """Failure modes of the landing primary that only show under load."""

    def landing(self):
        return next(c for c in r.of_kind(r.render_env("prod", "storage"), "Cluster")
                    if r.bootstrap(c)["database"] == "mon_data")

    def test_a_dead_replica_cannot_fill_the_primary(self):
        c = self.landing()
        cap = r.pg_bytes(c["spec"]["postgresql"]["parameters"]["max_slot_wal_keep_size"])
        disk = r.k8s_bytes(c["spec"]["storage"]["size"])
        self.assertGreater(cap, 0, "-1/0 means unlimited or none")
        self.assertLess(cap, disk * 0.3)

    def test_connections_leave_room_beside_the_collector(self):
        c = self.landing()["spec"]
        conns = int(c["postgresql"]["parameters"]["max_connections"])
        self.assertGreaterEqual(conns, 43 * 2, "collector peak measured on gen-1: 43")
        # Worst case: every allowed connection has touched all of shared_buffers, then its page
        # table is 1/512 of them (8 bytes for each 4kB), and 6MB of its own (measured
        # 2026-12-25). Trino's role runs one hash node at hash_mem_multiplier 2 in every
        # connection; the ingest, which works in one, does so with the server's work_mem
        # (measured: 1.7GB). The collector's upserts and the fetcher's inserts sort nothing.
        # Autovacuum workers at the 64MB maintenance_work_mem default, 1GB left for files.
        params, mb = c["postgresql"]["parameters"], 1024**2
        buffers = r.pg_bytes(params["shared_buffers"])
        trino = next(x for x in c["managed"]["roles"] if x["name"] == "landing_ro")["connectionLimit"]
        worst = (buffers + conns * (buffers // 512 + 6 * mb) + trino * 2 * trino_work_mem("prod")
                 + 2 * r.pg_bytes(params["work_mem"]) + int(params["autovacuum_max_workers"]) * 64 * mb + 1024 * mb)
        self.assertLess(worst, r.k8s_bytes(c["resources"]["limits"]["memory"]))

    def test_trino_does_not_get_the_servers_work_mem(self):
        # 20 joins at once, each with 1GB allowed, are 14GB beside shared_buffers.
        for env in r.ENVIRONMENTS:
            self.assertLessEqual(trino_work_mem(env), 64 * 1024**2, env)

    def test_trino_cannot_starve_the_collector(self):
        c = self.landing()["spec"]
        ro = next(x for x in c["managed"]["roles"] if x["name"] == "landing_ro")
        self.assertGreater(ro["connectionLimit"], 0)
        self.assertGreaterEqual(int(c["postgresql"]["parameters"]["max_connections"]) - ro["connectionLimit"], 43 + 20)

    def test_catalog_spreads_over_nodes_and_physical_hosts(self):
        cluster = catalog("prod")
        cat = cluster["spec"]
        a = cat["affinity"]
        # setting these would replace or disable the operator's own per-node rule
        self.assertNotIn("topologyKey", a)
        self.assertNotIn("enablePodAntiAffinity", a)
        (rule,) = a["additionalPodAntiAffinity"]["preferredDuringSchedulingIgnoredDuringExecution"]
        self.assertEqual(rule["podAffinityTerm"]["topologyKey"], "datalake.agh.edu.pl/hypervisor")
        self.assertEqual(rule["podAffinityTerm"]["labelSelector"]["matchLabels"], {"cnpg.io/cluster": cluster["metadata"]["name"], "cnpg.io/podRole": "instance"})
        cap = r.pg_bytes(cat["postgresql"]["parameters"]["max_slot_wal_keep_size"])
        self.assertTrue(0 < cap < r.k8s_bytes(cat["storage"]["size"]) * 0.3)
