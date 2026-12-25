"""Backups of the two databases (envs/prod/storage/values.yaml, `backups`), off
until the platform team has installed CloudNativePG's Barman Cloud plugin.

A Cluster that names a plugin the operator does not have is no longer
reconciled, and an archiver that cannot write fills the primary's volume: so the
gate is pinned, and its alerts are unit-tested with promtool.

One directory in the bucket is one unbroken chain of WAL (templates/db-backups.yaml).
On 2026-12-22 the whole life of a backup was rehearsed with these charts, the scripts
in hack/, a real Kubernetes API server, PostgreSQL 16, Barman 3.20.1 and the plugin's
own archiving code: on, an S3 that refuses writes, the stop, on again, restore, and the
contents compared. The changes of the Cluster went through CloudNativePG's own webhook
code, and the plugin's own code made the same pod for all of them. What a render can
show of that is kept here.
"""

from __future__ import annotations

import base64
import contextlib
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

import _render as r

sys.path.insert(0, str(r.REPO_ROOT / "hack"))
import recover_database  # noqa: E402
from test_alert_rules import TESTS_DIR, production_rule_groups

ON = "prod+backups"
PLUGIN = "barman-cloud.cloudnative-pg.io"
KINDS = ("ObjectStore", "ScheduledBackup")


def by_name(docs, kind):
    return {d["metadata"]["name"]: d for d in r.of_kind(docs, kind)}


def on(*sets):
    return r.render("storage", tuple(r.ENVIRONMENTS[ON]["storage"]), sets)


def wave(doc):
    return int((doc["metadata"].get("annotations") or {}).get("argocd.argoproj.io/sync-wave", 0))


class Off(unittest.TestCase):
    def test_production_is_pinned_on(self):
        # Step 9a of the runbook, 2026-12-22. Switching it off restarts every instance.
        # Directories, stops and recoveries come and go without a change here.
        self.assertIs(r.values_of("storage", ["values.yaml"])["backups"]["enabled"], True)

    def test_no_database_is_in_a_vault_yet(self):
        # What a vault has taken stays locked for its days, whoever wants it gone: the move changes this line too, on
        # purpose (docs/runbooks/backup-vaults.md). Stops and recoveries do not.
        backups = r.values_of("storage", ["values.yaml"])["backups"]
        self.assertEqual((backups["landing"]["bucket"], backups["catalog"]["bucket"]), ("", ""))

    def test_off_renders_nothing_of_it(self):
        for env in set(r.ENVIRONMENTS) - {ON}:
            docs = r.render("storage", tuple(r.ENVIRONMENTS[env]["storage"]), ("backups.enabled=false",))
            for kind in KINDS:
                self.assertEqual(r.of_kind(docs, kind), [], env)
            for cluster in r.of_kind(docs, "Cluster"):
                self.assertNotIn("plugins", cluster["spec"], env)
            self.assertNotIn("db-backup-s3", yaml.safe_dump_all(docs), env)

    def test_kind_does_not_follow_production(self):
        self.assertIs(r.values_of("storage", ["values-kind.yaml"])["backups"]["enabled"], False)


class On(unittest.TestCase):
    def setUp(self):
        self.docs = r.render_env(ON, "storage")
        self.clusters = by_name(self.docs, "Cluster")

    def test_both_clusters_archive_to_a_store_of_their_own(self):
        stores = by_name(self.docs, "ObjectStore")
        used = []
        for name, cluster in self.clusters.items():
            (plugin,) = cluster["spec"]["plugins"]
            self.assertEqual((plugin["name"], plugin["isWALArchiver"]), (PLUGIN, True))
            used.append(plugin["parameters"]["barmanObjectName"])
            # Deprecated in 1.26, gone in 1.32, and not allowed next to a plugin.
            self.assertNotIn("backup", cluster["spec"], name)
        self.assertEqual(sorted(used), sorted(stores))

    def test_every_cluster_has_a_daily_backup(self):
        backups = by_name(self.docs, "ScheduledBackup")
        self.assertEqual({b["spec"]["cluster"]["name"] for b in backups.values()}, set(self.clusters))
        for name, backup in backups.items():
            spec = backup["spec"]
            self.assertIn(spec["cluster"]["name"], self.clusters)
            self.assertEqual((spec["method"], spec["pluginConfiguration"]["name"]), ("plugin", PLUGIN))
            fields = spec["schedule"].split()
            self.assertEqual(len(fields), 6, "CloudNativePG's schedule starts with the seconds")
            self.assertEqual(fields[3:], ["*", "*", "*"])

    def test_the_stores_use_their_own_bucket_and_key(self):
        lake = r.values_of("compute", r.ENVIRONMENTS["prod+lake"]["compute"])["global"]["lake"]
        for name, store in by_name(self.docs, "ObjectStore").items():
            configuration = store["spec"]["configuration"]
            self.assertNotEqual(configuration["destinationPath"].split("/")[2], lake["bucket"], name)
            for reference in configuration["s3Credentials"].values():
                self.assertEqual(reference["name"], "db-backup-s3", name)
            self.assertNotIn("serverName", configuration, "the plugin wants it empty")
            self.assertIs(configuration["data"].get("immediateCheckpoint"), True, f"{name}: a base backup would wait half an hour")
        (secret,) = [e for e in r.of_kind(self.docs, "ExternalSecret") if e["metadata"]["name"] == "db-backup-s3"]
        self.assertEqual({d["remoteRef"]["key"] for d in secret["spec"]["data"]}, {"db-backup-s3"})

    def test_bad_values_fail_the_render(self):
        with self.assertRaisesRegex(AssertionError, "backups.bucket is empty"):
            on("backups.bucket=")
        for value, message in (
            ("backups.catalog.retention=4w", "must be in days"),
            ("backups.catalog.directory=Big", "must consist of a-z"),
            ("backups.catalog.directory=landing", "cannot share a directory"),
        ):
            with self.assertRaisesRegex(AssertionError, message):
                on(value)

    def test_the_databases_wait_for_the_secret_and_the_backups_for_the_databases(self):
        (secret,) = [e for e in r.of_kind(self.docs, "ExternalSecret") if e["metadata"]["name"] == "db-backup-s3"]
        stores = r.of_kind(self.docs, "ObjectStore")
        schedules = r.of_kind(self.docs, "ScheduledBackup")
        databases = {wave(c) for c in self.clusters.values()}
        self.assertEqual(databases, {0})
        self.assertEqual({wave(s) for s in stores}, {-1})
        # The same wave as the stores: a broken Secret must not keep the emergency
        # stop, which is a change of the store, from being applied.
        self.assertEqual(wave(secret), -1)
        self.assertEqual({wave(s) for s in schedules}, {1})


CLOSED = "backups.catalog.closed[0].directory=catalog,backups.catalog.closed[0].until=2027-01-03,backups.catalog.closed[0].why=S3"
STATES = {
    "off": ("backups.catalog.directory=",),
    "on": (),
    "stopped": ("backups.catalog.directory=", CLOSED),
    "on again": ("backups.catalog.directory=catalog-2", CLOSED),
}


def database(docs):
    """The catalog's Cluster, whatever it is called since its last recovery."""
    (cluster,) = [c for c in r.of_kind(docs, "Cluster") if r.bootstrap(c)["database"] == "lakekeeper"]
    return cluster


def plugin(docs):
    return database(docs)["spec"]["plugins"][0]["parameters"]


class OneDirectoryIsOneChain(unittest.TestCase):
    def setUp(self):
        self.states = {name: on(*sets) for name, sets in STATES.items()}

    def test_a_closed_directory_is_never_used_again(self):
        # The default overlay archives to `catalog`.
        with self.assertRaisesRegex(AssertionError, "directory catalog of catalog.* is closed"):
            on(CLOSED)
        with self.assertRaisesRegex(AssertionError, "cannot share a directory, not even a closed one"):
            on(CLOSED, "backups.catalog.directory=catalog-2", "backups.landing.directory=catalog")
        with self.assertRaisesRegex(AssertionError, "needs directory, until and why"):
            on("backups.catalog.directory=", "backups.catalog.closed[0].directory=catalog")

    def test_every_state_has_a_store_of_its_own(self):
        used = {name: plugin(docs) for name, docs in self.states.items()}
        self.assertEqual(used["on"], {"barmanObjectName": "backup-catalog", "serverName": "catalog"})
        self.assertEqual(used["on again"], {"barmanObjectName": "backup-catalog-2", "serverName": "catalog-2"})
        self.assertEqual(used["off"], used["stopped"])
        self.assertRegex(used["off"]["barmanObjectName"], "^backup-off-catalog")
        for name, docs in self.states.items():
            # The store of another state would be one that kubectl may have changed.
            stores = by_name(docs, "ObjectStore")
            self.assertEqual(set(stores) - {"backup-landing"}, {used[name]["barmanObjectName"]})
            # Argo CD deletes a store only after the Cluster has let go of it.
            for store in stores.values():
                self.assertEqual(store["metadata"]["annotations"]["argocd.argoproj.io/sync-options"], "PruneLast=true")

    def test_only_off_makes_barman_do_nothing(self):
        for name, docs in self.states.items():
            store = by_name(docs, "ObjectStore")[plugin(docs)["barmanObjectName"]]
            wanted = ["--version"] if name in ("off", "stopped") else None
            self.assertEqual(store["spec"]["configuration"]["wal"].get("archiveAdditionalCommandArgs"), wanted, name)

    def test_no_change_of_state_touches_what_goes_into_a_pod(self):
        def without_parameters(docs):
            spec = {**database(docs)["spec"]}
            spec["plugins"] = [{k: v for k, v in p.items() if k != "parameters"} for p in spec["plugins"]]
            store = by_name(docs, "ObjectStore")[plugin(docs)["barmanObjectName"]]
            return spec, store["spec"]["instanceSidecarConfiguration"]

        for name, docs in self.states.items():
            self.assertEqual(without_parameters(docs), without_parameters(self.states["on"]), name)

    def test_the_first_base_backup_is_made_at_once_in_every_directory(self):
        # `immediate` works once per ScheduledBackup: a new directory needs a new one.
        for name, wanted in (("off", set()), ("on", {"catalog"}), ("stopped", set()), ("on again", {"catalog-2"})):
            schedules = by_name(self.states[name], "ScheduledBackup")
            self.assertEqual(set(schedules) - {"landing"}, wanted, name)
            for schedule in schedules.values():
                self.assertIs(schedule["spec"]["immediate"], True)
                # `stop` suspends it with kubectl; Argo CD would undo that if the
                # manifest said anything about it.
                self.assertNotIn("suspend", schedule["spec"])

    def test_off_also_works_for_a_database_that_never_archived(self):
        for name, docs in self.states.items():
            annotations = database(docs)["metadata"]["annotations"]
            self.assertEqual("cnpg.io/skipEmptyWalArchiveCheck" in annotations, name in ("off", "stopped"), name)

    def test_off_is_never_silent(self):
        for name, docs in self.states.items():
            alerts = {
                a["alert"]: a
                for rule in r.of_kind(docs, "PrometheusRule")
                for group in rule["spec"].get("groups", [])
                for a in group["rules"]
                if a["labels"].get("cluster") == database(docs)["metadata"]["name"]
            }
            if name in ("off", "stopped"):
                self.assertEqual(alerts["WALArchivingOff"]["expr"], "vector(1)")
                self.assertNotIn("for", alerts["WALArchivingOff"])
            else:
                self.assertNotIn("WALArchivingOff", alerts)
                self.assertIn("DatabaseBackupTooOld", alerts)
                self.assertNotIn("for", alerts["DatabaseHasNoBackup"], "no gap between the two")
            self.assertIn("WALArchivingFailing", alerts)

    def test_a_directory_may_look_like_a_boolean(self):
        docs = on("backups.catalog.directory=off")
        self.assertEqual(plugin(docs)["serverName"], "off")
        self.assertIn("off", by_name(docs, "ScheduledBackup"))


class Recovery(unittest.TestCase):
    """hack/recover_database.py on a copy of the tree, and what is rendered from it."""

    def setUp(self):
        self.tree = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tree)
        shutil.copytree(r.REPO_ROOT / "envs", self.tree / "envs")
        (self.tree / "hack").mkdir()
        shutil.copy(r.REPO_ROOT / "hack" / "recover_database.py", self.tree / "hack")
        self.values = self.tree / "envs/prod/storage/values.yaml"
        self.names = {}

    def recover(self, *args):
        return subprocess.run([sys.executable, str(self.tree / "hack/recover_database.py"), *args], capture_output=True, text=True)

    def state(self, enabled, **directories):
        """Production's values, comments and all, but in a state of the test's own."""
        text = recover_database.Text(self.values)
        text.set(str(enabled).lower(), "backups", "enabled")
        text.set("example", "backups", "bucket")
        for database, name in (("landing", "landingDb"), ("catalog", "lakekeeperDb")):
            first = text.find("backups", database, "closed")
            del text.lines[first + 1 : text.find("backups", database, "restoreFrom")]
            text.set("[]", "backups", database, "closed")
            text.set('""', "backups", database, "restoreFrom")
            text.set(directories.get(database, '""'), "backups", database, "directory")
            self.names[database] = text.get(name, "name")
        text.write()

    def switch_on(self):
        self.state(True, landing="landing", catalog="catalog")

    def render(self, chart):
        run = subprocess.run(
            ["helm", "template", str(self.tree / "envs/prod" / chart), "-n", f"datalake-{chart}",
             "-f", str(self.tree / "envs/prod" / chart / "values.yaml")], capture_output=True, text=True,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        return [d for d in yaml.safe_load_all(run.stdout) if d]

    def test_refuses_without_a_backup(self):
        self.state(True)
        before = self.values.read_text()
        run = self.recover("catalog")
        self.assertEqual((run.returncode, self.values.read_text()), (1, before))
        self.assertIn("never backed up", run.stderr)

    def test_a_new_cluster_is_made_from_the_old_ones_directory(self):
        self.switch_on()
        old = {d["metadata"]["name"]: d for d in r.of_kind(self.render("storage"), "Cluster")}
        for database in ("landing", "catalog"):
            run = self.recover(database, "--why", "test", "--name", f"{database}-new")
            self.assertEqual(run.returncode, 0, run.stderr)
        docs = self.render("storage")
        new = {d["metadata"]["name"]: d for d in r.of_kind(docs, "Cluster")}
        self.assertEqual(set(new), {"landing-new", "catalog-new"}, "the old ones are not in Git any more and stay (Prune=false)")
        for database in ("landing", "catalog"):
            spec = new[f"{database}-new"]["spec"]
            store = f"backup-{database}-new"
            self.assertEqual(spec["plugins"][0]["parameters"], {"barmanObjectName": store, "serverName": f"{database}-new"})
            (source,) = spec["externalClusters"]
            self.assertEqual(source["plugin"]["parameters"], {"barmanObjectName": store, "serverName": database})
            # Same database and owner. With them CloudNativePG sets the owner's
            # password from the new Secret after the restore; without, it would not.
            before = r.bootstrap(old[self.names[database]])
            self.assertEqual(spec["bootstrap"], {"recovery": {"source": source["name"], **before}})
            self.assertTrue(before["database"] and before["owner"])
        self.assertEqual(self.recover("catalog").returncode, 0, "a second time, from the second directory")
        self.assertIn("catalog-new-b", {d["metadata"]["name"] for d in r.of_kind(self.render("storage"), "Cluster")})

    def test_the_directory_can_be_chosen(self):
        # The newest one may have been stopped before it had a base backup.
        self.state(True, landing="landing", catalog="catalog")
        text = recover_database.Text(self.values)
        text.append('{directory: catalog-0, until: "2027-01-03T02:10Z", why: "S3"}', "backups", "catalog", "closed")
        text.write()
        before = self.values.read_text()
        self.assertIn("not a directory of catalog", self.recover("catalog", "--source", "landing").stderr)
        self.assertEqual(self.values.read_text(), before)
        self.assertEqual(self.recover("catalog", "--source", "catalog-0").returncode, 0)
        self.assertEqual(yaml.safe_load(self.values.read_text())["backups"]["catalog"]["restoreFrom"], "catalog-0")

    def test_names_go_on(self):
        for name, wanted in (("catalog", "catalog-b"), ("catalog-b", "catalog-c"), ("landing-new", "landing-new-b")):
            self.assertEqual(recover_database.next_name(name), wanted)

    def test_every_client_follows(self):
        self.switch_on()
        self.recover("landing")
        self.recover("catalog")
        for chart in r.CHARTS:
            text = yaml.safe_dump_all(self.render(chart))
            for doc in self.render(chart):
                for value in (doc.get("data") or {}).values():
                    with contextlib.suppress(Exception):
                        text += base64.b64decode(value, validate=True).decode()
            for name in self.names.values():
                # (`landing-ro` is also the name of Trino's Secret, which stays.)
                self.assertNotRegex(text, rf"\b{name}-(rw|app)\b", chart)
        new = recover_database.next_name(self.names["landing"])
        self.assertIn(f"{new}-rw.datalake-storage.svc", yaml.safe_dump_all(self.render("compute")))


class Alerts(unittest.TestCase):
    def test_alerts(self):
        promtool = shutil.which("promtool")
        if promtool is None:
            if os.environ.get("REQUIRE_PROMTOOL") == "1":
                self.fail("promtool not on PATH but REQUIRE_PROMTOOL=1")
            self.skipTest("promtool not on PATH")
        with tempfile.TemporaryDirectory() as tmp:
            groups = production_rule_groups("storage", ON)
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            full = production_rule_groups("storage", ON, keep_annotations=True)
            Path(tmp, "full.yaml").write_text(yaml.safe_dump({"groups": full}, sort_keys=False))
            tests = ["database-backups.test.yaml", "database-backups-days.test.yaml", "volume-full.test.yaml", "bucket-sizes.test.yaml"]
            for name in tests:
                shutil.copy(TESTS_DIR / name, tmp)
            for command in (["check", "rules", "full.yaml"], ["test", "rules", *tests]):
                run = subprocess.run([promtool, *command], cwd=tmp, capture_output=True, text=True)
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            # The same with one of them switched off.
            off = "database-backups-off.test.yaml"
            groups = production_rule_groups("storage", ON, sets=("backups.catalog.directory=",))
            Path(tmp, "rules.yaml").write_text(yaml.safe_dump({"groups": groups}, sort_keys=False))
            shutil.copy(TESTS_DIR / off, tmp)
            run = subprocess.run([promtool, "test", "rules", off], cwd=tmp, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)


if __name__ == "__main__":
    unittest.main()
