"""Backups of the two databases (envs/prod/storage/values.yaml, `backups`), off
until the platform team has installed CloudNativePG's Barman Cloud plugin.

A Cluster that names a plugin the operator does not have is no longer
reconciled, and an archiver that cannot write fills the primary's volume: so the
gate is pinned, and its alerts are unit-tested with promtool.

The emergency stop (`archiving: false`) must not change anything that goes into a
pod. That this is so, and that it does stop the archiving, was tried on 2026-12-22
with the plugin's own Go code (v0.16.0), these rendered objects and Barman 3.20.1:
S3 unreachable, the call returns success and the pod patch is the same to the byte.
Here the parts are kept that a render can show.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml

import _render as r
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
    def test_production_is_pinned_off(self):
        backups = r.values_of("storage", ["values.yaml"])["backups"]
        self.assertIs(backups["enabled"], False)
        # On in a second merge, after the restart that `enabled` causes.
        self.assertEqual((backups["landing"]["archiving"], backups["catalog"]["archiving"]), (False, False))

    def test_off_renders_nothing_of_it(self):
        for env in set(r.ENVIRONMENTS) - {ON}:
            docs = r.render_env(env, "storage")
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
        self.assertEqual(set(backups), set(self.clusters))
        for name, backup in backups.items():
            spec = backup["spec"]
            self.assertEqual(spec["cluster"]["name"], name)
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
        (secret,) = [e for e in r.of_kind(self.docs, "ExternalSecret") if e["metadata"]["name"] == "db-backup-s3"]
        self.assertEqual({d["remoteRef"]["key"] for d in secret["spec"]["data"]}, {"db-backup-s3"})

    def test_bad_values_fail_the_render(self):
        with self.assertRaisesRegex(AssertionError, "backups.bucket is empty"):
            r.render("storage", ("values.yaml",), ("backups.enabled=true",))
        for value, message in (
            ("backups.catalog.archiving=no", "must be true or false"),
            ("backups.catalog.retention=4w", "must be in days"),
            ("backups.catalog.restoreFrom=catalog", "give it another serverName"),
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


class EmergencyStop(unittest.TestCase):
    def setUp(self):
        self.on, self.off = on(), on("backups.catalog.archiving=false")

    def test_it_is_the_one_argument_that_makes_barman_do_nothing(self):
        for docs, wanted in ((self.on, None), (self.off, ["--version"])):
            wal = by_name(docs, "ObjectStore")["catalog-backup"]["spec"]["configuration"]["wal"]
            self.assertEqual(wal.get("archiveAdditionalCommandArgs"), wanted)

    def test_it_changes_nothing_that_goes_into_a_pod(self):
        before, after = (by_name(d, "Cluster")["catalog"] for d in (self.on, self.off))
        self.assertEqual(before["spec"], after["spec"], "a change of the Cluster's spec can restart it")
        before, after = (by_name(d, "ObjectStore")["catalog-backup"]["spec"] for d in (self.on, self.off))
        self.assertEqual(before["instanceSidecarConfiguration"], after["instanceSidecarConfiguration"])

    def test_it_also_works_for_a_database_that_never_archived(self):
        name = "cnpg.io/skipEmptyWalArchiveCheck"
        self.assertNotIn(name, by_name(self.on, "Cluster")["catalog"]["metadata"]["annotations"])
        self.assertEqual(by_name(self.off, "Cluster")["catalog"]["metadata"]["annotations"][name], "enabled")

    def test_no_base_backup_is_made_meanwhile(self):
        self.assertIs(by_name(self.on, "ScheduledBackup")["catalog"]["spec"]["suspend"], False)
        self.assertIs(by_name(self.off, "ScheduledBackup")["catalog"]["spec"]["suspend"], True)

    def test_everything_else_stays_the_alerts_too(self):
        def others(docs):
            touched = {("ObjectStore", "catalog-backup"), ("ScheduledBackup", "catalog"), ("Cluster", "catalog")}
            return {k: d for d in docs if (k := (d["kind"], d["metadata"]["name"])) not in touched}

        self.assertEqual(others(self.on), others(self.off))


class Recovery(unittest.TestCase):
    def test_a_new_cluster_is_made_from_the_old_ones_backup(self):
        # `archiving: false` belongs to it: the old primary, if it still runs, reads
        # the new serverName too, and a directory it had written to would be refused.
        docs = on(
            "backups.landing.restoreFrom=landing", "backups.landing.serverName=landing-2", "backups.landing.archiving=false"
        )
        store = by_name(docs, "ObjectStore")["landing-backup"]["spec"]["configuration"]
        self.assertEqual(store["wal"]["archiveAdditionalCommandArgs"], ["--version"])
        before, after = (by_name(d, "Cluster")["landing"]["spec"] for d in (on(), docs))
        self.assertEqual(after["plugins"][0]["parameters"]["serverName"], "landing-2")
        (source,) = after["externalClusters"]
        self.assertEqual(source["plugin"]["parameters"], {"barmanObjectName": "landing-backup", "serverName": "landing"})
        # Same database, owner and Secret: whoever logs in notices no difference.
        self.assertEqual(after["bootstrap"], {"recovery": {"source": source["name"], **before["bootstrap"]["initdb"]}})
        self.assertNotIn("externalClusters", before)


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
            tests = ["database-backups.test.yaml", "database-backups-days.test.yaml"]
            for name in tests:
                shutil.copy(TESTS_DIR / name, tmp)
            for command in (["check", "rules", "full.yaml"], ["test", "rules", *tests]):
                run = subprocess.run([promtool, *command], cwd=tmp, capture_output=True, text=True)
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)


if __name__ == "__main__":
    unittest.main()
