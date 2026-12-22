"""Backups of the two databases (envs/prod/storage/values.yaml, `backups`), off
until the platform team has installed CloudNativePG's Barman Cloud plugin.

A Cluster that names a plugin the operator does not have is no longer
reconciled, and an archiver that cannot write fills the primary's volume: so the
gate is pinned, and its alerts are unit-tested with promtool.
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


class Off(unittest.TestCase):
    def test_production_is_pinned_off(self):
        self.assertIs(r.values_of("storage", ["values.yaml"])["backups"]["enabled"], False)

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

    def test_an_unset_bucket_fails_the_render(self):
        with self.assertRaisesRegex(AssertionError, "backups.bucket is empty"):
            r.render("storage", ("values.yaml",), ("backups.enabled=true",))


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
            shutil.copy(TESTS_DIR / "database-backups.test.yaml", tmp)
            for command in (["check", "rules", "full.yaml"], ["test", "rules", "database-backups.test.yaml"]):
                run = subprocess.run([promtool, *command], cwd=tmp, capture_output=True, text=True)
                self.assertEqual(run.returncode, 0, run.stdout + run.stderr)


if __name__ == "__main__":
    unittest.main()
