"""envs/prod/storage/files/wal_guard.py gives the backups of a database up before its
volume is full, and templates/wal-guard.yaml runs it with the smallest rights. The whole
of it was tried on throwaway Clusters under a self-healing Application on 2026-12-24
(docs/runbooks/volume-full.md); what can be tested without a cluster is kept here.
"""

from __future__ import annotations

import datetime
import json
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

import _render as r

sys.path.insert(0, str(r.chart_dir("storage") / "files"))
sys.path.insert(0, str(r.REPO_ROOT / "hack"))
import next_directory  # noqa: E402
import recover_database  # noqa: E402
import wal_guard as guard  # noqa: E402

NOW = datetime.datetime(2027, 1, 3, 2, 10, tzinfo=datetime.timezone.utc).timestamp()
DATABASE = {"database": "landing", "cluster": "landing", "directory": "landing", "store": "backup-landing",
            "metrics": "http://x", "volumeGi": 100, "stopBelowGB": 15, "waitingWal": 64}


def metrics(waiting=0, rows=8.3e9, wal=3.1e9, recovery=0, leave_out="", archived=NOW - 7200) -> str:
    # As the instance of a real primary prints them (CloudNativePG 1.31).
    lines = f"""# HELP cnpg_collector_pg_wal x
cnpg_collector_pg_wal{{value="count"}} 187
cnpg_collector_pg_wal{{value="size"}} {wal}
cnpg_collector_pg_wal{{value="volume_size"}} NaN
cnpg_collector_pg_wal_archive_status{{value="done"}} 20
cnpg_collector_pg_wal_archive_status{{value="ready"}} {waiting}
cnpg_pg_database_size_bytes{{datname="mon_data"}} {rows}
cnpg_pg_database_size_bytes{{datname="postgres"}} 8.1e+06
cnpg_pg_replication_in_recovery {recovery}
cnpg_pg_stat_archiver_last_archived_time {archived}
"""
    return "\n".join(line for line in lines.splitlines() if not leave_out or not line.startswith(leave_out))


class Cluster:
    """Stands in for the Kubernetes API: merge patches, and calls that fail."""

    def __init__(self, broken=()):
        self.broken, self.calls = broken, []
        self.objects = {
            "objectstores/backup-landing": {"spec": {"configuration": {"wal": {"maxParallel": 4}}}},
            "scheduledbackups/landing": {"spec": {"schedule": "x"}},
            "prometheusrules/wal-archiving-stopped-landing": {"metadata": {}, "spec": {}},
        }

    def _call(self, verb, kind, name):
        self.calls.append(f"{verb} {kind}")
        if f"{verb} {kind}" in self.broken:
            raise OSError("cannot be reached")
        return self.objects[f"{kind}/{name}"]

    def get(self, kind, name):
        return self._call("get", kind, name)

    def patch(self, kind, name, body):
        def merge(old, new):
            for key, value in new.items():
                old[key] = merge(old.get(key, {}), value) if isinstance(value, dict) else value
            return old
        return merge(self._call("patch", kind, name), body)

    def stopped(self):
        return guard.is_stopped(self.objects["objectstores/backup-landing"])


class WhenToStop(unittest.TestCase):
    def look(self, cluster=None, now=NOW, **state):
        self.cluster = cluster or Cluster()
        return guard.look_after(self.cluster, DATABASE, metrics(**state), now)

    def test_only_when_space_is_short_and_files_wait(self):
        # 100Gi leave 104 GB: with 90 in use 14 are free.
        for waiting, used, stops in ((0, 11e9, False), (4000, 80e9, False), (10, 95e9, False), (3000, 91e9, True)):
            _, problems = self.look(waiting=waiting, rows=used - 3.1e9)
            self.assertEqual(problems, [])
            self.assertEqual(self.cluster.stopped(), stops, (waiting, used))
            if not stops:
                self.assertFalse([c for c in self.cluster.calls if c.startswith("patch")])

    def test_what_it_cannot_read_is_an_error_not_a_zero(self):
        for name in ("cnpg_collector_pg_wal_archive_status", "cnpg_pg_database_size_bytes", 'cnpg_collector_pg_wal{value="size"}',
                     "cnpg_pg_replication_in_recovery", "cnpg_pg_stat_archiver_last_archived_time"):
            with self.assertRaisesRegex(guard.Failure, "missing"):
                self.look(leave_out=name)
        with self.assertRaisesRegex(guard.Failure, "not the primary"):
            self.look(recovery=1)

    def test_the_stop_is_loud_complete_and_in_this_order(self):
        self.look(waiting=3000, rows=90e9)
        self.assertEqual([c for c in self.cluster.calls if c.startswith("patch")],
                         ["patch prometheusrules", "patch scheduledbackups", "patch objectstores"])
        rule = self.cluster.objects["prometheusrules/wal-archiving-stopped-landing"]
        (alert,) = rule["spec"]["groups"][0]["rules"]
        self.assertEqual((alert["alert"], alert["expr"], alert["labels"]["severity"]), ("WALArchivingStopped", "vector(1)", "critical"))
        for text in ("2027-01-03T02:10Z", "no backup since"):
            self.assertIn(text, alert["annotations"]["summary"])
        for text in ("since 2027-01-03T00:10Z can be restored", "hack/db-backups.sh start landing"):
            self.assertIn(text, alert["annotations"]["description"])
        self.assertEqual(self.cluster.objects["objectstores/backup-landing"]["spec"]["configuration"]["wal"],
                         {"maxParallel": 4, "archiveAdditionalCommandArgs": ["--version"]})

    def test_nothing_keeps_the_stop_itself_from_being_tried(self):
        for broken in (("patch prometheusrules",), ("patch scheduledbackups",), ("get objectstores",), ("patch prometheusrules", "patch scheduledbackups")):
            cluster = Cluster(broken)
            try:
                _, problems = self.look(cluster, waiting=3000, rows=90e9)
            except OSError:
                problems = ["raised"]
            cluster.broken = ()
            self.assertTrue(cluster.stopped(), broken)
            if broken != ("get objectstores",):
                self.assertTrue(problems, "and the job has to fail")

    def test_a_half_done_stop_is_completed_and_said(self):
        cluster = Cluster(("patch prometheusrules",))
        self.look(cluster, waiting=3000, rows=90e9)
        cluster.broken = ()
        _, problems = self.look(cluster, waiting=0)
        self.assertTrue(problems)
        self.assertTrue(cluster.objects["prometheusrules/wal-archiving-stopped-landing"]["spec"]["groups"])
        self.assertEqual(self.look(cluster, waiting=0)[1], [], "and then it is quiet")

    def test_it_never_starts_anything_again_and_keeps_the_time_of_the_stop(self):
        cluster = Cluster()
        self.look(cluster, waiting=3000, rows=90e9)
        before = json.dumps(cluster.objects)
        for later, state in ((300, dict(waiting=3000, rows=90e9)), (900, dict(waiting=0, rows=90e9)), (86400, dict())):
            line, problems = self.look(cluster, NOW + later, **state)
            self.assertIn("stopped, nothing is backed up", line)
            self.assertEqual(problems, [])
        self.assertEqual(json.dumps(cluster.objects), before)

    def test_a_stop_that_does_not_help_is_said(self):
        cluster = Cluster()
        self.look(cluster, waiting=3000, rows=90e9)
        _, problems = self.look(cluster, NOW + 7200, waiting=3200, rows=90e9)
        self.assertIn("still waiting", problems[0])


    def test_a_new_cluster_that_never_archived_needs_a_person_at_once(self):
        cluster = Cluster()
        self.look(cluster, waiting=3000, rows=90e9, archived=-1)
        self.assertTrue(cluster.stopped())
        _, problems = self.look(cluster, NOW + 300, waiting=3010, rows=90e9, archived=-1)
        self.assertIn('hack/db-backups.sh stop landing "why"', problems[0])
        # After a failover the counters begin anew, too; there the stop works and nothing waits.
        self.assertEqual(self.look(cluster, NOW + 300, waiting=0, archived=-1)[1], [])


class Chart(unittest.TestCase):
    def setUp(self):
        self.docs = r.render_env("prod+backups", "storage")

    def one(self, kind, name):
        (found,) = [d for d in r.of_kind(self.docs, kind) if d["metadata"]["name"] == name]
        return found

    def test_its_rights_are_six_objects_by_name(self):
        stores = [d["metadata"]["name"] for d in r.of_kind(self.docs, "ObjectStore")]
        schedules = [d["metadata"]["name"] for d in r.of_kind(self.docs, "ScheduledBackup")]
        rules = {x["resources"][0]: x for x in self.one("Role", "wal-guard")["rules"]}
        self.assertEqual(set(rules), {"objectstores", "scheduledbackups", "prometheusrules"})
        self.assertEqual(sorted(rules["objectstores"]["resourceNames"]), sorted(stores))
        self.assertEqual(sorted(rules["scheduledbackups"]["resourceNames"]), sorted(schedules))
        for rule in rules.values():
            self.assertEqual((rule["verbs"], len(rule["resourceNames"])), (["get", "patch"], 2))
        self.assertNotIn("wal-guard", yaml.safe_dump_all(d for d in self.docs if d["kind"] in ("ClusterRole", "ClusterRoleBinding")))
        pod = self.one("CronJob", "wal-guard")["spec"]["jobTemplate"]["spec"]["template"]["spec"]
        self.assertNotIn("secret", yaml.safe_dump(pod).lower())

    def test_it_looks_at_what_the_databases_use(self):
        (env,) = self.one("CronJob", "wal-guard")["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["env"]
        databases = {d["cluster"]: d for d in json.loads(env["value"])}
        for cluster in r.of_kind(self.docs, "Cluster"):
            name, spec = cluster["metadata"]["name"], cluster["spec"]
            mine, parameters = databases.pop(name), spec["plugins"][0]["parameters"]
            self.assertEqual((mine["store"], mine["directory"]), (parameters["barmanObjectName"], parameters["serverName"]))
            self.assertEqual(f"{mine['volumeGi']}Gi", spec["storage"]["size"])
            service = self.one("Service", re.match(r"http://([a-z0-9-]+)\.", mine["metrics"]).group(1))
            self.assertEqual(service["spec"]["selector"], {"cnpg.io/cluster": name, "cnpg.io/instanceRole": "primary"})
            allowed = [f for rule in self.one("NetworkPolicy", name)["spec"]["ingress"] if {"port": 9187, "protocol": "TCP"} in rule["ports"] for f in rule["from"]]
            self.assertIn({"podSelector": {"matchLabels": {"app": "wal-guard"}}}, allowed)
        self.assertEqual(databases, {})

    def test_git_says_nothing_about_what_the_stop_sets(self):
        """Argo CD's self-heal would undo it within seconds if it did."""
        for store in r.of_kind(self.docs, "ObjectStore"):
            self.assertNotIn("archiveAdditionalCommandArgs", store["spec"]["configuration"]["wal"])
        for schedule in r.of_kind(self.docs, "ScheduledBackup"):
            self.assertNotIn("suspend", schedule["spec"])
        rules = [d for d in r.of_kind(self.docs, "PrometheusRule") if d["metadata"]["name"].startswith("wal-archiving-stopped-")]
        self.assertEqual([d["spec"] for d in rules], [{}, {}])
        self.assertEqual({d["metadata"]["labels"]["release"] for d in rules}, {"monitoring"})
        self.assertFalse([d for d in rules if "annotations" in d["metadata"]])

    def test_the_mark_must_make_sense(self):
        for value, message in (("backups.landing.stopBelowGB=0", "stopBelowGB of"), ("backups.catalog.stopBelowGB=6", "stopBelowGB of"),
                               ("landingDb.storageSize=1Ti", "must be in Gi")):
            with self.assertRaisesRegex(AssertionError, message):
                r.render("storage", tuple(r.ENVIRONMENTS["prod+backups"]["storage"]), (value,))

    def test_one_image_everywhere(self):
        script = (r.REPO_ROOT / "hack/db-backups.sh").read_text()
        self.assertIn(f'SIDECAR="{r.values_of("storage", ["values.yaml"])["backups"]["toolsImage"]}"', script)


class NextDirectory(unittest.TestCase):
    def setUp(self):
        self.values = Path(tempfile.mkdtemp(), "values.yaml")
        self.values.write_text((r.chart_dir("storage") / "values.yaml").read_text())
        patch = mock.patch.dict(recover_database.VALUES, storage=self.values)
        patch.start()
        self.addCleanup(patch.stop)

    def backups(self):
        return yaml.safe_load(self.values.read_text())["backups"]

    def test_closes_the_old_one_and_changes_nothing_else(self):
        for database in ("landing", "catalog"):
            before, old = self.backups(), self.backups()[database]["directory"]
            comments = [line for line in self.values.read_text().splitlines() if line.lstrip().startswith("#")]
            new = next_directory.next_directory(database, old, "2027-01-03T00:10Z", 'S3 "refused"', today=datetime.date(2027, 1, 4))
            self.assertEqual(new, f"{old}-20270104")
            after = self.backups()
            self.assertEqual(after[database]["closed"][-1], {"directory": old, "until": "2027-01-03T00:10Z", "why": "S3  refused "})
            before[database]["closed"].append(after[database]["closed"][-1])
            before[database]["directory"] = new
            self.assertEqual(after, before)
            self.assertEqual(comments, [line for line in self.values.read_text().splitlines() if line.lstrip().startswith("#")])

    def test_the_date_is_replaced_not_added(self):
        self.assertEqual(next_directory.default_name("landing-20270104", datetime.date(2027, 2, 1)), "landing-20270201")

    def test_refuses(self):
        old = self.backups()["landing"]["directory"]
        text = self.values.read_text()
        for arguments, message in ((("other", "x", "y"), "current main"), ((old, "x", "y", old), "already"),
                                   ((old, "x", "y", "catalog-b"), "already"), ((old, "x", "y", "Big"), "only")):
            with self.assertRaisesRegex(recover_database.Refused, message):
                next_directory.next_directory("landing", *arguments)
        self.assertEqual(self.values.read_text(), text)


if __name__ == "__main__":
    unittest.main()
