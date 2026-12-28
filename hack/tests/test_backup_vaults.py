"""The database vaults (docs/runbooks/backup-vaults.md): what a move renders, and that the backup tools know which bucket
a directory lies in."""

from __future__ import annotations

import io
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

import _render as r

sys.path.insert(0, str(r.REPO_ROOT / "hack"))
import next_directory  # noqa: E402
import recover_database  # noqa: E402


def docs(chart="storage", *sets):
    return r.render(chart, tuple(r.ENVIRONMENTS["prod"][chart]), sets)


def named(documents, kind):
    return {d["metadata"]["name"]: d for d in r.of_kind(documents, kind)}


def exporter_env(documents):
    env = named(documents, "Deployment")["bucket-sizes"]["spec"]["template"]["spec"]["containers"][0]["env"]
    return {e["name"]: e.get("value") for e in env}


def alerts(documents):
    return [rule for d in r.of_kind(documents, "PrometheusRule") for g in d["spec"].get("groups") or [] for rule in g["rules"]]


# No database in a vault and no recovery under way, whatever production is doing: a move or a recovery is merged in a
# hurry, and must not find the tests red (values-backups.yaml says the same of itself).
AT_HOME = tuple(f"backups.{database}.{key}=" for database in ("landing", "catalog") for key in ("bucket", "restoreFrom", "restoreUntil"))


class Gates(unittest.TestCase):
    MOVED = (*AT_HOME, "backups.catalog.bucket=alice-platform-vault", "backups.catalog.directory=catalog-x",
             "backups.catalog.restoreFrom=catalog")  # a closed directory that lies in the ordinary bucket

    def test_with_no_database_in_a_vault_nothing_of_it_is_there(self):
        prod = docs("storage", *AT_HOME)
        self.assertNotIn("NEWEST_LOCKED", exporter_env(prod))
        self.assertFalse([a["alert"] for a in alerts(prod) if a["alert"].startswith("Vault")])
        self.assertFalse([name for name in named(prod, "ObjectStore") if name.startswith("restore-")])

    def test_a_database_moved_to_a_vault(self):
        moved = docs("storage", *self.MOVED)
        stores = {name: s["spec"]["configuration"]["destinationPath"] for name, s in named(moved, "ObjectStore").items()}
        self.assertEqual(stores["backup-catalog-x"], "s3://alice-platform-vault/")
        self.assertEqual(stores["restore-catalog"], "s3://alice-datalake-v2-db-backups/")
        name = yaml.safe_load((r.chart_dir("storage") / "values.yaml").read_text())["lakekeeperDb"]["name"]  # a recovery renames it
        cluster = next(c for c in r.of_kind(moved, "Cluster") if c["metadata"]["name"] == name)
        self.assertEqual(cluster["spec"]["externalClusters"][0]["plugin"]["parameters"]["barmanObjectName"], "restore-catalog")
        self.assertEqual(exporter_env(moved)["NEWEST_LOCKED"], "alice-platform-vault/catalog-x/base/")
        expressions = {a["alert"]: a["expr"] for a in alerts(moved)}
        self.assertIn('bucket="alice-platform-vault",mode="COMPLIANCE"} >= 30', expressions["VaultWithoutDefaultLock"])
        self.assertIn(">= 28", expressions["VaultBackupNotLocked"])
        self.assertIn('mode="COMPLIANCE",prefix="catalog-x/base/"', expressions["VaultBackupNotLocked"])
        sidecar = {name: s["spec"]["instanceSidecarConfiguration"] for name, s in named(moved, "ObjectStore").items()}
        self.assertEqual(sidecar["restore-catalog"]["resources"], sidecar["backup-catalog-x"]["resources"])

    def test_the_environment_with_backups_on_does_not_follow_a_move(self):
        own = yaml.safe_load((r.chart_dir("storage") / "values-backups.yaml").read_text())["backups"]
        for database in ("landing", "catalog"):
            self.assertEqual((own[database]["bucket"], own[database]["restoreUntil"]), ("", ""), database)

    def test_a_recovery_up_to_a_moment(self):
        for database, cluster in (("catalog", "lakekeeperDb"), ("landing", "landingDb")):
            values = yaml.safe_load((r.chart_dir("storage") / "values.yaml").read_text())
            name, before = values[cluster]["name"], values["backups"][database]["closed"][-1]["directory"]
            recovery = lambda *sets: next(c for c in r.of_kind(docs("storage", *AT_HOME, f"backups.{database}.restoreFrom={before}", *sets), "Cluster")
                                          if c["metadata"]["name"] == name)["spec"]["bootstrap"]["recovery"]
            self.assertNotIn("recoveryTarget", recovery(), database)
            # A string: unquoted, YAML would make a timestamp of it.
            upto = recovery(f"backups.{database}.restoreUntil=2027-01-03T11:00:00Z")
            self.assertEqual(upto["recoveryTarget"], {"targetTime": "2027-01-03T11:00:00Z"}, database)
            self.assertIn("database", upto)

    def test_a_vault_nobody_knows_the_lock_of_fails_the_render(self):
        with self.assertRaises(Exception):
            docs("storage", *AT_HOME, "backups.catalog.bucket=somewhere", "backups.catalog.directory=catalog-x")


class Tools(unittest.TestCase):
    """The values as next_directory.py writes them, read by hack/db-backups.sh: which bucket it looks into."""

    def setUp(self):
        self.tree = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tree)
        shutil.copytree(r.REPO_ROOT / "hack" / "lib", self.tree / "hack" / "lib")
        for name in ("db-backups.sh", "db_backups.py", "s3_keys.py"):
            shutil.copy(r.REPO_ROOT / "hack" / name, self.tree / "hack" / name)
        (self.tree / "envs/prod/storage").mkdir(parents=True)
        self.values = self.tree / "envs/prod/storage/values.yaml"
        shutil.copy(r.chart_dir("storage") / "values.yaml", self.values)
        for module in (recover_database, next_directory):
            patcher = mock.patch.dict(module.VALUES, {"storage": self.values})
            patcher.start()
            self.addCleanup(patcher.stop)
        text = recover_database.Text(self.values)  # both databases in the ordinary bucket, whatever production is doing
        for database in ("landing", "catalog"):
            text.set('""', "backups", database, "bucket")
        text.write()

    def move(self, database, new, **more):
        now = recover_database.Text(self.values).get("backups", database, "directory")
        next_directory.next_directory(database, now, "2027-01-02T00:00Z", "a test", new, **more)

    def buckets(self, *args):
        run = subprocess.run([str(self.tree / "hack/db-backups.sh"), *args, "--print"], capture_output=True, text=True, check=True)
        return re.findall(r'name: BACKUP_BUCKET, value: "([^"]*)"', run.stdout)

    def test_each_directory_is_looked_for_where_it_lies(self):
        old = recover_database.Text(self.values).get("backups", "catalog", "directory")
        self.move("catalog", "catalog-v", bucket="alice-platform-vault")
        self.assertEqual(self.buckets("chain", "catalog-v"), ["alice-platform-vault"])
        self.assertEqual(self.buckets("chain", old), ["alice-datalake-v2-db-backups"])
        self.move("catalog", "catalog-w")  # after a stop: the database stays where it is
        self.assertEqual(self.buckets("chain", "catalog-w"), ["alice-platform-vault"])
        self.assertEqual(self.buckets("chain", "catalog-v"), ["alice-platform-vault"], "noted when it was closed")

    def test_originals_may_take_longer_than_the_other_jobs(self):
        printed = lambda *args: subprocess.run([str(self.tree / "hack/db-backups.sh"), *args, "--print"], capture_output=True,
                                               text=True, check=True).stdout
        self.assertIn("activeDeadlineSeconds: 43200\n", printed("originals", "some-vault-directory", "some-new-directory"))
        self.assertIn("activeDeadlineSeconds: 900\n", printed("chain"))

    def test_a_recovery_to_a_moment_is_written_and_the_next_one_takes_it_away(self):
        others = {}
        for tier in ("compute", "orchestration"):
            others[tier] = self.tree / f"{tier}.yaml"
            shutil.copy(r.chart_dir(tier) / "values.yaml", others[tier])
        written = lambda: yaml.safe_load(self.values.read_text())["backups"]["catalog"]["restoreUntil"]
        with mock.patch.dict(recover_database.VALUES, others):
            recover_database.recover("catalog", "", "2027-01-04T00:00Z", "a test", target="2027-01-03T11:00:00Z")
            self.assertEqual(written(), "2027-01-03T11:00:00Z")
            self.assertIsInstance(written(), str)
            recover_database.recover("catalog", "", "2027-01-05T00:00Z", "a test")
            self.assertEqual(written(), "")

    def test_after_a_recovery_of_the_catalog_the_reread_is_printed_one_day_earlier(self):
        others = {}
        for tier in ("compute", "orchestration"):
            others[tier] = self.tree / f"{tier}.yaml"
            shutil.copy(r.chart_dir(tier) / "values.yaml", others[tier])
        for args, line in ((["--target-time", "2027-01-03T11:00:00Z"], "INGEST_REREAD_SINCE=2027-01-02T11:00:00 run-nightly"),
                           (["--until", "2027-03-01T00:30Z"], "INGEST_REREAD_SINCE=2027-02-28T00:30:00 run-nightly")):
            with self.subTest(args=args), mock.patch.dict(recover_database.VALUES, others), \
                    mock.patch("sys.stdout", io.StringIO()) as out:
                self.assertEqual(recover_database.main(["catalog", *args]), 0)
            self.assertIn(f"    hack/try-ingest.sh -e {line}\n", out.getvalue())
            self.assertIn(f"    hack/try-ingest.sh -e {line.replace('run-nightly', 'run-texts')}\n", out.getvalue())

    def test_a_moment_written_otherwise_is_refused_before_anything_changes(self):
        before = self.values.read_text()
        for wrong in ("2027-01-03", "2027-01-03T11:00Z", "2027-01-03T11:00:00+01:00", "yesterday"):
            with self.subTest(wrong=wrong), mock.patch("sys.stderr"), self.assertRaises(SystemExit):
                recover_database.main(["catalog", "--target-time", wrong])
        self.assertEqual(self.values.read_text(), before)

    def test_originals_go_from_the_vault_into_a_new_directory_of_the_ordinary_bucket(self):
        self.move("catalog", "catalog-v", bucket="alice-platform-vault")
        command = [str(self.tree / "hack/db-backups.sh"), "originals", "catalog-v"]
        printed = subprocess.run([*command, "catalog-back", "--print"], capture_output=True, text=True, check=True).stdout
        self.assertIn('{name: BACKUP_BUCKET, value: "alice-platform-vault"}', printed)
        self.assertIn('{name: TARGET_BUCKET, value: "alice-datalake-v2-db-backups"}', printed)
        for taken in ("catalog-v", "landing-19", recover_database.Text(self.values).get("backups", "landing", "directory")):
            refused = subprocess.run([*command, taken, "--print"], capture_output=True, text=True)
            self.assertNotEqual(refused.returncode, 0, taken)

    def test_a_taken_name_is_refused_however_slowly_yq_writes_and_when_it_fails(self):
        real = shutil.which("yq")
        stubs = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, stubs)
        slow = f'#!/usr/bin/env bash\n{real} "$@" | while IFS= read -r line; do printf "%s\\n" "$line" || exit 1; sleep 0.05; done\n'
        failing = f'#!/usr/bin/env bash\ncase "$*" in *closed*) echo "no" >&2; exit 1 ;; esac\nexec {real} "$@"\n'
        taken = recover_database.Text(self.values).get("backups", "landing", "directory")
        for how, script in (("slow", slow), ("failing", failing)):
            with self.subTest(how=how):
                (stubs / "yq").write_text(script)
                (stubs / "yq").chmod(0o755)
                run = subprocess.run([str(self.tree / "hack/db-backups.sh"), "originals", "some-vault-directory", taken, "--print"],
                                     capture_output=True, text=True, env={**os.environ, "PATH": f"{stubs}:{os.environ['PATH']}"})
                self.assertNotEqual(run.returncode, 0, run.stdout[:300])

    def test_try_asks_every_bucket_a_database_writes_to(self):
        self.assertEqual(self.buckets("try"), ["alice-datalake-v2-db-backups"])
        self.move("catalog", "catalog-v", bucket="alice-platform-vault")
        self.assertEqual(self.buckets("try"), ["alice-datalake-v2-db-backups", "alice-platform-vault"])

    def test_chain_without_a_directory_looks_into_a_vault_too(self):
        self.move("landing", "landing-v", bucket="alice-datalake-v2-vault-landing")
        self.assertEqual(self.buckets("chain"), ["alice-datalake-v2-db-backups", "alice-datalake-v2-vault-landing"])


if __name__ == "__main__":
    unittest.main()
