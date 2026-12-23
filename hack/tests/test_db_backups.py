"""hack/db_backups.py (how far a base backup can be restored, read from the names of
the WAL files) and the order in which hack/db-backups.sh does things, with a stand-in
for kubectl. The whole of it against real servers: see test_backups.py.
"""

from __future__ import annotations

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
import db_backups as db  # noqa: E402


def files(first: int, last: int, timeline: int = 1) -> set[str]:
    return {db.file_name(timeline, n) for n in range(first, last + 1)}


class Reach(unittest.TestCase):
    def test_no_gap(self):
        self.assertEqual(db.reach(db.file_name(1, 5), files(3, 9)), db.Reach(db.file_name(1, 9), ""))

    def test_a_gap_is_the_end(self):
        r_ = db.reach(db.file_name(1, 5), files(3, 9) | files(12, 20))
        self.assertEqual(r_, db.Reach(db.file_name(1, 9), db.file_name(1, 10)))

    def test_the_first_file_is_missing(self):
        self.assertEqual(db.reach(db.file_name(1, 5), set()).last, "")
        self.assertEqual(db.reach(db.file_name(1, 5), files(6, 9)), db.Reach("", db.file_name(1, 5)))

    def test_from_one_log_to_the_next(self):
        # ...0000000000FF is followed by ...0000000100000000.
        self.assertEqual(db.file_name(1, 256), "000000010000000100000000")
        self.assertEqual(db.position("000000010000000100000000"), (1, 256))
        self.assertEqual(db.reach(db.file_name(1, 250), files(250, 260)).last, db.file_name(1, 260))

    def test_a_failover_is_not_a_gap(self):
        # The new primary goes on with the next number, or writes the same one again.
        for first in (8, 9):
            r_ = db.reach(db.file_name(1, 5), files(5, 8) | files(first, 12, timeline=2))
            self.assertEqual(r_, db.Reach(db.file_name(2, 12), ""), first)
        # But a gap at a failover is one.
        self.assertEqual(db.reach(db.file_name(1, 5), files(5, 8) | files(10, 12, timeline=2)).last, db.file_name(1, 8))

    def test_an_older_timeline_does_not_continue_a_newer_one(self):
        self.assertEqual(db.reach(db.file_name(2, 5), files(5, 6, timeline=2) | files(5, 9)).last, db.file_name(2, 6))

    def test_names_in_the_bucket(self):
        def found(key):
            match = db.WAL_FILE.search("/" + key)
            return "".join(match.groups()) if match else None

        wal = "0000000100000000000000A7"
        for suffix in ("", ".gz", ".partial", ".partial.gz"):
            self.assertEqual(found(f"catalog/wals/0000000100000000/{wal}{suffix}"), wal)
        for other in (f"catalog/wals/0000000100000000/{wal}.00000028.backup.gz", "catalog/wals/00000002.history.gz", f"catalog/base/{wal}"):
            self.assertIsNone(found(other))


class FakeBucket(db.Bucket):
    def __init__(self, wal: set[str], backups: list[dict]):
        self.name, self._wal, self._backups = "b", wal, backups

    def wal_files(self, directory):
        return self._wal

    def backups(self, directory):
        return self._backups


def backup(name: str, begin: int, end: int, status: str = "DONE") -> dict:
    return {"backup_id": name, "begin_wal": db.file_name(1, begin), "end_wal": db.file_name(1, end), "status": status}


class Chain(unittest.TestCase):
    def proves(self, wal, backups, reaches):
        try:
            FakeBucket(wal, backups).chain("catalog", db.file_name(1, reaches))
        except db.Failure:
            return False
        return True

    def test_what_counts_as_proof(self):
        self.assertTrue(self.proves(files(5, 9), [backup("a", 5, 6)], 9))
        self.assertFalse(self.proves(files(5, 9), [], 9), "WAL alone")
        self.assertFalse(self.proves(files(5, 9), [backup("a", 5, 6, "FAILED")], 9))
        self.assertFalse(self.proves(files(5, 8), [backup("a", 5, 6)], 9), "the last file has not arrived")
        self.assertFalse(self.proves(files(5, 6) | files(8, 9), [backup("a", 5, 6)], 9), "a gap")
        self.assertFalse(self.proves(files(6, 9), [backup("a", 5, 6)], 9), "made while the WAL was thrown away")
        self.assertTrue(self.proves(files(5, 6) | files(8, 20), [backup("a", 5, 6), backup("b", 9, 10)], 20), "a newer one after the gap")


KUBECTL = r"""#!/bin/bash
# Stand-in for kubectl: writes down its arguments, answers from files in $STUB.
echo "$*" >> "$STUB/calls"
if [ -e "$STUB/fails" ] && grep -q -F -f "$STUB/fails" <<<"$*"; then echo "Error from server" >&2; exit 1; fi
case "$*" in
  # The pod that looks into the bucket: from which attempt on is it content?
  *metadata.uid*) cat > /dev/null; echo x >> "$STUB/looks"; [ "$(wc -l < "$STUB/looks")" -lt "$(cat "$STUB/good-from" 2>/dev/null || echo 99)" ] || echo uid ;;
  *"get backup.postgresql.cnpg.io/x"*status.phase*) cat "$STUB/backup-phase" 2>/dev/null ;;
  *pod*status.phase*) echo Succeeded ;;
  *" -f -"*) cat >> "$STUB/stdin"; echo --- >> "$STUB/stdin"; [[ "$*" != *"-o name"* ]] || echo backup.postgresql.cnpg.io/x ;;
  *currentPrimary*) echo db-1 ;;
  *parameters.barmanObjectName*) cat "$STUB/store" ;;
  *parameters.serverName*) cat "$STUB/directory" ;;
  *"get prometheusrule"*good-until*) cat "$STUB/good-until" 2>/dev/null ;;
  *archiveAdditionalCommandArgs}*) cat "$STUB/args" 2>/dev/null ;;
  *"patch objectstore"*) [ -e "$STUB/undone" ] || echo '["--version"]' > "$STUB/args" ;;
  *lastSuccessfulBackupTime*) cat "$STUB/last" 2>/dev/null ;;
  *"count(*)"*) cat "$STUB/waiting" ;;
  *to_char*) echo 2027-01-03T02:10Z ;;
  *pg_switch_wal*) echo 0000000100000000000000A7 ;;
  *last_archived_wal*) echo t ;;
  *" df "*) echo "x 5G 1G 4G 20% /" ;;
  *check-empty-wal-archive*) [ -e "$STUB/never-archived" ] ;;
esac
"""


class Order(unittest.TestCase):
    def setUp(self):
        self.tree = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tree)
        shutil.copytree(r.REPO_ROOT / "hack" / "lib", self.tree / "hack" / "lib")
        for name in ("db-backups.sh", "db_backups.py", "s3_keys.py"):
            shutil.copy(r.REPO_ROOT / "hack" / name, self.tree / "hack" / name)
        self.values = self.tree / "envs/prod/storage/values.yaml"
        self.values.parent.mkdir(parents=True)
        shutil.copy(r.chart_dir("storage") / "values.yaml", self.values)
        self.stub = self.tree / "stub"
        self.stub.mkdir()
        for name, text in (("kubectl", KUBECTL), ("sleep", "#!/bin/bash\n")):
            (self.stub / name).write_text(text)
            (self.stub / name).chmod(0o755)
        self.answer(store="backup-catalog", directory="catalog", waiting="0")
        self.git("")

    def answer(self, **files_):
        for name, text in files_.items():
            (self.stub / name.replace("_", "-")).write_text(text)

    def git(self, directory):
        values = yaml.safe_load(self.values.read_text())
        values["backups"]["bucket"] = "bucket"
        values["backups"]["catalog"]["directory"] = directory
        self.values.write_text(yaml.safe_dump(values))

    def run_it(self, *args):
        self.answer(calls="")
        environment = {**os.environ, "BASE_BACKUP_TRIES": "15", "PATH": f"{self.stub}:{os.environ['PATH']}", "STUB": str(self.stub)}
        return subprocess.run([str(self.tree / "hack/db-backups.sh"), *args], capture_output=True, text=True, env=environment)

    def at(self, text):
        found = [i for i, call in enumerate((self.stub / "calls").read_text().splitlines()) if text in call]
        self.assertTrue(found, f"never called: {text}")
        return found[0]

    def test_the_stop_is_never_silent_and_never_leaves_a_schedule_running(self):
        run = self.run_it("stop", "catalog", "S3 refused writes")
        self.assertEqual(run.returncode, 0, run.stderr)
        # First the alert, then no more base backups, then the stop itself: wherever it
        # is interrupted, nothing looks healthy that is not.
        self.assertLess(self.at("apply -f -"), self.at("patch scheduledbackup"))
        self.assertLess(self.at("patch scheduledbackup"), self.at("patch objectstore"))
        rule = yaml.safe_load((self.stub / "stdin").read_text().split("\n---")[0])
        self.assertEqual(rule["metadata"]["labels"], {"release": "monitoring"}, "Prometheus takes only these")
        self.assertEqual(rule["spec"]["groups"][0]["rules"][0]["expr"], "vector(1)")
        self.assertIn('- {directory: catalog, until: "2027-01-03T02:10Z", why: "S3 refused writes"}', run.stdout)
        self.assertNotIn("skipEmptyWalArchiveCheck", (self.stub / "calls").read_text())

    def test_a_second_stop_keeps_the_first_time(self):
        self.answer(good_until="catalog 2027-01-01T00:00Z")
        self.assertIn('until: "2027-01-01T00:00Z"', self.run_it("stop", "catalog", "x").stdout)
        # That was the end of another directory: this one never came as far as `verify`.
        self.answer(good_until="catalog-1 2027-01-01T00:00Z")
        self.assertIn('until: "2027-01-03T02:10Z"', self.run_it("stop", "catalog", "x").stdout)

    def test_a_database_that_never_archived_needs_the_annotation(self):
        self.answer(never_archived="")
        self.assertEqual(self.run_it("stop", "catalog", "x").returncode, 0)
        self.assertLess(self.at("skipEmptyWalArchiveCheck=enabled"), self.at("patch objectstore"))

    def test_nothing_keeps_the_stop_from_happening(self):
        # The disk is filling. A sync that gave up early has not made the ScheduledBackup.
        for broken, warning in (
            ("patch scheduledbackup", "is not suspended"),
            ("apply -f -", "no alert says"),
            ("to_char", 'until: "unknown"'),
            ("patch scheduledbackup\napply -f -\nto_char\nget prometheusrule", "is not suspended"),
        ):
            self.answer(fails=broken + "\n", args="")
            run = self.run_it("stop", "catalog", "x")
            self.assertEqual(run.returncode, 0, broken + run.stderr)
            self.at("patch objectstore")
            self.assertIn(warning, run.stdout + run.stderr)
        self.answer(fails="patch objectstore\n", args="")
        self.assertNotEqual(self.run_it("stop", "catalog", "x").returncode, 0)

    def test_a_stop_that_does_not_hold_is_a_failure(self):
        self.answer(undone="")
        run = self.run_it("stop", "catalog", "x")
        self.assertEqual(run.returncode, 1)
        self.assertIn("undone it", run.stderr)
        self.assertIn("- {directory: catalog, until:", run.stdout, "what belongs into Git is said all the same")

    def test_nothing_to_stop(self):
        self.answer(store="backup-off-catalog", directory="none")
        self.assertIn("off already", self.run_it("stop", "catalog", "x").stdout)
        self.assertNotIn("patch", (self.stub / "calls").read_text())

    def test_verify_refuses_what_it_cannot_prove(self):
        self.assertIn("gives catalog no directory", self.run_it("verify", "catalog").stderr)
        self.git("catalog-2")
        run = self.run_it("verify", "catalog")
        self.assertIn("not after 10 minutes. Is it merged", run.stderr, "the Cluster still has the old one")
        self.git("catalog")
        self.answer(args='["--version"]')
        run = self.run_it("verify", "catalog")
        self.assertEqual(run.returncode, 1)
        self.assertIn("was stopped by hand", run.stderr)

    def test_verify_asks_for_a_base_backup_if_none_comes(self):
        self.git("catalog")
        run = self.run_it("verify", "catalog")
        self.assertIn("asked for one: backup.postgresql.cnpg.io/x", run.stdout)
        self.assertEqual(run.returncode, 1)
        self.assertIn("none after 6 hours", run.stderr)
        self.assertEqual((self.stub / "stdin").read_text().count("kind: Backup"), 1)

    def test_verify_replaces_a_base_backup_that_began_too_early(self):
        """Both databases, 2026-12-22: Barman said DONE, the first WAL file was missing."""
        self.git("catalog")
        self.answer(last="2026-12-22T18:01:31Z", good_from="2", backup_phase="completed")
        run = self.run_it("verify", "catalog")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn("asked for a newer base backup (1 of 3)", run.stdout)
        # Without a new checkpoint the newer one would begin where the old one did.
        self.assertLess(self.at("-XAtqc checkpoint"), self.at("create -o name -f -"))
        self.assertIn("catalog can be restored from catalog", run.stdout)
        self.assertEqual((self.stub / "stdin").read_text().count("kind: Backup"), 1)

    def test_verify_gives_up_when_newer_ones_do_not_help(self):
        self.git("catalog")
        self.answer(last="2026-12-22T18:01:31Z", backup_phase="completed")
        run = self.run_it("verify", "catalog")
        self.assertEqual(run.returncode, 1)
        self.assertNotIn("can be restored", run.stdout)
        self.assertEqual((self.stub / "stdin").read_text().count("kind: Backup"), 3)

    def test_the_alert_by_hand_goes_only_after_the_proof(self):
        self.git("catalog")
        self.answer(last="2027-01-03T03:00:00Z")
        # The pod that looks into the bucket fails here (no Job controller).
        run = self.run_it("verify", "catalog")
        self.assertEqual(run.returncode, 1)
        self.assertNotIn("delete prometheusrule", (self.stub / "calls").read_text())


if __name__ == "__main__":
    unittest.main()
