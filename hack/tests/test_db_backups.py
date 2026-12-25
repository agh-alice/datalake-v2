"""hack/db_backups.py (how far a base backup can be restored, read from the names of
the WAL files) and the order in which hack/db-backups.sh does things, with a stand-in
for kubectl. The whole of it against real servers: see test_backups.py.
"""

from __future__ import annotations

import io
import os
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
import db_backups as db  # noqa: E402
from recover_database import Text  # noqa: E402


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


class Versions:
    """A vault and an ordinary bucket, as far as `originals` uses them. A name's versions are listed newest first."""

    def __init__(self, vault: dict[str, list[bytes]]):
        self.vault = vault  # name: what was written, oldest first
        self.bucket: dict[str, bytes] = {}

    def list_objects_v2(self, Bucket, Prefix, **more):
        found = [{"Key": k, "Size": len(v)} for k, v in sorted(self.bucket.items()) if k.startswith(Prefix)]
        return {"Contents": found, "KeyCount": len(found)}

    def get_paginator(self, name):
        def paginate(Bucket, Prefix):
            if name == "list_objects_v2":
                yield self.list_objects_v2(Bucket, Prefix)
            else:
                yield {"Versions": [{"Key": k, "VersionId": str(i), "Size": len(history[i])} for k, history in sorted(self.vault.items())
                                    if k.startswith(Prefix) for i in reversed(range(len(history)))]}

        return mock.Mock(paginate=paginate)

    def get_object(self, Bucket, Key, VersionId):
        return {"Body": io.BytesIO(self.vault[Key][int(VersionId)])}

    def copy(self, source, bucket, key, Config=None):
        self.bucket[key] = self.vault[source["Key"]][int(source["VersionId"])]


class Originals(unittest.TestCase):
    def setUp(self):
        self.s3 = Versions({"landing-x/base/b1/data.tar.gz": [b"base", b"ransom"], "landing-x/wals/1.gz": [b"wal one", b"ran"],
                            "landing-xy/wals/9.gz": [b"another directory"]})

    def originals(self):
        with mock.patch("sys.stdout", io.StringIO()):
            db.originals(self.s3, "vault", "landing-x", "ordinary", "recovered")

    def test_every_name_comes_back_as_first_written(self):
        self.originals()
        self.assertEqual(self.s3.bucket, {"recovered/base/b1/data.tar.gz": b"base", "recovered/wals/1.gz": b"wal one"})

    def test_of_backup_info_the_first_version_that_says_done(self):
        # Barman writes it twice: STARTED, then DONE. One that never finished stays as it started.
        self.s3.vault = {"landing-x/base/b1/backup.info": [b"status=STARTED\n", b"status=DONE\n", b"status=DONE\nransom\n"],
                         "landing-x/base/b2/backup.info": [b"status=STARTED\n", b"ransom"]}
        self.originals()
        self.assertEqual(self.s3.bucket, {"recovered/base/b1/backup.info": b"status=DONE\n", "recovered/base/b2/backup.info": b"status=STARTED\n"})

    def test_a_run_that_was_cut_short_is_gone_on_with(self):
        self.s3.bucket["recovered/wals/1.gz"] = b"wal one"
        self.originals()
        self.assertEqual(len(self.s3.bucket), 2)

    def test_a_directory_with_other_things_in_it_is_left_alone(self):
        self.s3.bucket["recovered/base/b0/data.tar.gz"] = b"somebody's"
        with self.assertRaises(db.Failure):
            self.originals()
        self.assertEqual(list(self.s3.bucket), ["recovered/base/b0/data.tar.gz"])

    def test_an_empty_directory_of_the_vault_is_a_failure(self):
        with self.assertRaises(db.Failure):
            db.originals(Versions({}), "vault", "landing-x", "ordinary", "recovered")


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


class NotNeeded(unittest.TestCase):
    """After a failover Barman leaves the old timeline's files there for good."""

    @staticmethod
    def backup(number, timeline=1, status="DONE"):
        return {"status": status, "begin_wal": db.file_name(timeline, number)}

    def test_everything_before_the_oldest_base_backup_on_every_timeline(self):
        there = files(1, 20) | files(20, 60, timeline=2) | files(60, 90, timeline=3)
        old = db.not_needed([self.backup(70, 3), self.backup(80, 3)], there)
        self.assertEqual(set(old), files(1, 20) | files(20, 60, timeline=2) | files(60, 69, timeline=3))
        # What is left still brings every backup to the end, without a gap.
        for begin in (70, 80):
            self.assertEqual(db.reach(db.file_name(3, begin), there - set(old)), db.Reach(db.file_name(3, 90), ""))

    def test_a_backup_from_before_the_failover_keeps_both_timelines(self):
        there = files(1, 20) | files(20, 60, timeline=2)
        self.assertEqual(set(db.not_needed([self.backup(15), self.backup(50, 2)], there)), files(1, 14))

    def test_a_failed_backup_keeps_nothing_and_without_a_good_one_all_stays(self):
        there = files(1, 20)
        self.assertEqual(set(db.not_needed([self.backup(2, status="FAILED"), self.backup(10)], there)), files(1, 9))
        for backups in ([], [self.backup(10, status="FAILED")], [{"status": "STARTED", "begin_wal": None}]):
            with self.assertRaisesRegex(db.Failure, "nothing may be deleted"):
                db.not_needed(backups, there)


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
  *fencedInstances}*) cat "$STUB/fenced" ;;
  *"jsonpath={.status.phase}"*) cat "$STUB/phase" ;;
  *podRole=instance*) echo "db-1 db-2" ;;
  *pg_last_wal_receive_lsn*) echo 0/9A000060 ;;
  *" unblock "*) exit "$(cat "$STUB/unblock")" ;;
  *currentPrimary*) echo db-1 ;;
  *parameters.barmanObjectName*) cat "$STUB/store" ;;
  *parameters.serverName*) cat "$STUB/directory" ;;
  # The alert's object: what a stop has noted there, and the merge patch it sends.
  *"get prometheusrule"*annotations.*) all="$*"; note="${all##*annotations.}"; cat "$STUB/note-${note%\}}" 2>/dev/null ;;
  *"patch prometheusrule"*) while [ "$1" != -p ]; do shift; done; echo "$2" > "$STUB/rule" ;;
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
        for name in ("db-backups.sh", "db_backups.py", "s3_keys.py", "next_directory.py", "recover_database.py"):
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
        self.assertLess(self.at("patch prometheusrule"), self.at("patch scheduledbackup"))
        self.assertLess(self.at("patch scheduledbackup"), self.at("patch objectstore"))
        rule = self.rule()
        (alert,) = rule["spec"]["groups"][0]["rules"]
        self.assertEqual((alert["alert"], alert["expr"], alert["labels"]["severity"]), ("WALArchivingStopped", "vector(1)", "critical"))
        self.assertIn("hack/db-backups.sh start catalog", alert["annotations"]["description"])
        noted = rule["metadata"]["annotations"]
        self.assertEqual((noted["directory"], noted["good-until"], noted["why"]), ("catalog", "2027-01-03T02:10Z", "S3 refused writes"))
        self.assertNotIn("skipEmptyWalArchiveCheck", (self.stub / "calls").read_text())

    def rule(self):
        return yaml.safe_load((self.stub / "rule").read_text())

    def test_the_two_stops_say_the_same(self):
        """By hand and by itself (files/wal_guard.py): one alert, one page, one way on."""
        sys.path.insert(0, str(r.chart_dir("storage") / "files"))
        import wal_guard
        self.assertEqual(self.run_it("stop", "catalog", "x").returncode, 0)
        by_hand = self.rule()
        database = {"cluster": by_hand["spec"]["groups"][0]["rules"][0]["labels"]["cluster"], "database": "catalog"}
        by_itself = wal_guard.alert(database, "catalog", 0, "x", 1)
        self.assertEqual(set(by_hand["metadata"]["annotations"]), set(by_itself["metadata"]["annotations"]))
        (one,), (other,) = by_hand["spec"]["groups"][0]["rules"], by_itself["spec"]["groups"][0]["rules"]
        self.assertEqual(by_hand["spec"]["groups"][0]["name"], by_itself["spec"]["groups"][0]["name"])
        self.assertEqual((one["alert"], one["annotations"]["runbook_url"]), (other["alert"], other["annotations"]["runbook_url"]))
        self.assertEqual({**one["labels"], "stopped": ""}, {**other["labels"], "stopped": ""})

    def test_a_second_stop_keeps_the_first_time(self):
        self.answer(**{"note-directory": "catalog", "note-good-until": "2027-01-01T00:00Z"})
        self.run_it("stop", "catalog", "x")
        self.assertEqual(self.rule()["metadata"]["annotations"]["good-until"], "2027-01-01T00:00Z")
        # That was the end of another directory: this one never came as far as `verify`.
        self.answer(**{"note-directory": "catalog-1"})
        self.run_it("stop", "catalog", "x")
        self.assertEqual(self.rule()["metadata"]["annotations"]["good-until"], "2027-01-03T02:10Z")

    def test_start_only_when_s3_takes_files_and_only_after_a_stop(self):
        self.git("catalog")
        before = self.values.read_text()
        run = self.run_it("start", "catalog")
        self.assertIn("is not stopped", run.stderr)
        self.answer(args='["--version"]', **{"note-good-until": "2027-01-01T00:00Z", "note-why": "S3 refused writes"})
        run = self.run_it("start", "catalog")
        self.assertIn("S3 does not take files yet", run.stderr)
        self.assertEqual((run.returncode, self.values.read_text()), (1, before))
        self.answer(good_from="1")
        run = self.run_it("start", "catalog", "catalog-b")
        self.assertEqual(run.returncode, 1, "it was used before")
        self.assertEqual(self.values.read_text(), before)

    def test_start_writes_the_new_directory(self):
        shutil.copy(r.chart_dir("storage") / "values.yaml", self.values)
        text = Text(self.values)  # the ordinary bucket, whatever production does: a vault's name is noted on a closed directory
        text.set('""', "backups", "landing", "bucket")
        text.write()
        used = yaml.safe_load(self.values.read_text())["backups"]["landing"]["directory"]
        self.answer(store=f"backup-{used}", directory=used, args='["--version"]', good_from="1", **{"note-good-until": "2027-01-01T00:00Z", "note-why": "S3 refused writes"})
        run = self.run_it("start", "landing", "landing-x")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIn("hack/db-backups.sh verify landing", run.stdout)
        after = yaml.safe_load(self.values.read_text())["backups"]["landing"]
        self.assertEqual((after["directory"], after["closed"][-1]), ("landing-x", {"directory": used, "until": "2027-01-01T00:00Z", "why": "S3 refused writes"}))
        self.assertNotIn(" patch ", (self.stub / "calls").read_text(), "the running system is changed by the merge alone")

    def test_a_database_that_never_archived_needs_the_annotation(self):
        self.answer(never_archived="")
        self.assertEqual(self.run_it("stop", "catalog", "x").returncode, 0)
        self.assertLess(self.at("skipEmptyWalArchiveCheck=enabled"), self.at("patch objectstore"))

    def test_nothing_keeps_the_stop_from_happening(self):
        # The disk is filling. A sync that gave up early has not made the ScheduledBackup.
        for broken, warning in (
            ("patch scheduledbackup", "is not suspended"),
            ("patch prometheusrule", "no alert says"),
            ("to_char", "good until unknown"),
            ("patch scheduledbackup\npatch prometheusrule\nto_char\nget prometheusrule", "is not suspended"),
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

    def test_nothing_to_stop(self):
        self.answer(store="backup-off-catalog", directory="none")
        self.assertIn("off already", self.run_it("stop", "catalog", "x").stdout)
        self.assertNotIn("patch", (self.stub / "calls").read_text())

    def test_a_stop_while_postgresql_is_down_does_not_wait(self):
        self.answer(fails="select\n")
        run = self.run_it("stop", "catalog", "x")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn("hack/db-backups.sh unblock catalog", run.stdout)
        self.at("patch objectstore")

    def test_unblock_only_a_database_that_stopped_for_lack_of_space(self):
        for phase, fenced, message in (("Cluster in healthy state", "", "has not stopped on a full volume"),
                                       ("Not enough disk space", '["db-7"]', "instances are fenced")):
            self.answer(phase=phase, fenced=fenced)
            run = self.run_it("unblock", "catalog")
            self.assertEqual(run.returncode, 1)
            self.assertIn(message, run.stderr)
            self.assertNotIn("annotate", (self.stub / "calls").read_text())

    def test_unblock_stays_fenced_when_s3_refuses(self):
        self.answer(phase="Not enough disk space", fenced="", unblock="3")
        run = self.run_it("unblock", "catalog")
        self.assertEqual(run.returncode, 1)
        self.assertIn('hack/db-backups.sh stop catalog "why"', run.stderr)
        self.at('fencedInstances=["db-1"]')
        self.assertNotIn("fencedInstances- ", (self.stub / "calls").read_text())

    def test_unblock_lifts_the_fence_and_says_what_is_next(self):
        for args, following in (("", "verify catalog"), ('["--version"]', "start catalog")):
            # Started again after an interruption: its own fence is no obstacle.
            self.answer(phase="Cluster in healthy state", fenced='["db-1"]', unblock="0", args=args)
            run = self.run_it("unblock", "catalog")
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertIn(following, run.stdout)
            mode = "discard" if args else "archive"
            self.assertLess(self.at(f" unblock {mode} 0/9A000060"), self.at("fencedInstances- "))

    def test_verify_refuses_what_it_cannot_prove(self):
        self.assertIn("gives catalog no directory", self.run_it("verify", "catalog").stderr)
        self.git("catalog-2")
        run = self.run_it("verify", "catalog")
        self.assertIn("not after 10 minutes. Is it merged", run.stderr, "the Cluster still has the old one")
        self.git("catalog")
        self.answer(args='["--version"]')
        run = self.run_it("verify", "catalog")
        self.assertEqual(run.returncode, 1)
        self.assertIn("must not be used again: hack/db-backups.sh start catalog", run.stderr)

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

    def test_the_alert_goes_only_after_the_proof(self):
        self.git("catalog")
        self.answer(last="2027-01-03T03:00:00Z")
        # The pod that looks into the bucket fails here (no Job controller).
        run = self.run_it("verify", "catalog")
        self.assertEqual(run.returncode, 1)
        self.assertNotIn("patch prometheusrule", (self.stub / "calls").read_text())
        self.answer(good_from="1")
        run = self.run_it("verify", "catalog")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertIsNone(self.rule()["spec"]["groups"])


class InThePod(unittest.TestCase):
    """The part of `unblock` that runs beside a stopped PostgreSQL, on a directory made up."""

    OTHER = {
        "pgrep": "exit 1",
        "df": '[[ "$*" == *output=size* ]] && { echo Size; cat "$STUB/size"; } || echo "x 5G 1G 4G 20% /"',
        "pg_controldata": 'echo "Latest checkpoint\'s REDO WAL file:    000000020000000000000008"',
        # As the real one: everything with a smaller number, whatever the timeline.
        "pg_archivecleanup": 'cd "$1"; for f in *; do [[ ${#f} -ne 24 || "${f:8}" > "${2:8}" || "${f:8}" == "${2:8}" ]] || rm "$f"; done',
        "archive": '[ "$(basename "$1")" != "$(cat "$STUB/refuse" 2>/dev/null)" ] || exit 1; basename "$1" >> "$STUB/archived"',
    }

    def setUp(self):
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        self.wal = self.dir / "pg_wal"
        (self.wal / "archive_status").mkdir(parents=True)
        for name, body in self.OTHER.items():
            (self.dir / name).write_text(f"#!/bin/bash\n{body}\n")
            (self.dir / name).chmod(0o755)
        (self.dir / "custom.conf").write_text(f"port = '5432'\narchive_command = '{self.dir}/archive %p'\n")
        for n in range(1, 11):
            (self.wal / db.file_name(2, n)).write_text("")
            (self.wal / "archive_status" / f"{db.file_name(2, n)}.{'done' if n < 3 else 'ready'}").write_text("")
        (self.dir / "size").write_text("6400")
        text = (r.REPO_ROOT / "hack/db-backups.sh").read_text()
        self.script = text.split("UNBLOCK='", 1)[1].split("\n'\n", 1)[0]

    def run_it(self, *positions, mode="archive"):
        environment = {**os.environ, "PATH": f"{self.dir}:{os.environ['PATH']}", "PGDATA": str(self.dir), "STUB": str(self.dir)}
        return subprocess.run(["bash", "-c", self.script, "unblock", mode, *positions], capture_output=True, text=True, env=environment)

    def left(self):
        return {int(f.name[16:], 16) for f in self.wal.iterdir() if f.is_file()}

    def waiting(self):
        return sorted(f.name for f in (self.wal / "archive_status").glob("*.ready"))

    def test_everything_is_handed_over_in_order_before_anything_goes(self):
        run = self.run_it("0/A000028")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual((self.dir / "archived").read_text().split(), [db.file_name(2, n) for n in range(3, 11)])
        self.assertEqual((self.left(), self.waiting()), ({8, 9, 10}, []))

    def test_with_many_files_it_stops_early_and_keeps_what_still_waits(self):
        for n in range(11, 31):
            (self.wal / db.file_name(2, n)).write_text("")
            (self.wal / "archive_status" / f"{db.file_name(2, n)}.ready").write_text("")
        (self.dir / "size").write_text("60")  # a tenth would be 6, the least is 8
        (self.dir / "pg_controldata").write_text('#!/bin/bash\necho "Latest checkpoint\'s REDO WAL file:    00000002000000000000001C"\n')
        run = self.run_it("0/1E000028")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual((self.dir / "archived").read_text().split(), [db.file_name(2, n) for n in range(3, 11)])
        # Every marker that waits still has its file.
        self.assertEqual((self.left(), len(self.waiting())), (set(range(11, 31)), 20))

    def test_after_a_stop_all_are_marked_without_asking_s3(self):
        (self.dir / "refuse").write_text(db.file_name(2, 6))
        self.assertEqual(self.run_it("0/A000028", mode="discard").returncode, 0)
        self.assertFalse((self.dir / "archived").exists())
        self.assertEqual((self.left(), self.waiting()), ({8, 9, 10}, []))

    def test_what_a_replica_has_not_fetched_stays(self):
        self.assertEqual(self.run_it("0/A000028", "0/5FFFFFF").returncode, 0)
        self.assertEqual(self.left(), set(range(5, 11)))

    def test_a_refusal_deletes_nothing_and_can_be_repeated(self):
        (self.dir / "refuse").write_text(db.file_name(2, 6))
        run = self.run_it("0/A000028")
        self.assertEqual(run.returncode, 3)
        self.assertEqual((self.left(), len(self.waiting())), (set(range(1, 11)), 5))
        (self.dir / "refuse").unlink()
        self.assertEqual(self.run_it("0/A000028").returncode, 0)
        self.assertEqual((self.dir / "archived").read_text().split(), [db.file_name(2, n) for n in range(3, 11)], "none twice")

    def test_never_beside_a_running_postgresql(self):
        (self.dir / "pgrep").write_text("#!/bin/bash\nexit 0\n")
        self.assertEqual(self.run_it().returncode, 1)
        self.assertEqual(self.left(), set(range(1, 11)))


if __name__ == "__main__":
    unittest.main()
