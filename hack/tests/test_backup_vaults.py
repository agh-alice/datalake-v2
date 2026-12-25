"""The locked vaults (docs/runbooks/backup-vaults.md): what the lake's copy decides, what a restore takes, what the gates
render, and that the backup tools know which bucket a directory lies in."""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import io
import json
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

sys.path.insert(0, str(r.chart_dir("storage") / "files"))
sys.path.insert(0, str(r.REPO_ROOT / "hack"))
import lake_copy  # noqa: E402
import lake_restore  # noqa: E402
import next_directory  # noqa: E402
import recover_database  # noqa: E402

NOW = dt.datetime.now(dt.timezone.utc)


class NoSuchKey(Exception):
    pass


class S3:
    """Versioned buckets with locks, as far as these programs use them."""

    class exceptions:
        NoSuchKey = NoSuchKey

    def __init__(self):
        self.versions: dict[tuple[str, str], list[dict]] = {}  # newest last; a delete marker has no Body
        self.default_lock: dict[str, int] = {"vault": 30}
        self.log: list[str] = []
        self.number = 0
        self.page = 1000  # versions per page of a listing

    def add(self, bucket, key, body):
        self.number += 1
        lock = self.default_lock.get(bucket)
        self.versions.setdefault((bucket, key), []).append(
            {"VersionId": str(self.number), "Body": body, "until": NOW + dt.timedelta(days=lock) if lock else None,
             "LastModified": NOW + dt.timedelta(seconds=self.number)})

    def now(self, bucket):
        return {k: h[-1] for (b, k), h in self.versions.items() if b == bucket and h and h[-1]["Body"] is not None}

    def entry(self, key, v, **more):
        return {"Key": key, "Size": len(v["Body"]), "ETag": hashlib.md5(v["Body"]).hexdigest(), "LastModified": v["LastModified"], **more}

    def get_paginator(self, name):
        def paginate(Bucket, Prefix=""):
            if name == "list_objects_v2":
                yield {"Contents": [self.entry(k, v) for k, v in sorted(self.now(Bucket).items()) if k.startswith(Prefix)]}
            else:
                versions = self.list_object_versions(Bucket=Bucket, Prefix=Prefix)["Versions"]
                for i in range(0, len(versions), self.page):
                    yield {"Versions": versions[i:i + self.page]}

        return mock.Mock(paginate=paginate)

    def list_object_versions(self, Bucket, Prefix=""):
        return {"Versions": [self.entry(k, v, VersionId=v["VersionId"], IsLatest=v is h[-1])  # newest first, as S3 lists them
                             for (b, k), h in sorted(self.versions.items()) if b == Bucket and k.startswith(Prefix) for v in reversed(h) if v["Body"] is not None]}

    def get_object(self, Bucket, Key, VersionId=None):
        if VersionId:
            return {"Body": io.BytesIO(next(v["Body"] for v in self.versions[(Bucket, Key)] if v["VersionId"] == VersionId))}
        if Key not in self.now(Bucket):
            raise NoSuchKey()
        return {"Body": io.BytesIO(self.now(Bucket)[Key]["Body"])}

    def put_object(self, Bucket, Key, Body):
        self.log.append(f"put {Bucket}/{Key}")
        self.add(Bucket, Key, Body)

    def delete_object(self, Bucket, Key):
        self.log.append(f"hide {Bucket}/{Key}")
        self.versions[(Bucket, Key)].append({"VersionId": "marker", "Body": None, "until": None, "LastModified": NOW})

    def put_object_retention(self, Bucket, Key, Retention):
        self.log.append(f"lock {Bucket}/{Key}")
        self.now(Bucket)[Key]["until"] = Retention["RetainUntilDate"]

    def head_object(self, Bucket, Key):
        v = self.now(Bucket)[Key]
        return {"ObjectLockMode": "COMPLIANCE", "ObjectLockRetainUntilDate": v["until"]} if v["until"] else {}

    def copy_object(self, Bucket, Key, CopySource):
        history = self.versions[(CopySource["Bucket"], CopySource["Key"])]
        self.add(Bucket, Key, next(v["Body"] for v in history if v["VersionId"] == CopySource["VersionId"]))


def manifest(path, files):
    return mock.Mock(manifest_path=path, fetch_manifest_entry=lambda io_, discard_deleted: [mock.Mock(data_file=mock.Mock(file_path=f)) for f in files])


class Catalog:
    """pyiceberg's catalog, as far as lake_copy.table_files uses it: {table: its data files}, all in namespace `alice`."""

    def __init__(self, s3, tables, broken=()):
        self.s3, self.tables, self.broken = s3, tables, set(broken)

    def list_namespaces(self, parent=()):
        return [] if parent else [("alice",)]

    def list_tables(self, namespace):
        return [("alice", name) for name in self.tables]

    def load_table(self, identifier):
        name = identifier[1]
        if name in self.broken:
            raise FileNotFoundError(name)
        url = f"s3://lake/warehouse/{name}"
        snapshot = mock.Mock(manifest_list=f"{url}/metadata/list", manifests=lambda io_: [manifest(f"{url}/metadata/manifest", [f"{url}/data/{f}" for f in self.tables[name]])])
        return mock.Mock(metadata_location=f"{url}/metadata/1.metadata.json", current_snapshot=lambda: snapshot)


def fill(s3, tables):
    for name, files in tables.items():
        for part in ["metadata/1.metadata.json", "metadata/list", "metadata/manifest"] + [f"data/{f}" for f in files]:
            key = f"warehouse/{name}/{part}"
            if key not in s3.now("lake"):
                s3.add("lake", key, key.encode())


def rclone_copy(s3, calls):
    """What `rclone copy --immutable` does: new names are copied, a changed one is an error, nothing is removed."""

    def run(env, keys, endpoint, args):
        calls.append(args)
        assert args[0] == "copy", "only ever adds: the job itself hides what it counted"
        changed = 0
        source, target = s3.now("lake"), s3.now("vault")
        for key, v in source.items():
            if key in target:
                changed += target[key]["Body"] != v["Body"]
            else:
                s3.add("vault", key, v["Body"])
        return 6 if changed else 0

    return run


class Copy(unittest.TestCase):
    TABLES = {"jobs": [f"j{i}" for i in range(80)], "trace": [f"t{i}" for i in range(60)]}

    def setUp(self):
        self.s3, self.calls = S3(), []
        fill(self.s3, self.TABLES)
        self.dump = Path(tempfile.mkdtemp()) / "catalog.dump"
        self.dump.write_bytes(b"dump")
        self.assertEqual(self.run_copy(), 0)

    def run_copy(self, tables=None, broken=(), **env):
        env = {"LAKE_BUCKET": "lake", "LAKE_PREFIX": "warehouse", "VAULT_BUCKET": "vault", "LOCK_DAYS": "30", "MAX_HIDDEN_PERCENT": "75",
               "KEYS_DIR": "/keys", "ENDPOINT": "x", "DUMP": str(self.dump), **env}
        catalog = Catalog(self.s3, self.TABLES if tables is None else tables, broken)
        return self.run_with(env, lambda: catalog)

    def run_with(self, env, open_catalog):
        out = io.StringIO()
        with mock.patch.object(lake_copy, "rclone", rclone_copy(self.s3, self.calls)), mock.patch("sys.stdout", out), \
                mock.patch("sys.stderr", out):
            code = lake_copy.run(env, self.s3, open_catalog)
        self.run_output = out.getvalue()
        return code

    def moments(self):
        return lake_restore.moments(self.s3, "vault")

    def of_moment(self, what, moment=None):
        return lake_restore.read(self.s3, "vault", moment or self.moments()[-1], what)

    def later(self):
        """The next run gets a later moment: the test's runs would otherwise share one second."""
        self.hours = getattr(self, "hours", 0) + 1
        patch = mock.patch.object(lake_copy, "now", lambda h=self.hours: NOW + dt.timedelta(hours=h))
        patch.start()
        self.addCleanup(patch.stop)

    def new_file(self, key="warehouse/jobs/data/new"):
        self.s3.add("lake", key, key.encode())
        return key

    def hidden_by_this(self):
        return [line for line in self.s3.log if line.startswith("hide vault/warehouse/")]

    def status(self):
        return json.loads(self.s3.now("vault")[lake_copy.STATUS]["Body"])

    def drop(self, table, part=""):
        for key in [k for k in self.s3.now("lake") if k.startswith(f"warehouse/{table}/{part}")]:
            self.s3.delete_object("lake", key)

    def vault_files(self):
        return {k for k in self.s3.now("vault") if k.startswith("warehouse/")}

    def test_a_run_copies_records_and_reads_the_locks_back(self):
        self.assertEqual(self.vault_files(), set(self.s3.now("lake")))
        catalog = sorted(k for k in self.s3.now("vault") if k.startswith("catalog/"))
        self.assertEqual([k.split(".", 1)[1] for k in catalog], ["dump", "files.json.gz", "tables.json"])
        listed = json.loads(gzip.decompress(self.s3.now("vault")[catalog[1]]["Body"]))
        self.assertEqual(set(listed), self.vault_files())
        self.assertTrue(self.status()["ok"])
        self.assertGreater(self.status()["min_lock_days"], 29)
        args = self.calls[-1]
        self.assertEqual(args[0], "copy")
        self.assertIn("--immutable", args)
        self.assertIn("--checksum", args)
        self.assertEqual(lake_restore.marks_of(self.s3, "vault", self.moments()[-1]), {}, "a good moment has no marks")
        tables, files = lake_copy.read_record(self.s3, "vault")
        self.assertEqual(files, self.vault_files())
        self.assertEqual(set(tables), {"alice.jobs", "alice.trace"})

    def test_an_empty_lake_is_never_accepted_and_the_locks_are_extended_first(self):
        before = self.vault_files()
        for name in self.TABLES:
            self.drop(name)
        self.s3.log.clear()
        self.assertEqual(self.run_copy(ACCEPT=str(len(before))), 1)
        self.assertEqual(self.vault_files(), before)
        self.assertEqual(self.status()["refused"], "the lake lists nothing")
        self.assertFalse([line for line in self.s3.log if line.startswith("hide")])
        locked = {line.split("vault/", 1)[1] for line in self.s3.log if line.startswith("lock vault/")}
        self.assertLessEqual(before, locked)
        self.assertEqual(len(self.calls), 1, "rclone was not started")

    def test_a_file_that_a_table_needs_is_missing(self):
        self.s3.delete_object("lake", "warehouse/jobs/data/j3")
        self.assertEqual(self.run_copy(), 1)
        self.assertIn("table alice.jobs: 1 files", self.status()["refused"])
        self.assertIn("warehouse/jobs/data/j3", self.vault_files())

    def test_a_table_that_cannot_be_read_is_said_once(self):
        self.drop("jobs", "metadata/manifest")
        self.assertEqual(self.run_copy(broken=("jobs",)), 1)
        self.assertIn("table alice.jobs cannot be read (FileNotFoundError)", self.status()["refused"])
        self.assertNotIn("is gone from the catalog", self.status()["refused"])

    def test_a_dropped_table_that_keeps_its_files_is_fine(self):
        self.assertEqual(self.run_copy(tables={"jobs": self.TABLES["jobs"]}), 0)
        self.assertEqual(self.vault_files(), set(self.s3.now("lake")))

    def test_a_purged_table_is_refused_until_a_person_accepts_the_number(self):
        self.drop("trace")
        jobs = {"jobs": self.TABLES["jobs"]}
        self.assertEqual(self.run_copy(tables=jobs), 1)
        self.assertIn("table alice.trace is gone from the catalog, and its files", self.status()["refused"])
        would = self.status()["would_hide"]
        self.assertEqual(would, 63)
        self.assertEqual(self.run_copy(tables=jobs, ACCEPT=str(would + 1)), 1)
        self.assertEqual(self.run_copy(tables=jobs, ACCEPT=str(would)), 0)
        self.assertEqual(self.vault_files(), set(self.s3.now("lake")))

    def test_more_than_the_share_is_refused_even_when_every_needed_file_is_there(self):
        for i in range(500):
            self.s3.add("lake", f"warehouse/jobs/data/old{i}", b"old%d" % i)
        self.assertEqual(self.run_copy(), 0)
        self.drop("jobs", "data/old")
        self.assertEqual(self.run_copy(), 1)
        self.assertEqual(self.status()["refused"], "500 of the 646 files the last run that hid had left would be hidden, more than 75%")

    def test_a_changed_file_fails_and_hides_nothing(self):
        self.s3.add("lake", "warehouse/jobs/data/j1", b"something else")
        self.s3.delete_object("lake", "warehouse/jobs/data/j2")
        self.assertEqual(self.run_copy(tables={"jobs": [f for f in self.TABLES["jobs"] if f != "j2"], "trace": self.TABLES["trace"]}), 1)
        self.assertEqual(self.s3.now("vault")["warehouse/jobs/data/j1"]["Body"], b"warehouse/jobs/data/j1")
        self.assertIn("warehouse/jobs/data/j2", self.vault_files())
        self.assertFalse(self.status()["ok"])
        self.assertEqual(self.status()["refused"], "")

    def test_objects_without_a_lock_fail_the_run(self):
        self.s3.default_lock.clear()
        self.s3.add("lake", "warehouse/jobs/data/new", b"new")
        self.assertEqual(self.run_copy(), 1)
        self.assertFalse(self.status()["ok"])

    def test_a_refused_run_copies_what_is_new_and_hides_nothing(self):
        record = self.s3.now("vault")[lake_copy.ACCEPTED]["VersionId"]
        self.drop("trace")
        key = self.new_file()
        self.s3.log.clear()
        self.later()
        self.assertEqual(self.run_copy(tables={"jobs": self.TABLES["jobs"] + ["new"]}), 1)
        self.assertIn(key, self.vault_files(), "protected although refused")
        self.assertIn("warehouse/trace/data/t0", self.vault_files())
        self.assertFalse(self.hidden_by_this())
        self.assertIn(key, self.of_moment("files.json.gz"))
        self.assertIn("is gone from the catalog", self.of_moment("marks.json")["held"][0])
        self.assertEqual(self.of_moment("marks.json")["dropped"], 63)
        self.assertNotIn("not_whole", self.of_moment("marks.json"), "every table the catalog has can be restored")
        self.assertEqual(set(self.of_moment("tables.json")), {"alice.jobs"})
        self.assertEqual(self.s3.now("vault")[lake_copy.ACCEPTED]["VersionId"], record, "what a later run compares with stays")

    def test_files_in_the_vault_and_no_record_hide_nothing_until_accepted(self):
        self.s3.delete_object("vault", lake_copy.ACCEPTED)  # removed, not written over: nothing raises for it
        self.s3.delete_object("lake", "warehouse/jobs/data/j0")
        jobs = {"jobs": self.TABLES["jobs"][1:], "trace": self.TABLES["trace"]}
        key = self.new_file()
        self.s3.log.clear()
        self.later()
        self.assertEqual(self.run_copy(tables=jobs), 1)
        self.assertIn("no record of a run that hid", self.status()["refused"])
        self.assertFalse(self.hidden_by_this())
        self.assertIn(key, self.vault_files())
        self.assertEqual(self.of_moment("marks.json")["dropped"], 1)
        self.assertEqual(self.run_copy(tables=jobs), 1, "held until a person accepts")
        self.assertEqual(self.run_copy(tables=jobs, ACCEPT=str(self.status()["would_hide"])), 0)
        self.assertNotIn("warehouse/jobs/data/j0", self.vault_files())
        self.assertEqual(self.run_copy(tables=jobs), 0)

    def test_after_a_first_run_whose_copy_failed_one_accept_of_nothing_is_the_price(self):
        self.s3, self.calls = S3(), []
        fill(self.s3, self.TABLES)

        def half_then_fail(env, keys, endpoint, args):
            for key, v in list(self.s3.now("lake").items())[::2]:
                self.s3.add("vault", key, v["Body"])
            return 1

        env = {"LAKE_BUCKET": "lake", "LAKE_PREFIX": "warehouse", "VAULT_BUCKET": "vault", "LOCK_DAYS": "30", "MAX_HIDDEN_PERCENT": "75",
               "KEYS_DIR": "/keys", "ENDPOINT": "x", "DUMP": str(self.dump)}
        with mock.patch.object(lake_copy, "rclone", half_then_fail), mock.patch("sys.stdout", io.StringIO()), mock.patch("sys.stderr", io.StringIO()):
            self.assertEqual(lake_copy.run(env, self.s3, lambda: Catalog(self.s3, self.TABLES)), 1)
        self.later()
        self.assertEqual(self.run_copy(), 1)
        self.assertEqual(self.status()["would_hide"], 0)
        self.assertIn("no record of a run that hid", self.status()["refused"])
        self.assertEqual(self.vault_files(), set(self.s3.now("lake")), "copied all the same")
        self.assertEqual(self.run_copy(ACCEPT="0"), 0)
        self.assertEqual(self.run_copy(), 0)

    def test_a_table_whose_files_the_vault_does_not_have_is_marked_and_not_offered(self):
        self.later()
        self.assertEqual(self.run_copy(tables={"jobs": self.TABLES["jobs"] + ["never-copied"], "trace": self.TABLES["trace"]}), 1)
        self.assertEqual(self.of_moment("marks.json")["not_whole"], {"alice.jobs": "1 of its files are not in the vault"})
        self.assertEqual(set(self.of_moment("tables.json")), {"alice.trace"})
        with self.assertRaisesRegex(lake_restore.Failure, "alice.jobs was not whole"):
            lake_restore.restore_table(self.s3, mock.Mock(), "vault", "lake", self.moments()[-1], "alice.jobs")

    def test_a_table_that_lost_a_file_the_vault_has_is_whole_in_that_moment(self):
        self.s3.delete_object("lake", "warehouse/jobs/data/j3")
        self.later()
        self.assertEqual(self.run_copy(), 1)
        self.assertNotIn("not_whole", self.of_moment("marks.json"))
        self.assertIn("warehouse/jobs/data/j3", self.of_moment("files.json.gz"), "a restore of this moment brings it back")

    def test_new_files_do_not_wear_the_share_down(self):
        for i in range(500):
            self.s3.add("lake", f"warehouse/jobs/data/old{i}", b"old%d" % i)
        self.assertEqual(self.run_copy(), 0)
        self.drop("jobs", "data/old")
        self.assertEqual(self.run_copy(), 1)
        said = self.status()["refused"]
        for i in range(2000):
            self.s3.add("lake", f"warehouse/jobs/data/more{i}", b"more%d" % i)
        self.assertEqual(self.run_copy(), 1)
        self.assertEqual(self.status()["refused"], said, "held until the files are back or a person accepts")
        for i in range(500):
            self.s3.add("lake", f"warehouse/jobs/data/old{i}", b"old%d" % i)
        self.assertEqual(self.run_copy(), 0, "the files are back: nothing to hold any more")

    def test_a_catalog_that_does_not_answer_stops_neither_the_locks_nor_the_copy(self):
        class Down(Catalog):
            def list_namespaces(self, parent=()):
                raise ConnectionError("down")

        def cannot_open():
            raise ConnectionError("down")

        for number, open_catalog in enumerate((cannot_open, lambda: Down(self.s3, {}))):
            with self.subTest(number=number):
                key = self.new_file(f"warehouse/jobs/data/while-down-{number}")
                self.s3.delete_object("lake", f"warehouse/jobs/data/j{number}")
                self.s3.log.clear()
                self.later()
                env = {"LAKE_BUCKET": "lake", "LAKE_PREFIX": "warehouse", "VAULT_BUCKET": "vault", "LOCK_DAYS": "30",
                       "MAX_HIDDEN_PERCENT": "75", "KEYS_DIR": "/keys", "ENDPOINT": "x", "DUMP": str(self.dump)}
                self.assertEqual(self.run_with(env, open_catalog), 1)
                self.assertIn(f"lock vault/warehouse/jobs/data/j{number}", self.s3.log)
                self.assertIn(key, self.vault_files())
                self.assertFalse(self.hidden_by_this(), "nothing is known about the tables")
                self.assertEqual(self.status()["refused"], "the catalog cannot be asked (ConnectionError)")
                self.assertTrue(self.of_moment("marks.json")["tables_unknown"])

    def test_a_listing_that_fails_part_way_hides_nothing(self):
        real = self.s3.get_paginator

        def broken(name):
            paginator = real(name)

            def paginate(Bucket, Prefix=""):
                pages = paginator.paginate(Bucket=Bucket, Prefix=Prefix)
                if Bucket != "lake":
                    yield from pages
                    return
                yield {"Contents": next(iter(pages))["Contents"][:3]}
                raise ConnectionError("the second page")

            return mock.Mock(paginate=paginate)

        self.s3.log.clear()
        with mock.patch.object(self.s3, "get_paginator", broken):
            self.assertEqual(self.run_copy(), 1)
        self.assertFalse(self.hidden_by_this())
        self.assertIn("lock vault/warehouse/jobs/data/j0", self.s3.log)
        self.assertIn("stopped: ConnectionError", self.run_output)

    def test_no_dump_is_said_and_stops_neither_the_locks_nor_the_copy(self):
        self.s3.add("vault", "catalog/20200101T000000Z.dump", b"old")
        self.dump.unlink()
        key = self.new_file()
        self.s3.log.clear()
        self.later()
        self.assertEqual(self.run_copy(), 1)
        self.assertIn("lock vault/warehouse/jobs/data/j0", self.s3.log)
        self.assertIn(key, self.vault_files())
        self.assertTrue(self.of_moment("marks.json")["no_dump"])
        self.assertIn("catalog/20200101T000000Z.dump", self.s3.now("vault"), "no old dump goes while there is no new one")

    def test_a_written_over_record_of_the_last_run_holds_the_hiding_until_accepted(self):
        self.s3.add("vault", lake_copy.ACCEPTED, b"ransom")
        self.s3.delete_object("lake", "warehouse/jobs/data/j0")
        key = self.new_file()
        self.later()
        jobs = {"jobs": self.TABLES["jobs"][1:] + ["new"], "trace": self.TABLES["trace"]}
        self.assertEqual(self.run_copy(tables=jobs), 1)
        self.assertIn("cannot be read", self.status()["refused"])
        self.assertIn(key, self.vault_files())
        self.assertEqual(self.run_copy(tables=jobs, ACCEPT=str(self.status()["would_hide"])), 0)
        self.assertEqual(self.run_copy(tables=jobs), 0, "the accepted run wrote a record of its own")

    def test_junk_written_over_the_status_does_not_stop_the_locks(self):
        self.assertEqual(self.run_copy(), 0)
        for junk in (b"ransom", b'"ransom"', b"[]", gzip.compress(b"x")):
            with self.subTest(junk=junk):
                self.s3.add("vault", "status/lake-copy.json", junk)
                self.s3.log.clear()
                self.assertEqual(self.run_copy(), 1, "what is there is not a status: said loudly")
                locked = {line for line in self.s3.log if line.startswith("lock vault/")}
                self.assertIn("lock vault/warehouse/jobs/data/j0", locked)
                self.assertEqual(self.run_copy(), 0, "that run wrote a status of its own")

    def test_old_dumps_go_by_the_time_in_their_name(self):
        self.s3.add("vault", "catalog/20200101T000000Z.dump", b"old")
        self.assertEqual(self.run_copy(), 0)
        self.assertNotIn("catalog/20200101T000000Z.dump", self.s3.now("vault"))


class Restore(unittest.TestCase):
    def test_the_version_with_the_size_and_etag_of_the_moment_is_taken(self):
        s3 = S3()
        s3.add("vault", "warehouse/a", b"right")
        right = s3.now("vault")["warehouse/a"]["VersionId"]
        s3.add("vault", "warehouse/a", b"wrong")  # somebody wrote over it
        s3.delete_object("vault", "warehouse/a")  # and hid it
        listed = {"warehouse/a": [5, hashlib.md5(b"right").hexdigest()]}
        self.assertEqual(lake_restore.version_of(s3, "vault", "warehouse/a", *listed["warehouse/a"]), right)
        self.assertEqual(lake_restore.bring_back(s3, "vault", "lake", listed), 1)
        self.assertEqual(s3.now("lake")["warehouse/a"]["Body"], b"right")
        self.assertEqual(lake_restore.bring_back(s3, "vault", "lake", listed), 0, "what is there is left alone")

    def test_a_name_written_over_more_often_than_one_listing_holds(self):
        s3 = S3()
        s3.page = 3
        s3.add("vault", "warehouse/a", b"right")
        right = s3.now("vault")["warehouse/a"]["VersionId"]
        for i in range(10):
            s3.add("vault", "warehouse/a", b"wrong%d" % i)
        self.assertEqual(lake_restore.version_of(s3, "vault", "warehouse/a", 5, hashlib.md5(b"right").hexdigest()), right)

    def test_list_says_which_moments_are_not_good(self):
        s3 = S3()
        marks = {"A": None, "B": {"held": ["x"], "dropped": 81, "not_whole": {"alice.trace": "1 file"}, "no_dump": True},
                 "C": {"held": ["the catalog cannot be asked"], "tables_unknown": True}, "D": {"copy_errors": 6, "dropped": 2}}
        for moment, said in marks.items():
            s3.add("vault", f"catalog/{moment}.files.json.gz", gzip.compress(b"{}"))
            if said:
                s3.add("vault", f"catalog/{moment}.marks.json", json.dumps(said).encode())
        self.assertEqual(lake_restore.listing(s3, "vault"), [
            "  A",
            "  B  NOT WHOLE: alice.trace; HELD: `files` also brings back 81 files the lake had already dropped; NO DUMP",
            "  C  HELD (the lake had dropped nothing); TABLES UNKNOWN",
            "  D  `files` also brings back 2 files the lake had already dropped; THE COPY HAD ERRORS"])

    def test_a_file_the_vault_does_not_have_stops_the_restore(self):
        with self.assertRaises(lake_restore.Failure):
            lake_restore.version_of(S3(), "vault", "warehouse/a", 1, "x")

    def test_one_table_comes_back_and_is_registered(self):
        s3, catalog = S3(), mock.Mock()
        files = {f"warehouse/{t}/{n}": f"{t}{n}".encode() for t in ("u1", "u2") for n in ("data/x", "metadata/1.metadata.json")}
        for key, body in files.items():
            s3.add("vault", key, body)
        s3.add("vault", "catalog/M.files.json.gz", gzip.compress(json.dumps({k: [len(v), hashlib.md5(v).hexdigest()] for k, v in files.items()}).encode()))
        location = "s3://lake/warehouse/u2/metadata/1.metadata.json"
        s3.add("vault", "catalog/M.tables.json", json.dumps({"alice.trace": location}).encode())
        catalog.current.return_value = ""
        with mock.patch("sys.stdout", io.StringIO()):
            lake_restore.restore_table(s3, catalog, "vault", "lake", "M", "alice.trace")
        self.assertEqual(set(s3.now("lake")), {"warehouse/u2/data/x", "warehouse/u2/metadata/1.metadata.json"})
        catalog.register.assert_called_once_with("alice", "trace", location)

    def test_lists_hidden_or_written_over_do_not_stop_a_restore(self):
        s3 = S3()
        s3.add("vault", "warehouse/a", b"right")
        listed = {"warehouse/a": [5, hashlib.md5(b"right").hexdigest()]}
        s3.add("vault", "catalog/M.files.json.gz", gzip.compress(json.dumps(listed).encode()))
        s3.add("vault", "catalog/M.dump", b"the dump")
        for key in ("warehouse/a", "catalog/M.files.json.gz", "catalog/M.dump"):
            s3.add("vault", key, b"ransom")
            s3.delete_object("vault", key)
        self.assertEqual(lake_restore.moments(s3, "vault"), ["M"])
        self.assertEqual(lake_restore.read(s3, "vault", "M", "files.json.gz"), listed)
        self.assertEqual(lake_restore.bring_back(s3, "vault", "lake", listed), 1)
        self.assertEqual(lake_restore.bring_dump(s3, "vault", "lake", "M"), "recovered/catalog-M.dump")
        self.assertEqual(s3.now("lake")["recovered/catalog-M.dump"]["Body"], b"the dump")
        with self.assertRaises(lake_restore.Failure):
            lake_restore.read(s3, "vault", "N", "files.json.gz")


def docs(chart="storage", *sets):
    return r.render(chart, tuple(r.ENVIRONMENTS["prod"][chart]), sets)


def named(documents, kind):
    return {d["metadata"]["name"]: d for d in r.of_kind(documents, kind)}


def exporter_env(documents):
    env = named(documents, "Deployment")["bucket-sizes"]["spec"]["template"]["spec"]["containers"][0]["env"]
    return {e["name"]: e.get("value") for e in env}


def alerts(documents):
    return [rule for d in r.of_kind(documents, "PrometheusRule") for g in d["spec"].get("groups") or [] for rule in g["rules"]]


class Gates(unittest.TestCase):
    MOVED = ("backups.catalog.bucket=alice-platform-vault", "backups.catalog.directory=catalog-x")

    def test_off_nothing_of_it_is_there(self):
        prod = docs()
        self.assertNotIn("lake-copy", named(prod, "CronJob"))
        self.assertNotIn("LAKE_VAULT", exporter_env(prod))
        self.assertNotIn("NEWEST_LOCKED", exporter_env(prod))
        self.assertFalse([a["alert"] for a in alerts(prod) if a["alert"].startswith(("Vault", "LakeCopy"))])

    def test_the_copy_reads_the_lake_that_the_others_use(self):
        on = docs("storage", "lakeCopy.enabled=true")
        env = {e["name"]: e.get("value") for e in named(on, "CronJob")["lake-copy"]["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["env"]}
        lake = yaml.safe_load((r.chart_dir("compute") / "values.yaml").read_text())["global"]["lake"]
        self.assertEqual((env["LAKE_BUCKET"], env["LAKE_PREFIX"], env["WAREHOUSE"], env["ENDPOINT"]),
                         (lake["bucket"], lake["keyPrefix"], lake["warehouse"], lake["endpoint"]))
        self.assertEqual(env["ACCEPT"], "")
        self.assertEqual(exporter_env(on)["LAKE_VAULT"], env["VAULT_BUCKET"])
        dump = next(c for c in named(on, "CronJob")["lake-copy"]["spec"]["jobTemplate"]["spec"]["template"]["spec"]["initContainers"] if c["name"] == "dump")
        # A dump that fails ends with success: the run behind it has the locks to extend.
        self.assertIn("||", dump["command"][-1])
        self.assertTrue(all(e["valueFrom"]["secretKeyRef"]["optional"] for e in dump["env"] if "valueFrom" in e))
        catalog = next(c for c in r.of_kind(on, "Cluster") if c["metadata"]["name"] == "catalog-b")
        self.assertEqual(dump["image"], catalog["spec"]["imageName"], "pg_dump of the server's own version")
        allowed = json.dumps(named(on, "NetworkPolicy")["catalog-b"])
        self.assertIn('{"app": "lake-copy"}', allowed)
        self.assertTrue({"LakeCopyNotDone", "LakeCopyRefused", "LakeCopyLocksShort", "VaultWithoutDefaultLock"} <= {a["alert"] for a in alerts(on)})

    def test_a_database_moved_to_a_vault(self):
        moved = docs("storage", *self.MOVED)
        stores = {name: s["spec"]["configuration"]["destinationPath"] for name, s in named(moved, "ObjectStore").items()}
        self.assertEqual(stores["backup-catalog-x"], "s3://alice-platform-vault/")
        self.assertEqual(stores["restore-catalog"], "s3://alice-datalake-v2-db-backups/")
        cluster = next(c for c in r.of_kind(moved, "Cluster") if c["metadata"]["name"] == "catalog-b")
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
            recovery = lambda *sets: next(c for c in r.of_kind(docs("storage", f"backups.{database}.restoreFrom={before}", *sets), "Cluster")
                                          if c["metadata"]["name"] == name)["spec"]["bootstrap"]["recovery"]
            self.assertNotIn("recoveryTarget", recovery(), database)
            # A string: unquoted, YAML would make a timestamp of it.
            upto = recovery(f"backups.{database}.restoreUntil=2027-01-03T11:00:00Z")
            self.assertEqual(upto["recoveryTarget"], {"targetTime": "2027-01-03T11:00:00Z"}, database)
            self.assertIn("database", upto)

    def test_a_vault_nobody_knows_the_lock_of_fails_the_render(self):
        with self.assertRaises(Exception):
            docs("storage", "backups.catalog.bucket=somewhere", "backups.catalog.directory=catalog-x")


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


class Pods(unittest.TestCase):
    """The Jobs the lake's scripts print, read as the API server reads them: in YAML 1.1 an unquoted `on` is true."""

    def test_every_command_word_and_env_value_is_a_string(self):
        calls = {"lake-versioning.sh": (["status"], ["on"], ["suspend"]),
                 "lake-restore.sh": (["list"], ["table", "20270103T090000Z", "alice.job_info"], ["files", "20270103T090000Z"],
                                     ["dump", "20270103T090000Z"])}
        for script, arguments in calls.items():
            for args in arguments:
                with self.subTest(script=script, args=args):
                    printed = subprocess.run([str(r.REPO_ROOT / "hack" / script), *args, "--print"], capture_output=True, text=True, check=True).stdout
                    job = next(d for d in yaml.safe_load_all(printed) if d and d["kind"] == "Job")
                    container = job["spec"]["template"]["spec"]["containers"][0]
                    words = container["command"] + [e["value"] for e in container["env"]]
                    self.assertEqual([w for w in words if not isinstance(w, str)], [])


if __name__ == "__main__":
    unittest.main()
