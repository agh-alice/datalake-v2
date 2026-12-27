"""hack/lake_versioning.py against a made-up bucket, and the Jobs hack/lake-versioning.sh prints."""

from __future__ import annotations

import datetime as dt
import io
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

import yaml

import _render as r

sys.path.insert(0, str(r.REPO_ROOT / "hack"))

import lake_versioning as lv  # noqa: E402

# As this S3 gives the lake's rule back (read 2026-12-25): the prefix at the top, no Filter.
ABORT = {"ID": "abort-uploads-7d", "Prefix": "", "Status": "Enabled", "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}}


class ClientError(Exception):
    def __init__(self, code, status=400):
        super().__init__(code)
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


class Bucket:
    """One bucket, as far as the program uses it."""

    class exceptions:
        ClientError = ClientError

    def __init__(self, rules=(), versioning=None, keeps_versioning=True):
        self.rules, self.versioning, self.keeps = list(rules), versioning, keeps_versioning
        self.versions, self.markers, self.calls = [], [], []

    def get_bucket_lifecycle_configuration(self, Bucket):
        if not self.rules:
            raise ClientError("NoSuchLifecycleConfiguration")
        return {"Rules": list(self.rules)}

    def put_bucket_lifecycle_configuration(self, Bucket, LifecycleConfiguration):
        self.calls.append("rules")
        self.rules = list(LifecycleConfiguration["Rules"])

    def get_bucket_versioning(self, Bucket):
        return {"Status": self.versioning} if self.versioning else {}

    def put_bucket_versioning(self, Bucket, VersioningConfiguration):
        self.calls.append("versioning")
        if self.keeps:
            self.versioning = VersioningConfiguration["Status"]

    # A bucket that is made: `asked` is what HEAD answers before, `spoils` a setting this S3 does not take.
    asked, spoils, lock = 200, None, None

    def head_bucket(self, Bucket):
        if self.asked != 200:
            raise ClientError(str(self.asked), self.asked)

    def create_bucket(self, Bucket, ObjectLockEnabledForBucket):
        self.calls.append("create")
        self.versioning = "Enabled"
        self.lock = {"ObjectLockEnabled": "Enabled" if ObjectLockEnabledForBucket and self.spoils != "lock" else "Disabled"}
        if self.spoils == "default":
            self.lock["Rule"] = {"DefaultRetention": {"Mode": "COMPLIANCE", "Days": 30}}

    def get_object_lock_configuration(self, Bucket):
        return {"ObjectLockConfiguration": self.lock}

    def put_object(self, Bucket, Key, Body):
        self.calls.append(Key)
        self.readme = Body

    def head_object(self, Bucket, Key):
        return {"ContentLength": len(self.readme)}

    def get_paginator(self, name):
        return mock.Mock(paginate=lambda Bucket: [{"Versions": self.versions, "DeleteMarkers": self.markers}])


def said(function, *arguments):
    out = io.StringIO()
    with mock.patch("sys.stdout", out):
        function(*arguments)
    return out.getvalue()


class Versioning(unittest.TestCase):
    def test_on_keeps_the_rules_of_others_and_sets_its_own_before_the_first_version_can_be_made(self):
        bucket = Bucket([ABORT])
        said(lv.on, bucket, "lake", 14)
        self.assertEqual([x["ID"] for x in bucket.rules], ["abort-uploads-7d", "old-versions"])
        self.assertEqual(bucket.rules[1]["NoncurrentVersionExpiration"], {"NoncurrentDays": 14})
        self.assertEqual(bucket.calls, ["rules", "versioning"])
        self.assertEqual(bucket.versioning, "Enabled")

    def test_a_second_on_leaves_one_rule_of_its_own(self):
        bucket = Bucket()
        said(lv.on, bucket, "lake", 14)
        said(lv.on, bucket, "lake", 14)
        self.assertEqual([x["ID"] for x in bucket.rules], ["old-versions"])

    def test_a_setting_that_reads_back_otherwise_is_a_failure(self):
        with self.assertRaises(lv.Failure):
            said(lv.on, Bucket(keeps_versioning=False), "lake", 14)

    def test_suspend_only_what_is_on(self):
        with self.assertRaises(lv.Failure):
            said(lv.suspend, Bucket(), "lake")
        bucket = Bucket(versioning="Enabled")
        said(lv.suspend, bucket, "lake")
        self.assertEqual(bucket.versioning, "Suspended")

    def test_status_says_how_old_the_oldest_deletion_is(self):
        bucket = Bucket(versioning="Enabled")
        bucket.versions = [{"IsLatest": True, "Size": 5}, {"IsLatest": False, "Size": 7}]
        bucket.markers = [{"LastModified": dt.datetime(2027, 1, day, tzinfo=dt.timezone.utc)} for day in (9, 3, 5)]
        out = said(lv.status, bucket, "lake")
        self.assertIn("old versions: 1 objects", out)
        self.assertIn("delete markers: 3, the oldest from 2027-01-03", out)

    def test_create_makes_a_bucket_that_can_lock_but_locks_nothing(self):
        bucket = Bucket()
        bucket.asked = 404
        out = said(lv.create, bucket, "lake-b", 14, b"what it is")
        self.assertEqual(bucket.calls, ["create", "rules", "README.md"])
        self.assertEqual({x["ID"] for x in bucket.rules}, {"abort-uploads-7d", "old-versions"})
        self.assertIn("no default retention", out)

    def test_create_does_not_touch_what_is_there_or_cannot_be_asked_about(self):
        for asked in (200, 403, 500):
            bucket = Bucket([ABORT])
            bucket.asked = asked
            with self.assertRaises(lv.Failure):
                said(lv.create, bucket, "lake", 14, b"")
            self.assertEqual((bucket.calls, bucket.rules), ([], [ABORT]), asked)

    def test_create_says_what_was_not_taken(self):
        for spoils, named in (("lock", "object lock"), ("default", "NO default retention")):
            bucket = Bucket()
            bucket.asked, bucket.spoils = 404, spoils
            with self.assertRaisesRegex(lv.Failure, named):
                said(lv.create, bucket, "lake-b", 14, b"")

    def test_anything_but_the_four_commands_does_nothing(self):
        with mock.patch("sys.stderr", io.StringIO()):
            self.assertEqual(lv.main(["off"], {}), 2)


class Pods(unittest.TestCase):
    """The Job the script prints, read as the API server reads it: in YAML 1.1 an unquoted `on` is true."""

    def test_every_command_word_and_env_value_is_a_string(self):
        for command in ("status", "on", "suspend", "create"):
            with self.subTest(command=command):
                printed = subprocess.run([str(r.REPO_ROOT / "hack/lake-versioning.sh"), command, "--print"], capture_output=True,
                                         text=True, check=True).stdout
                job = next(d for d in yaml.safe_load_all(printed) if d and d["kind"] == "Job")
                container = job["spec"]["template"]["spec"]["containers"][0]
                words = container["command"] + [e["value"] for e in container["env"]]
                self.assertEqual([w for w in words if not isinstance(w, str)], [])
                self.assertEqual(container["command"][-1], command)
                files = next(d for d in yaml.safe_load_all(printed) if d and d["kind"] == "ConfigMap")["data"]
                self.assertEqual(files[lv.README], (r.REPO_ROOT / "hack" / lv.README).read_text())


if __name__ == "__main__":
    unittest.main()
