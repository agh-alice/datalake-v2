"""envs/prod/storage/files/bucket_sizes.py: one number per bucket, and the limit they share."""

from __future__ import annotations

import datetime
import io
import json
import sys
import unittest

import _render as r

sys.path.insert(0, str(r.chart_dir("storage") / "files"))
import bucket_sizes  # noqa: E402


class S3:
    def __init__(self, sizes, quota="2147483648000", leave_out=""):
        self.sizes, self.quota, self.leave_out = sizes, quota, leave_out

    def list_buckets(self):
        return {"Buckets": [{"Name": name} for name in self.sizes]}

    def head_bucket(self, Bucket):
        headers = {"x-rgw-bytes-used": str(self.sizes[Bucket]), "x-rgw-object-count": "7",
                   "x-rgw-quota-user-size": self.quota, "x-rgw-quota-user-objects": "5000000"}
        headers.pop(self.leave_out, None)
        return {"ResponseMetadata": {"HTTPHeaders": headers}}


class Read(unittest.TestCase):
    def test_every_bucket_and_the_limit(self):
        text = bucket_sizes.read(S3({"lake": 5, "backups": 30333983691}))
        for line in ('s3_bucket_bytes{bucket="backups"} 30333983691', 's3_bucket_bytes{bucket="lake"} 5',
                     's3_bucket_objects{bucket="lake"} 7', "s3_quota_bytes 2147483648000", "s3_quota_objects 5000000"):
            self.assertIn(line + "\n", text)
        self.assertRegex(text, r"s3_bucket_sizes_read_timestamp_seconds [0-9]{10}\n$")

    def test_no_limit_is_not_a_limit_of_minus_one(self):
        self.assertNotIn("s3_quota_bytes", bucket_sizes.read(S3({"lake": 5}, quota="-1")))

    def test_an_answer_without_the_size_is_an_error(self):
        with self.assertRaises(KeyError):
            bucket_sizes.read(S3({"lake": 5}, leave_out="x-rgw-bytes-used"))
        with self.assertRaises(ValueError):
            bucket_sizes.read(S3({}))


class Vaults(unittest.TestCase):
    """The locks: each bucket's default, the newest object under a folder, and the last copy of the lake."""

    class S3(S3):
        def __init__(self):
            super().__init__({"vault-lake": 5, "plain": 5})
            now = datetime.datetime.now(datetime.timezone.utc)
            day = datetime.timedelta(days=1)
            # key: written, locked until, mode
            self.objects = {"db/base/20261223T0000/data.tar.gz": (now - 2 * day, now + 5 * day, "COMPLIANCE"),
                            "db/base/20261224T0000/data.tar.gz": (now - day, now + 6 * day, "COMPLIANCE"),
                            "db/base/20261224T0000/backup.info": (now - day, now + 6 * day, "COMPLIANCE"),
                            "db/base/20261225T0000/backup.info": (now, now + 7 * day, "COMPLIANCE"),  # still running
                            "bare/base/x/data.tar.gz": (now, None, None),
                            "weak/base/x/data_0000.tar.gz": (now, now + 6 * day, "GOVERNANCE"),
                            "weak/base/x/backup.info": (now, now + 6 * day, "GOVERNANCE"),
                            "half/base/x/data.tar.gz": (now, None, None),
                            "half/base/x/backup.info": (now, now + 6 * day, "COMPLIANCE")}
            self.status = {"time": "2026-12-25T09:00:00+00:00", "ok": False, "refused": "the lake lists nothing", "hidden": 0,
                           "would_hide": 283, "objects": 283, "min_lock_days": 29.9, "last_ok": "2026-12-24T09:00:00+00:00"}

        def get_object_lock_configuration(self, Bucket):
            if Bucket == "plain":
                raise RuntimeError("ObjectLockConfigurationNotFoundError")
            return {"ObjectLockConfiguration": {"Rule": {"DefaultRetention": {"Mode": "COMPLIANCE", "Days": 30}}}}

        def get_paginator(self, name):
            objects = self.objects

            class Pages:
                def paginate(self, Bucket, Prefix):
                    yield {"Contents": [{"Key": k, "LastModified": v[0]} for k, v in objects.items() if k.startswith(Prefix)]}

            return Pages()

        def head_object(self, Bucket, Key):
            _, until, mode = self.objects[Key]
            return {"ObjectLockRetainUntilDate": until, "ObjectLockMode": mode} if until else {}

        def get_object(self, Bucket, Key):
            return {"Body": io.BytesIO(json.dumps(self.status).encode())}

    def test_the_default_and_the_newest_object(self):
        text = bucket_sizes.read(self.S3(), newest=tuple(f"vault-lake/{d}/base/" for d in ("db", "bare", "weak", "half")) + ("vault-lake/nothing/",))
        self.assertIn('s3_bucket_default_lock_days{bucket="vault-lake",mode="COMPLIANCE"} 30\n', text)
        self.assertNotIn('s3_bucket_default_lock_days{bucket="plain"', text)
        # The newest folder with data, not the running one with only its backup.info.
        self.assertRegex(text, r'mode="COMPLIANCE",prefix="db/base/"\} (5\.99|6\.00)\n')
        self.assertIn('mode="none",prefix="bare/base/"} 0.00\n', text)
        self.assertRegex(text, r'mode="GOVERNANCE",prefix="weak/base/"\} (5\.99|6\.00)\n')
        self.assertIn('mode="none",prefix="half/base/"} 0.00\n', text)  # the data itself is not locked
        self.assertNotIn('prefix="nothing/"', text)

    def test_the_last_copy_of_the_lake(self):
        text = bucket_sizes.read(self.S3(), lake_vault="vault-lake")
        for line in ("s3_lake_copy_refused 1", "s3_lake_copy_would_hide_files 283", "s3_lake_copy_min_lock_days 29.90",
                     "s3_lake_copy_time_seconds 1798189200", "s3_lake_copy_last_ok_timestamp_seconds 1798102800"):
            self.assertIn(line + "\n", text)

    def test_a_vault_without_a_run_has_no_numbers_and_still_has_sizes(self):
        class NoStatus(self.S3):
            def get_object(self, Bucket, Key):
                raise RuntimeError("NoSuchKey")

        text = bucket_sizes.read(NoStatus(), lake_vault="vault-lake")
        self.assertNotIn("s3_lake_copy", text)
        self.assertIn('s3_bucket_bytes{bucket="vault-lake"} 5\n', text)


if __name__ == "__main__":
    unittest.main()
