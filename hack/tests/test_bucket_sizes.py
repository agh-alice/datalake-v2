"""envs/prod/storage/files/bucket_sizes.py: one number per bucket, and the limit they share."""

from __future__ import annotations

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


if __name__ == "__main__":
    unittest.main()
