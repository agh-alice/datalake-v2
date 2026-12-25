#!/usr/bin/env python3
"""Versioning of the lake's bucket, so that a delete or an overwrite only hides what was there. Run through
`hack/lake-versioning.sh`, which starts this file in a short-lived pod; docs/runbooks/lake-versioning.md. Commands:

  status   versioning, the lifecycle rules, and how much lies there: current, hidden or replaced versions, and the
           deletions still held, with the date of the oldest (older than the rule's days: the rule does not work).
  on       versioning on, and a rule that removes a hidden or replaced version after OLD_VERSION_DAYS. Rules of others
           stay: setting the rules replaces ALL of a bucket's, so they are read first and written back.
  suspend  no new versions; those there stay until the rule removes them. Versioning cannot be taken off again.

It is a protection against a wrong command or a fault of a program. It is not a second copy.
"""

from __future__ import annotations

import os
import sys

from s3_keys import Failure, Keys

OURS = "old-versions"


def rules(s3, bucket: str) -> list[dict]:
    try:
        return s3.get_bucket_lifecycle_configuration(Bucket=bucket)["Rules"]
    except s3.exceptions.ClientError as exc:
        if exc.response["Error"]["Code"] == "NoSuchLifecycleConfiguration":
            return []
        raise


def rule(days: int) -> dict:
    return {"ID": OURS, "Status": "Enabled", "Filter": {"Prefix": ""},
            "NoncurrentVersionExpiration": {"NoncurrentDays": days}, "Expiration": {"ExpiredObjectDeleteMarker": True}}


def status(s3, bucket: str) -> None:
    print(f"{bucket}: versioning {s3.get_bucket_versioning(Bucket=bucket).get('Status', 'never switched on')}")
    for one in rules(s3, bucket):
        print("  rule", {k: v for k, v in one.items() if k != "Status"}, one["Status"])
    count = {"current": [0, 0], "old versions": [0, 0]}
    markers, oldest = 0, None
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket):
        for version in page.get("Versions", []):
            of = count["current" if version["IsLatest"] else "old versions"]
            of[0] += 1
            of[1] += version["Size"]
        for marker in page.get("DeleteMarkers", []):
            markers += 1
            oldest = min(oldest or marker["LastModified"], marker["LastModified"])
    for name, (number, size) in count.items():
        print(f"  {name}: {number} objects, {size / 1e9:.3f} GB")
    print(f"  delete markers: {markers}" + (f", the oldest from {oldest:%Y-%m-%d}" if oldest else ""))


def on(s3, bucket: str, days: int) -> None:
    others = [one for one in rules(s3, bucket) if one.get("ID") != OURS]
    # The rule first: a version that is made before there is a rule for it would stay until somebody set one.
    s3.put_bucket_lifecycle_configuration(Bucket=bucket, LifecycleConfiguration={"Rules": [*others, rule(days)]})
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    there = {one.get("ID") for one in rules(s3, bucket)}
    missing = {one.get("ID") for one in others} | {OURS}
    if missing - there or s3.get_bucket_versioning(Bucket=bucket).get("Status") != "Enabled":
        raise Failure(f"read back otherwise than set: rules {sorted(there)}")
    status(s3, bucket)


def suspend(s3, bucket: str) -> None:
    if s3.get_bucket_versioning(Bucket=bucket).get("Status") != "Enabled":
        raise Failure("versioning is not on")
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Suspended"})
    status(s3, bucket)


def main(argv: list[str], env) -> int:
    if len(argv) != 1 or argv[0] not in ("status", "on", "suspend"):
        print("usage: lake_versioning.py {status,on,suspend}", file=sys.stderr)
        return 2
    try:
        keys = Keys.read(env["LAKE_KEYS_DIR"])
    except Failure as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1

    def program() -> None:
        import boto3
        from botocore.config import Config

        s3 = boto3.client("s3", endpoint_url=env["LAKE_ENDPOINT"], region_name=env["LAKE_REGION"],
                          aws_access_key_id=keys.access_key_id, aws_secret_access_key=keys.secret_access_key,
                          config=Config(s3={"addressing_style": "path"}))
        bucket = env["LAKE_BUCKET"]
        if argv[0] == "on":
            on(s3, bucket, int(env["OLD_VERSION_DAYS"]))
        else:
            {"status": status, "suspend": suspend}[argv[0]](s3, bucket)

    return keys.guard(program, f"lake_versioning {argv[0]}")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
