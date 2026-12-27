#!/usr/bin/env python3
"""Versioning of the lake's bucket, so that a delete or an overwrite only hides what was there. Run through
`hack/lake-versioning.sh`, which starts this file in a short-lived pod; docs/runbooks/lake-versioning.md. Commands:

  status   versioning, the lifecycle rules, and how much lies there: current, hidden or replaced versions, and the
           deletions still held, with the date of the oldest (older than the rule's days: the rule does not work).
  on       versioning on, and a rule that removes a hidden or replaced version after OLD_VERSION_DAYS. Rules of others
           stay: setting the rules replaces ALL of a bucket's, so they are read first and written back.
  suspend  no new versions; those there stay until the rule removes them. Versioning cannot be taken off again.
  create   a NEW bucket for the lake: versioned, with object lock but WITHOUT a default retention, the two rules and a
           README. Whatever is there already is refused: this never touches a bucket that exists.

Object lock can only be given to a bucket when it is made (this S3 answers 409 later). Without a default retention it
locks nothing: every version can be deleted as in any versioned bucket, and so can the bucket. It leaves the choice open.

It is a protection against a wrong command or a fault of a program. It is not a second copy.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from s3_keys import Failure, Keys

OURS = "old-versions"
ABORT = "abort-uploads-7d"
README = "lake-bucket.README.md"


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


def create(s3, bucket: str, days: int, readme: bytes) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except s3.exceptions.ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:  # 403: somebody else's
            raise Failure(f"cannot ask about {bucket}: {exc.response['Error']['Code']}") from None
    else:
        raise Failure(f"{bucket} exists: nothing was done. `status` shows what it is")
    s3.create_bucket(Bucket=bucket, ObjectLockEnabledForBucket=True)
    abort = {"ID": ABORT, "Status": "Enabled", "Filter": {"Prefix": ""}, "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 7}}
    s3.put_bucket_lifecycle_configuration(Bucket=bucket, LifecycleConfiguration={"Rules": [abort, rule(days)]})
    s3.put_object(Bucket=bucket, Key="README.md", Body=readme)

    lock = s3.get_object_lock_configuration(Bucket=bucket)["ObjectLockConfiguration"]
    there = {one.get("ID"): one for one in rules(s3, bucket)}
    head = s3.head_object(Bucket=bucket, Key="README.md")
    wrong = [what for what, right in {
        "object lock": lock.get("ObjectLockEnabled") == "Enabled",
        "NO default retention": not lock.get("Rule"),
        "versioning": s3.get_bucket_versioning(Bucket=bucket).get("Status") == "Enabled",
        "the rule for uploads": there.get(ABORT, {}).get("AbortIncompleteMultipartUpload", {}).get("DaysAfterInitiation") == 7,
        "the rule for old versions": there.get(OURS, {}).get("NoncurrentVersionExpiration", {}).get("NoncurrentDays") == days,
        "the README, not locked": head["ContentLength"] == len(readme) and not head.get("ObjectLockMode"),
    }.items() if not right]
    if wrong:
        raise Failure(f"{bucket} was made, but read back otherwise than set: {', '.join(wrong)}")
    print(f"made {bucket}: object lock possible, no default retention")
    status(s3, bucket)


COMMANDS = ("status", "on", "suspend", "create")


def main(argv: list[str], env) -> int:
    if len(argv) != 1 or argv[0] not in COMMANDS:
        print(f"usage: lake_versioning.py {{{','.join(COMMANDS)}}}", file=sys.stderr)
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
        if argv[0] == "create":
            create(s3, bucket, int(env["OLD_VERSION_DAYS"]), Path(__file__).with_name(README).read_bytes())
        elif argv[0] == "on":
            on(s3, bucket, int(env["OLD_VERSION_DAYS"]))
        else:
            {"status": status, "suspend": suspend}[argv[0]](s3, bucket)

    return keys.guard(program, f"lake_versioning {argv[0]}")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
