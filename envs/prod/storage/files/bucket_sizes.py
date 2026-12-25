"""How full our S3 is, for Prometheus (templates/bucket-sizes.yaml): one number per
bucket and the limit of the grant they share.

Cyfronet's S3 is a Ceph gateway, which answers HEAD on a bucket with the size it counts
against the quota: x-rgw-bytes-used. On 2026-12-24 that was, to the byte, the sum of a
listing with all old versions, in three buckets. Newer Ceph gives the numbers only when
asked with ?read-stats=true (its release notes for Tentacle), so this always asks.

Why not an exporter that exists: ribbybibby/s3_exporter adds up ListObjectsV2, so it
misses the old versions, which count, and knows no quota; the ones for Ceph's gateway need
its admin interface, which belongs to Cyfronet.

All buckets the key can see, not a list: a new one must not be forgotten.

It also watches the locks of the backup vaults (docs/runbooks/backup-vaults.md): each bucket's default retention, the
lock on the newest object under the folders in NEWEST_LOCKED, and what the last copy of the lake said (LAKE_VAULT). A
thing that cannot be read has no number, and the alerts look for numbers that are missing.
"""

from __future__ import annotations

import datetime
import http.server
import json
import os
import re
import sys
import threading
import time
from pathlib import Path

EVERY = 600  # seconds between two looks


def default_lock(client, bucket: str) -> list[str]:
    try:
        rule = client.get_object_lock_configuration(Bucket=bucket)["ObjectLockConfiguration"]["Rule"]["DefaultRetention"]
        days = rule.get("Days") or 365 * rule["Years"]
        return [f's3_bucket_default_lock_days{{bucket="{bucket}",mode="{rule["Mode"]}"}} {int(days)}']
    except Exception:  # noqa: BLE001 -- no object lock, or no default: no number
        return []


def newest_lock(client, bucket: str, prefix: str) -> list[str]:
    """The lock of the newest base backup under `prefix` (`<directory>/base/`), read back from its files: the folder that
    holds the newest `data*.tar*`, the shortest of them, and their mode ("none" when one has no lock or they differ).
    `backup.info` alone does not count: it is there while a backup runs and after one that failed. Nothing is said when
    no folder has a data file."""
    try:
        objects = [o for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
                   for o in page.get("Contents", [])]
        data = [o for o in objects if re.fullmatch(r"data(_\d+)?\.tar(\.\w+)?", o["Key"].rsplit("/", 1)[-1])]
        if not data:
            return []
        folder = max(data, key=lambda o: o["LastModified"])["Key"].rsplit("/", 1)[0] + "/"
        heads = [client.head_object(Bucket=bucket, Key=o["Key"]) for o in objects if o["Key"].startswith(folder)]
        modes = {h.get("ObjectLockMode") for h in heads}
        mode = (modes.pop() if len(modes) == 1 else None) or "none"
        now = datetime.datetime.now(datetime.timezone.utc)
        days = min((h["ObjectLockRetainUntilDate"] - now).total_seconds() / 86400 if h.get("ObjectLockRetainUntilDate") else 0.0
                   for h in heads)
        return [f's3_newest_object_lock_days{{bucket="{bucket}",mode="{mode}",prefix="{prefix}"}} {max(0.0, days):.2f}']
    except Exception as exc:  # noqa: BLE001
        print(f"FAIL: newest under {bucket}/{prefix}: {type(exc).__name__}", file=sys.stderr, flush=True)
        return []


def lake_copy(client, vault: str) -> list[str]:
    """What the last run of the lake's copy wrote about itself (files/lake_copy.py)."""
    try:
        status = json.loads(client.get_object(Bucket=vault, Key="status/lake-copy.json")["Body"].read())
        epoch = {name: datetime.datetime.fromisoformat(status[key]).timestamp()
                 for name, key in (("s3_lake_copy_time_seconds", "time"), ("s3_lake_copy_last_ok_timestamp_seconds", "last_ok")) if status[key]}
        return [f"{name} {int(value)}" for name, value in epoch.items()] + [
            f"s3_lake_copy_refused {1 if status['refused'] else 0}",
            f"s3_lake_copy_hidden_files {int(status['hidden'])}",
            f"s3_lake_copy_would_hide_files {int(status['would_hide'])}",
            f"s3_lake_copy_objects {int(status['objects'])}",
            f"s3_lake_copy_min_lock_days {float(status['min_lock_days']):.2f}",
        ]
    except Exception as exc:  # noqa: BLE001 -- no run yet, or unreadable: LakeCopyNotDone says it
        print(f"FAIL: status of the lake's copy: {type(exc).__name__}", file=sys.stderr, flush=True)
        return []


def read(client, lake_vault: str = "", newest: tuple[str, ...] = ()) -> str:
    """The metrics as text. Any bucket that cannot be read is an error: a sum without it would look like space."""
    lines, limits = [], {}
    for bucket in sorted(b["Name"] for b in client.list_buckets()["Buckets"]):
        headers = client.head_bucket(Bucket=bucket)["ResponseMetadata"]["HTTPHeaders"]
        lines.append(f's3_bucket_bytes{{bucket="{bucket}"}} {int(headers["x-rgw-bytes-used"])}')
        lines.append(f's3_bucket_objects{{bucket="{bucket}"}} {int(headers["x-rgw-object-count"])}')
        lines += default_lock(client, bucket)
        limits = {"s3_quota_bytes": int(headers["x-rgw-quota-user-size"]), "s3_quota_objects": int(headers["x-rgw-quota-user-objects"])}
    if not lines:
        raise ValueError("no bucket")
    for folder in newest:
        lines += newest_lock(client, *folder.split("/", 1))
    if lake_vault:
        lines += lake_copy(client, lake_vault)
    # -1 is Ceph's "no limit": then there is nothing to compare with, and no metric.
    lines += [f"{name} {value}" for name, value in limits.items() if value > 0]
    return "\n".join([*lines, f"s3_bucket_sizes_read_timestamp_seconds {int(time.time())}", ""])


def connect(endpoint: str, keys: Path):
    import boto3
    from botocore.config import Config

    # Read from the files every time: the key is changed now and then (hack/s3-key.sh).
    client = boto3.client("s3", endpoint_url=endpoint, config=Config(s3={"addressing_style": "path"}, connect_timeout=10, read_timeout=30),
                          aws_access_key_id=(keys / "access-key-id").read_text(), aws_secret_access_key=(keys / "secret-access-key").read_text())
    client.meta.events.register("before-call.s3.HeadBucket", lambda params, **_: params["query_string"].update({"read-stats": "true"}))
    return client


class Page(http.server.BaseHTTPRequestHandler):
    text = ""  # the last good answer; its timestamp says how old it is

    def do_GET(self) -> None:
        body = type(self).text.encode()
        self.send_response(200 if self.path == "/metrics" else 404)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body if self.path == "/metrics" else b"")

    def log_message(self, *_) -> None:
        pass


def main() -> None:
    server = http.server.ThreadingHTTPServer(("", 9340), Page)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    while True:
        try:
            Page.text = read(connect(os.environ["ENDPOINT"], Path("/keys")), os.environ.get("LAKE_VAULT", ""),
                             tuple(f for f in os.environ.get("NEWEST_LOCKED", "").split(",") if f))
        except Exception as exc:  # noqa: BLE001 -- S3BucketSizesUnknown says it when it lasts
            print(f"FAIL: {type(exc).__name__}", file=sys.stderr, flush=True)  # no text: it could show the key
        time.sleep(EVERY)


if __name__ == "__main__":
    main()
