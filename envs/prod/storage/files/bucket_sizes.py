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
"""

from __future__ import annotations

import http.server
import os
import sys
import threading
import time
from pathlib import Path

EVERY = 600  # seconds between two looks


def read(client) -> str:
    """The metrics as text. Any bucket that cannot be read is an error: a sum without it would look like space."""
    lines, limits = [], {}
    for bucket in sorted(b["Name"] for b in client.list_buckets()["Buckets"]):
        headers = client.head_bucket(Bucket=bucket)["ResponseMetadata"]["HTTPHeaders"]
        lines.append(f's3_bucket_bytes{{bucket="{bucket}"}} {int(headers["x-rgw-bytes-used"])}')
        lines.append(f's3_bucket_objects{{bucket="{bucket}"}} {int(headers["x-rgw-object-count"])}')
        limits = {"s3_quota_bytes": int(headers["x-rgw-quota-user-size"]), "s3_quota_objects": int(headers["x-rgw-quota-user-objects"])}
    if not lines:
        raise ValueError("no bucket")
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
            Page.text = read(connect(os.environ["ENDPOINT"], Path("/keys")))
        except Exception as exc:  # noqa: BLE001 -- S3BucketSizesUnknown says it when it lasts
            print(f"FAIL: {type(exc).__name__}", file=sys.stderr, flush=True)  # no text: it could show the key
        time.sleep(EVERY)


if __name__ == "__main__":
    main()
