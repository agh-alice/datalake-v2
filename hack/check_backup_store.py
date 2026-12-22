#!/usr/bin/env python3
"""Try the backup bucket with the programs that will really use it, BEFORE a
database depends on it. Run by hack/check-backup-store.sh in a pod with the Barman
Cloud plugin's own sidecar image.

Archives a WAL-sized file with barman-cloud-wal-archive, fetches it back with
barman-cloud-wal-restore, compares, and deletes it with the call that
barman-cloud-backup-delete uses for old backups. The options are the ones the
plugin passes for the ObjectStores in envs/prod/storage/templates/db-backups.yaml.
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

WAL = "000000010000000000000001"


def main() -> int:
    endpoint, bucket = os.environ["BACKUP_ENDPOINT"], os.environ["BACKUP_BUCKET"]
    keys = Path(os.environ["BACKUP_KEYS_DIR"])
    # As the plugin does: the sidecar hands Barman its key in the environment.
    os.environ["AWS_ACCESS_KEY_ID"] = (keys / "access-key-id").read_text()
    os.environ["AWS_SECRET_ACCESS_KEY"] = (keys / "secret-access-key").read_text()
    server = f"check-{uuid.uuid4().hex[:12]}"
    options = ["--endpoint-url", endpoint, "--cloud-provider", "aws-s3", "--addressing-style", "path"]
    where = [f"s3://{bucket}/", server]

    with tempfile.TemporaryDirectory() as directory:
        source, copy = Path(directory, WAL), Path(directory, "copy")
        source.write_bytes(os.urandom(1 << 20) + bytes(15 << 20))
        for step, command in (
            ("written", ["barman-cloud-wal-archive", "--gzip", *options, *where, str(source)]),
            ("read", ["barman-cloud-wal-restore", *options, *where, WAL, str(copy)]),
        ):
            run = subprocess.run(command, capture_output=True, text=True)
            if run.returncode != 0:
                print(f"FAIL: not {step} (exit {run.returncode}): {run.stderr.strip()}", file=sys.stderr)
                return 1
        if copy.read_bytes() != source.read_bytes():
            print("FAIL: read back something else than was written", file=sys.stderr)
            return 1
    print(f"a 16 MB WAL file was written to s3://{bucket}/{server}/ and read back")

    from barman.cloud_providers.aws_s3 import S3CloudInterface

    # Barman deletes one by one, with a warning, when the server wants Content-MD5
    # for many at once: slower, but it works.
    logging.basicConfig(level=logging.WARNING, format="barman: %(message)s")
    logging.getLogger("barman").setLevel(logging.WARNING)
    store = S3CloudInterface(url=f"s3://{bucket}/", endpoint_url=endpoint, addressing_style="path")
    prefix = f"{server}/"
    store.delete_objects([key for key in store.list_bucket(prefix, delimiter="")])
    left = list(store.list_bucket(prefix, delimiter=""))
    if left:
        print(f"FAIL: still there after deleting: {left}", file=sys.stderr)
        return 1
    print("and deleted: old backups can be removed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
