#!/usr/bin/env python3
"""What hack/db-backups.sh has to look at in the backup bucket itself. Runs in a pod
with the Barman Cloud plugin's own sidecar image, so with the Barman and the boto3 that
make the backups. Commands:

  try      write, read and delete something the way the plugin does, BEFORE a database
           depends on the bucket.
  chain    every directory, its base backups, and how far each of them can be
           restored: read from the names of the WAL files that are really there.
           With DIRECTORY set only that one; with REACHES set as well (a WAL file's
           name) it fails unless a base backup exists from which the WAL goes on
           without a gap to that file.

Why `chain` exists: nothing else notices a missing WAL file. PostgreSQL counts what the
emergency stop throws away as archived, Barman calls a base backup complete whose WAL
never arrived, and a restore that comes to a gap takes it for the end, starts the
database there and reports success.
"""

from __future__ import annotations

import json
import logging
import os
import re
import subprocess
import sys
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path

from s3_keys import Failure, Keys

WAL_FILE = re.compile(r"/wals/(?:[0-9A-F]{16}/)?([0-9A-F]{8})([0-9A-F]{8})([0-9A-F]{8})(?:\.(?:gz|partial|bz2|xz|zst|lz4|snappy))*$")
SEGMENTS = 256  # 16 MB files, 4 GB per "log": CloudNativePG's default


def position(name: str) -> tuple[int, int]:
    """(timeline, running number) of a WAL file."""
    return int(name[:8], 16), int(name[8:16], 16) * SEGMENTS + int(name[16:24], 16)


def file_name(timeline: int, number: int) -> str:
    return f"{timeline:08X}{number // SEGMENTS:08X}{number % SEGMENTS:08X}"


@dataclass(frozen=True)
class Reach:
    last: str  # the last file up to which there is no gap; "" when the first is missing
    gap: str  # the file that is missing although later ones exist; "" when none is


def reach(begin: str, files: set[str]) -> Reach:
    """How far one can go from `begin` without a gap. After a failover the numbers go on
    on a higher timeline, sometimes with the same number on both."""
    timelines: dict[int, set[int]] = {}
    for name in files:
        timeline, number = position(name)
        timelines.setdefault(number, set()).add(timeline)
    timeline, number = position(begin)
    last = ""
    while here := timelines.get(number):
        if timeline not in here:
            if not (higher := [t for t in here if t > timeline]):
                break
            timeline = min(higher)
        last = file_name(timeline, number)
        number += 1
    later = [n for n in timelines if n > number]
    return Reach(last, file_name(timeline, number) if later or not last else "")


class Bucket:
    def __init__(self, endpoint: str, name: str):
        from barman.cloud_providers.aws_s3 import S3CloudInterface

        self.name = name
        self.options = ["--endpoint-url", endpoint, "--cloud-provider", "aws-s3", "--addressing-style", "path"]
        self.store = S3CloudInterface(url=f"s3://{name}/", endpoint_url=endpoint, addressing_style="path")

    def run(self, program: str, *arguments: str) -> str:
        run = subprocess.run([program, *self.options, *arguments], capture_output=True, text=True)
        if run.returncode != 0:
            raise Failure(f"{program} (exit {run.returncode}): {run.stderr.strip()}")
        return run.stdout

    def keys(self, prefix: str) -> list[str]:
        return list(self.store.list_bucket(prefix, delimiter=""))

    # -- try -----------------------------------------------------------------

    def try_out(self) -> None:
        server, wal = f"check-{uuid.uuid4().hex[:12]}", "000000010000000000000001"
        where = (f"s3://{self.name}/", server)
        with tempfile.TemporaryDirectory() as directory:
            source, copy = Path(directory, wal), Path(directory, "copy")
            source.write_bytes(os.urandom(1 << 20) + bytes(15 << 20))
            self.run("barman-cloud-wal-archive", "--gzip", *where, str(source))
            self.run("barman-cloud-wal-restore", *where, wal, str(copy))
            if copy.read_bytes() != source.read_bytes():
                raise Failure("read back something else than was written")
        print(f"a 16 MB WAL file was written to s3://{self.name}/{server}/ and read back")
        # Barman deletes one by one, with a warning, when the server wants Content-MD5
        # for many at once: slower, but it works.
        self.store.delete_objects(self.keys(f"{server}/"))
        if left := self.keys(f"{server}/"):
            raise Failure(f"still there after deleting: {left}")
        print("and deleted: old backups can be removed")

    # -- chain ---------------------------------------------------------------

    def directories(self) -> list[str]:
        return sorted(key.rstrip("/") for key in self.store.list_bucket("", delimiter="/") if key.endswith("/"))

    def backups(self, directory: str) -> list[dict]:
        listed = json.loads(self.run("barman-cloud-backup-list", "--format", "json", f"s3://{self.name}/", directory))
        return sorted(listed["backups_list"], key=lambda b: b["backup_id"])

    def wal_files(self, directory: str) -> set[str]:
        return {"".join(m.groups()) for key in self.keys(f"{directory}/wals/") if (m := WAL_FILE.search("/" + key))}

    def chain(self, directory: str, reaches: str = "") -> None:
        files, backups = self.wal_files(directory), self.backups(directory)
        newest = max(files, key=lambda f: position(f)[::-1], default="")
        print(f"{directory}: {len(files)} WAL files, the newest is {newest or '-'}; {len(backups)} base backups")
        proven = False
        for backup in backups:
            name, begin, end = backup["backup_id"], backup.get("begin_wal"), backup.get("end_wal")
            if backup.get("status") != "DONE" or not begin or not end:
                print(f"  {name}  NOT USABLE: {backup.get('status')}")
                continue
            r = reach(begin, files)
            if not r.last or position(r.last)[1] < position(end)[1]:
                print(f"  {name}  NOT USABLE although Barman says DONE: {r.gap or file_name(position(begin)[0], position(r.last)[1] + 1)} is missing, it needs {begin} to {end}")
            elif r.gap:
                print(f"  {name}  usable, but ONLY UP TO {r.last}: {r.gap} is missing. A restore would stop there without an error")
            else:
                print(f"  {name}  usable, without a gap to the newest WAL file {r.last}")
            if reaches and r.last and position(end)[1] <= position(r.last)[1] >= position(reaches)[1]:
                proven = True
        if reaches and not proven:
            raise Failure(f"no base backup in {directory} from which the WAL goes on without a gap to {reaches}")


def main(argv: list[str], env) -> int:
    if len(argv) != 1 or argv[0] not in ("try", "chain"):
        print("usage: db_backups.py {try,chain}", file=sys.stderr)
        return 2
    try:
        keys = Keys.read(env["BACKUP_KEYS_DIR"])
    except Failure as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    # As the plugin does: the sidecar hands Barman its key in the environment.
    os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"] = keys.access_key_id, keys.secret_access_key

    def program() -> None:
        logging.basicConfig(level=logging.WARNING, format="barman: %(message)s", force=True)
        bucket = Bucket(env["BACKUP_ENDPOINT"], env["BACKUP_BUCKET"])
        if argv[0] == "try":
            bucket.try_out()
        elif env.get("DIRECTORY"):
            bucket.chain(env["DIRECTORY"], env.get("REACHES", ""))
        else:
            directories = bucket.directories()
            print(f"s3://{env['BACKUP_BUCKET']}/ has {len(directories)} directories")
            for directory in directories:
                bucket.chain(directory)

    return keys.guard(program, f"db_backups {argv[0]}")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
