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
  old-wal  the WAL files in DIRECTORY that no base backup needs any more. Barman's own
           deletion leaves those of older timelines after a failover (open bugs
           EnterpriseDB/barman#1245 and #1252, read 2026-12-24). Lists them; deletes them
           only with DELETE set. The bucket keeps deleted files for another week.
  originals
           every name under DIRECTORY as Barman left it, hidden or written over since,
           into TARGET_BUCKET under INTO. For a vault after somebody used our key on it.
           Not by time: a lock can be extended without deleting anything, which gives
           the object a new time, and `rclone --s3-version-at` then leaves it out.
           The first version written, except backup.info (STARTED, then DONE): the
           first that says DONE. Can be run again until it says it has all.

Why `chain` exists: nothing else notices a missing WAL file. PostgreSQL counts what the
emergency stop throws away as archived, Barman calls a base backup complete whose WAL
never arrived, and a restore that comes to a gap takes it for the end, starts the
database there and reports success.
"""

from __future__ import annotations

import concurrent.futures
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


def not_needed(backups: list[dict], files: set[str]) -> list[str]:
    """WAL files older than the first one of the oldest usable base backup, on whatever
    timeline. A restore starts at that file and only goes on to higher numbers, also
    across failovers, so nothing before it is ever read again. A backup that failed is
    no reason to keep anything; without a usable one everything stays."""
    begins = [position(b["begin_wal"])[1] for b in backups if b.get("status") == "DONE" and b.get("begin_wal")]
    if not begins:
        raise Failure("no usable base backup: nothing may be deleted")
    return sorted(f for f in files if position(f)[1] < min(begins))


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


def as_barman_left_it(client, vault: str, versions: list[dict]) -> dict:
    """Which of one name's versions, listed newest first, is Barman's: the first written. It writes one name twice,
    backup.info: STARTED, then DONE. There the first that says DONE, else the first (a backup that never finished)."""
    if versions[0]["Key"].endswith("/backup.info"):
        for version in reversed(versions):
            text = client.get_object(Bucket=vault, Key=version["Key"], VersionId=version["VersionId"])["Body"].read()
            if b"status=DONE" in text.splitlines():
                return version
    return versions[-1]


def originals(client, vault: str, directory: str, bucket: str, into: str) -> None:
    written: dict[str, list[dict]] = {}
    for page in client.get_paginator("list_object_versions").paginate(Bucket=vault, Prefix=f"{directory}/"):
        for version in page.get("Versions", []):
            written.setdefault(into + version["Key"][len(directory):], []).append(version)
    if not written:
        raise Failure(f"s3://{vault}/{directory}/ has nothing")
    first = {name: as_barman_left_it(client, vault, versions) for name, versions in written.items()}
    there = {o["Key"]: o["Size"] for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{into}/")
             for o in page.get("Contents", [])}
    if foreign := sorted(set(there) - set(first)):
        raise Failure(f"s3://{bucket}/{into}/ holds {len(foreign)} other things, the first {foreign[0]}: nothing was copied")
    wanted = [(name, v) for name, v in sorted(first.items()) if there.get(name) != v["Size"]]

    def one(item) -> None:
        name, version = item  # `copy` goes in parts when an object is large
        client.copy({"Bucket": vault, "Key": version["Key"], "VersionId": version["VersionId"]}, bucket, name)

    with concurrent.futures.ThreadPoolExecutor(16) as pool:
        list(pool.map(one, wanted))  # the first failure is raised: a gap must not look done
    print(f"s3://{bucket}/{into}/ has all {len(first)} names of s3://{vault}/{directory}/ as Barman left them ({len(wanted)} copied now)")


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

    def old_wal(self, directory: str, delete: bool) -> None:
        backups = self.backups(directory)
        old = set(not_needed(backups, self.wal_files(directory)))
        by_timeline: dict[str, list[str]] = {}
        for name in sorted(old):
            by_timeline.setdefault(name[:8], []).append(name)
        for timeline, names in by_timeline.items():
            print(f"{directory}: timeline {int(timeline, 16)}: {len(names)} files not needed any more, {names[0]} to {names[-1]}")
        if not old:
            print(f"{directory}: every WAL file is still needed")
        if not old or not delete:
            return
        keys = [k for k in self.keys(f"{directory}/wals/") if (m := WAL_FILE.search("/" + k)) and "".join(m.groups()) in old]
        self.store.delete_objects(keys)
        if left := old & self.wal_files(directory):
            raise Failure(f"{len(left)} of them are still there")
        print(f"{len(keys)} deleted; the bucket keeps them as old versions for its lifecycle's time")
        self.chain(directory)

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
    if len(argv) != 1 or argv[0] not in ("try", "chain", "old-wal", "originals"):
        print("usage: db_backups.py {try,chain,old-wal,originals}", file=sys.stderr)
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
        if argv[0] == "originals":  # plain S3: no Barman needed
            import boto3
            from botocore.config import Config

            client = boto3.client("s3", endpoint_url=env["BACKUP_ENDPOINT"], config=Config(s3={"addressing_style": "path"}, max_pool_connections=64))
            originals(client, env["BACKUP_BUCKET"], env["DIRECTORY"], env["TARGET_BUCKET"], env["INTO"])
            return
        bucket = Bucket(env["BACKUP_ENDPOINT"], env["BACKUP_BUCKET"])
        if argv[0] == "try":
            bucket.try_out()
        elif argv[0] == "old-wal":
            bucket.old_wal(env["DIRECTORY"], env.get("DELETE") == "--delete")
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
