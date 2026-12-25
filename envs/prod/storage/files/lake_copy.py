"""The second copy of the lake, in a bucket the S3 key cannot empty (templates/lake-copy.yaml; docs/runbooks/backup-vaults.md).

The vault is versioned and has object lock (make s3-vault, platform repository): what is written there cannot be removed
before its lock ends. One run, in this order:

1. The lock of EVERY object that is current in the vault is extended, whatever the lake looks like. So a job that is
   refused, or a lake that is damaged, starts no clock: only what an accepted copy has hidden runs out.
2. The stops. The lake is compared with what the catalog needs before anything is hidden (`refusals`).
3. `rclone sync --immutable`: new files are copied, files that left the lake are hidden (their versions stay, locked),
   a changed file makes rclone fail and delete nothing.
4. Into `catalog/`, under the run's time: the catalog's dump (made before this, by pg_dump), each table's current
   metadata file, and the list of every file of the lake as the vault holds it now. A restore to that moment goes by
   this list (hack/lake_restore.py). NOT by the versions' times (`rclone --s3-version-at`): on this gateway, extending
   a lock gives the object a new time, and a file hidden later then looks as if it had not been there yet.
5. The locks are read back, and the outcome written to `status/lake-copy.json`, which the exporter bucket-sizes reads.

The stops are about hiding. Extending never hides anything, copying new files neither.
"""

from __future__ import annotations

import concurrent.futures
import datetime as dt
import gzip
import json
import os
import subprocess
import sys
from pathlib import Path

STATUS = "status/lake-copy.json"
TABLES = "status/tables.json"  # the tables of the last accepted run, with the files each needed
THREADS = 16
# Below this many files in the vault a share says nothing (the first days, a test lake).
SHARE_FROM = 100
# Dumps of the catalog are hidden after this many days; their lock has then run out 30 days later, and the lifecycle
# removes them. Backups of the catalog are kept as long (backups.catalog.retention).
DUMP_DAYS = 30


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def refusals(source: set[str], vault: set[str], tables: dict[str, list[str]], unreadable: dict[str, str],
             previous: dict[str, list[str]], max_hidden_percent: int) -> list[str]:
    """Why this copy must not hide anything. Empty: it may. `source` and `vault` are the keys under the lake's prefix in
    the lake and (current) in the vault; `tables` is {table: keys its current snapshot needs}, `unreadable` {table: why},
    `previous` the tables of the last accepted run."""
    if not source:
        return ["the lake lists nothing"]
    found = [f"table {name} {why}" for name, why in sorted(unreadable.items())]
    for name, needed in sorted(tables.items()):
        missing = [key for key in needed if key not in source]
        if missing:
            found.append(f"table {name}: {len(missing)} files that its current snapshot needs are not in the lake")
    # A table that is gone from the catalog: dropped tables keep their files for 30 days (soft delete), so they are there.
    for name, needed in sorted(previous.items()):
        if name not in tables and name not in unreadable and any(key not in source for key in needed):
            found.append(f"table {name} is gone from the catalog, and its files from the lake")
    hidden = vault - source
    if len(vault) >= SHARE_FROM and len(hidden) * 100 > max_hidden_percent * len(vault):
        found.append(f"{len(hidden)} of the {len(vault)} files would be hidden, more than {max_hidden_percent}%")
    return found


def list_objects(s3, bucket: str, prefix: str = "") -> dict[str, list]:
    """{key: [size, ETag]} of the current objects under `prefix`. An error is an error: a part of a listing would look
    like a loss."""
    found: dict[str, list] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        found.update({o["Key"]: [o["Size"], o["ETag"]] for o in page.get("Contents", [])})
    return found


def list_keys(s3, bucket: str, prefix: str = "") -> set[str]:
    return set(list_objects(s3, bucket, prefix))


def read_json(s3, bucket: str, key: str, default):
    try:
        return json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    except s3.exceptions.NoSuchKey:
        return default


def each(function, keys) -> list[str]:
    """`function` on every key, several at a time. Returns the keys for which it failed."""
    def one(key):
        try:
            function(key)
        except Exception as exc:  # noqa: BLE001 - counted and named below
            print(f"  {key}: {type(exc).__name__} {getattr(exc, 'response', {}).get('Error', {}).get('Code', '')}")
            return key
        return None

    with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
        return [key for key in pool.map(one, keys) if key]


def extend(s3, bucket: str, mode: str, days: int) -> tuple[int, list[str]]:
    keys = list_keys(s3, bucket)
    until = now() + dt.timedelta(days=days)
    failed = each(lambda k: s3.put_object_retention(Bucket=bucket, Key=k, Retention={"Mode": mode, "RetainUntilDate": until}), keys)
    return len(keys), failed


def shortest_lock(s3, bucket: str, mode: str) -> tuple[float, list[str]]:
    """Read back: (the days left on the lock that ends first, the keys that are not locked in `mode` at all)."""
    lefts: list[float] = []

    def look(key):
        head = s3.head_object(Bucket=bucket, Key=key)
        if head.get("ObjectLockMode") != mode:
            raise ValueError("not locked")
        lefts.append((head["ObjectLockRetainUntilDate"] - now()).total_seconds() / 86400)

    unlocked = each(look, list_keys(s3, bucket))
    return (min(lefts) if lefts else 0.0), unlocked


def table_files(catalog, lake_url: str) -> tuple[dict[str, list[str]], dict[str, str], dict[str, str]]:
    """({table: the keys its current snapshot needs}, {table: its current metadata file}, {unreadable table: why}).
    A table that cannot be read is one of the things this looks for: a file of it may be gone. Errors of the catalog
    itself (listing) are raised: then nothing is known."""
    needed: dict[str, list[str]] = {}
    metadata: dict[str, str] = {}
    unreadable: dict[str, str] = {}

    def namespaces(parent=()):
        for namespace in catalog.list_namespaces(parent):
            yield namespace
            yield from namespaces(namespace)

    for namespace in namespaces():
        for identifier in catalog.list_tables(namespace):
            name = ".".join(identifier)
            try:
                table = catalog.load_table(identifier)
                files = {table.metadata_location}
                snapshot = table.current_snapshot()
                if snapshot:
                    files.add(snapshot.manifest_list)
                    for manifest in snapshot.manifests(table.io):
                        files.add(manifest.manifest_path)
                        entries = manifest.fetch_manifest_entry(table.io, discard_deleted=True)
                        files.update(e.data_file.file_path for e in entries)
            except Exception as exc:  # noqa: BLE001 - a reason to refuse, named
                unreadable[name] = f"cannot be read ({type(exc).__name__}): is a file of it gone?"
                continue
            if any(not f.startswith(lake_url) for f in files):
                unreadable[name] = f"has files outside {lake_url}, which are not copied"
                continue
            needed[name] = sorted(f.split("/", 3)[3] for f in files)  # the key within the bucket
            metadata[name] = table.metadata_location
    return needed, metadata, unreadable


def rclone(env: dict, keys: Path, endpoint: str, args: list[str]) -> int:
    config = {
        "RCLONE_CONFIG": "/dev/null",
        "RCLONE_CONFIG_S3_TYPE": "s3",
        "RCLONE_CONFIG_S3_PROVIDER": "Ceph",
        "RCLONE_CONFIG_S3_ENDPOINT": endpoint,
        "RCLONE_CONFIG_S3_ACCESS_KEY_ID": (keys / "access-key-id").read_text(),
        "RCLONE_CONFIG_S3_SECRET_ACCESS_KEY": (keys / "secret-access-key").read_text(),
        "RCLONE_S3_NO_CHECK_BUCKET": "true",
    }
    return subprocess.run([env["RCLONE"], *args], env={**env, **config}).returncode


def run(env: dict, s3, catalog) -> int:
    lake, prefix, vault = env["LAKE_BUCKET"], env["LAKE_PREFIX"].strip("/") + "/", env["VAULT_BUCKET"]
    mode, days = env.get("LOCK_MODE", "COMPLIANCE"), int(env["LOCK_DAYS"])
    started = now()
    status = {"time": started.isoformat(), "ok": False, "refused": "", "hidden": 0, "would_hide": 0, "objects": 0,
              "min_lock_days": 0.0, "last_ok": ""}
    problems: list[str] = []

    def finish() -> int:
        status["ok"] = not problems and not status["refused"]
        if status["ok"]:
            status["last_ok"] = status["time"]
        s3.put_object(Bucket=vault, Key=STATUS, Body=json.dumps(status).encode())
        for problem in problems:
            print(f"FAIL: {problem}", file=sys.stderr)
        print(json.dumps(status))
        return 0 if status["ok"] else 1

    # 1. the locks first: before anything is READ from the vault, so that nothing written into it can stop them
    count, failed = extend(s3, vault, mode, days)
    print(f"locks extended to {days} days from now on {count - len(failed)} of {count} current objects")
    if failed:
        problems.append(f"{len(failed)} locks could not be extended")
    try:
        status["last_ok"] = str(read_json(s3, vault, STATUS, {}).get("last_ok", ""))
    except Exception as exc:  # noqa: BLE001 - somebody with the key can write anything there
        problems.append(f"the last status in the vault cannot be read ({type(exc).__name__}): was the vault written into?")

    try:
        # 2. the stops. The listing first: an empty one needs no catalog to be refused.
        source = list_keys(s3, lake, prefix)
        there = list_keys(s3, vault, prefix)
        hidden = there - source
        status["would_hide"] = len(hidden)
        status["objects"] = len(there)
        tables, metadata, unreadable = table_files(catalog, f"s3://{lake}/{prefix}") if source else ({}, {}, {})
        previous = read_json(s3, vault, TABLES, {})
        reasons = refusals(source, there, tables, unreadable, previous, int(env["MAX_HIDDEN_PERCENT"]))
        accepted = env.get("ACCEPT", "") == str(len(hidden)) and bool(source)  # an empty lake is never accepted
        if reasons and not accepted:
            status["refused"] = "; ".join(reasons)
            print("REFUSED, nothing was copied or hidden:", *reasons, sep="\n  ", file=sys.stderr)
            if source:
                print(f"If this is what happened to the lake on purpose: hack/lake-copy.sh accept {len(hidden)}", file=sys.stderr)
            status["min_lock_days"], _ = shortest_lock(s3, vault, mode)
            return finish()
        if reasons:
            print(f"accepted by a person ({len(hidden)} files to hide), although:", *reasons, sep="\n  ")

        # 3. the copy. --max-delete: rclone may hide what was counted above, and no more
        keys = Path(env["KEYS_DIR"])
        code = rclone(env, keys, env["ENDPOINT"], [
            "sync", f"s3:{lake}/{prefix.rstrip('/')}", f"s3:{vault}/{prefix.rstrip('/')}", "--immutable",
            # By content, not by time: a copy made by the server has a new time, and every file would count as changed.
            "--checksum",
            "--max-delete", str(len(hidden)), "--fast-list", "--transfers", str(THREADS), "--checkers", str(THREADS),
            "--stats-one-line", "--stats-log-level", "NOTICE",
        ])
        files = list_objects(s3, vault, prefix)
        after = set(files)
        status["hidden"] = len(there - after)
        if code != 0:
            problems.append(f"rclone sync ended with {code}: see above. A changed file in the lake, or in the vault?")
        else:
            # 4. the catalog of the same moment, then the list the next run compares with
            stamp = started.strftime("%Y%m%dT%H%M%SZ")
            dump = env.get("DUMP", "")
            if dump:
                s3.put_object(Bucket=vault, Key=f"catalog/{stamp}.dump", Body=Path(dump).read_bytes())
            s3.put_object(Bucket=vault, Key=f"catalog/{stamp}.tables.json", Body=json.dumps(metadata, indent=1).encode())
            s3.put_object(Bucket=vault, Key=f"catalog/{stamp}.files.json.gz", Body=gzip.compress(json.dumps(files).encode()))
            s3.put_object(Bucket=vault, Key=TABLES, Body=json.dumps(tables).encode())
            # by the time in the name: an object's own time moves with every extension of its lock
            oldest = (started - dt.timedelta(days=DUMP_DAYS)).strftime("%Y%m%dT%H%M%SZ")
            for key in list_keys(s3, vault, "catalog/"):
                if key.removeprefix("catalog/").split(".")[0] < oldest:
                    s3.delete_object(Bucket=vault, Key=key)  # hides it; its version stays until the lock ends

        # 5. read back
        status["min_lock_days"], unlocked = shortest_lock(s3, vault, mode)
        status["objects"] = len(after)
        if unlocked:
            problems.append(f"{len(unlocked)} current objects are NOT locked: is the bucket's default retention gone?")
        elif status["min_lock_days"] < days - 5:
            problems.append(f"the lock that ends first ends in {status['min_lock_days']:.1f} days")
        print(f"the vault holds {len(after)} files of the lake; {status['hidden']} hidden by this run")
        return finish()
    except Exception as exc:  # noqa: BLE001 - said in the status, too
        problems.append(f"stopped: {type(exc).__name__} {getattr(exc, 'response', {}).get('Error', {}).get('Code', '')}".strip())
        return finish()


def main() -> int:
    from botocore.config import Config
    from botocore.session import get_session
    from pyiceberg.catalog import load_catalog

    env = dict(os.environ)
    keys = Path(env["KEYS_DIR"])
    access, secret = (keys / "access-key-id").read_text(), (keys / "secret-access-key").read_text()
    s3 = get_session().create_client(
        "s3", endpoint_url=env["ENDPOINT"], region_name=env["AWS_DEFAULT_REGION"], aws_access_key_id=access,
        aws_secret_access_key=secret,
        config=Config(s3={"addressing_style": "path"}, max_pool_connections=THREADS * 2, connect_timeout=10, read_timeout=120,
                      retries={"max_attempts": 5, "mode": "standard"}),
    )
    catalog = load_catalog("lake", **{
        "type": "rest", "uri": env["CATALOG_URI"], "warehouse": env["WAREHOUSE"],
        "token": "dummy",  # Lakekeeper runs without authentication but wants a token
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
        "s3.endpoint": env["ENDPOINT"], "s3.region": env["AWS_DEFAULT_REGION"], "s3.access-key-id": access,
        "s3.secret-access-key": secret,
    })
    return run(env, s3, catalog)


if __name__ == "__main__":
    sys.exit(main())
