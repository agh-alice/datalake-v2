"""The second copy of the lake, in a bucket the S3 key cannot empty (templates/lake-copy.yaml; docs/runbooks/backup-vaults.md).

The vault is versioned and has object lock (make s3-vault, platform repository): what is written there cannot be removed
before its lock ends. One run, in this order:

1. The lock of EVERY object that is current in the vault is extended, before anything is asked of the catalog or read
   from the vault. So nothing that is wrong there starts a clock: only what a run has hidden runs out.
2. The lake is listed and compared with what the catalog needs (`refusals`). A reason to refuse stops the hiding, and
   nothing else. One of them: the vault holds files and there is no record of a run that hid. Only the very first run has
   none for a good reason, and its vault is empty.
3. `rclone copy --immutable`: new files are copied; a changed file is an error, never an overwrite. rclone only adds.
4. Unless refused, what left the lake is hidden: exactly the names counted in 2, never what another listing says. (A
   listing that fails part way raises: it is not taken for a shorter one.) Their versions stay, locked.
5. The moment, into `catalog/` under the run's time: the catalog's dump (made before this, by pg_dump), the metadata file
   of each table whose files are all in the vault, marks when the moment is not a good one, and the list of the files. A
   restore goes by that list (hack/lake_restore.py), not by the versions' times, which move on this gateway.
6. The locks are read back, and the outcome written to `status/lake-copy.json`, which the exporter bucket-sizes reads.

A refused run stays refused until what it refused is gone (the files are back in the lake, the catalog answers) or a
person accepts (hack/lake-copy.sh). Meanwhile every run copies what is new and records its moment.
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
# What the last run that hid left: {"tables": {table: the keys it needed}, "files": [the keys]}. Runs compare with it.
ACCEPTED = "status/accepted.json.gz"
THREADS = 16
# Below this many files a share says nothing (the first days, a test lake).
SHARE_FROM = 100
# Dumps of the catalog are hidden after this many days; their lock has then run out 30 days later, and the lifecycle
# removes them. Backups of the catalog are kept as long (backups.catalog.retention).
DUMP_DAYS = 30


def now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def refusals(source: set[str], hidden: set[str], tables: dict[str, list[str]], unreadable: dict[str, str],
             before_tables: dict[str, list[str]], before_files: set[str], max_hidden_percent: int) -> list[str]:
    """Why this run must not hide anything. Empty: it may. `source` is what the lake lists, `hidden` what the vault has and
    the lake does not; `tables` is {table: keys its current snapshot needs}, `unreadable` {table: why}; `before_tables`
    and `before_files` are what the last run that hid left."""
    if not source:
        return ["the lake lists nothing"]
    found = [f"table {name} {why}" for name, why in sorted(unreadable.items())]
    for name, needed in sorted(tables.items()):
        missing = [key for key in needed if key not in source]
        if missing:
            found.append(f"table {name}: {len(missing)} files that its current snapshot needs are not in the lake")
    # A table that is gone from the catalog: dropped tables keep their files for 30 days (soft delete), so they are there.
    for name, needed in sorted(before_tables.items()):
        if name not in tables and name not in unreadable and any(key not in source for key in needed):
            found.append(f"table {name} is gone from the catalog, and its files from the lake")
    # Of the files the last run that hid had left: files that came since do not thin the share out.
    gone = hidden & before_files
    if len(before_files) >= SHARE_FROM and len(gone) * 100 > max_hidden_percent * len(before_files):
        found.append(f"{len(gone)} of the {len(before_files)} files the last run that hid had left would be hidden, "
                     f"more than {max_hidden_percent}%")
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


def read_record(s3, bucket: str) -> tuple[dict[str, list[str]], set[str]] | None:
    """(tables, files) of the last run that hid; None when there is no record. What is there but is not one raises."""
    try:
        raw = s3.get_object(Bucket=bucket, Key=ACCEPTED)["Body"].read()
    except s3.exceptions.NoSuchKey:
        return None
    record = json.loads(gzip.decompress(raw))
    return dict(record["tables"]), set(record["files"])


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


def run(env: dict, s3, open_catalog) -> int:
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
    except Exception as exc:  # noqa: BLE001 - whatever is there
        problems.append(f"the last status in the vault cannot be read ({type(exc).__name__}): was the vault written into?")

    try:
        # 2. the listing and the stops
        source = list_keys(s3, lake, prefix)
        there = list_keys(s3, vault, prefix)
        hidden = there - source
        status["would_hide"], status["objects"] = len(hidden), len(there)
        if not source:  # nothing to copy, and never accepted
            status["refused"] = "the lake lists nothing"
            print("REFUSED: the lake lists nothing", file=sys.stderr)
            status["min_lock_days"], _ = shortest_lock(s3, vault, mode)
            return finish()
        reasons: list[str] = []
        tables, metadata, unreadable, known = {}, {}, {}, True
        try:
            tables, metadata, unreadable = table_files(open_catalog(), f"s3://{lake}/{prefix}")
        except Exception as exc:  # noqa: BLE001 - the copy goes on without it
            known = False
            reasons.append(f"the catalog cannot be asked ({type(exc).__name__})")
        before = None
        try:
            before = read_record(s3, vault)
        except Exception as exc:  # noqa: BLE001 - whatever is there
            reasons.append(f"the record of the last run that hid cannot be read ({type(exc).__name__}): was the vault written into?")
        else:
            if before is None and there:
                reasons.append("the vault holds files but there is no record of a run that hid: did the first run fail, or was it removed?")
        before_tables, before_files = before or ({}, set())
        reasons += refusals(source, hidden, tables, unreadable, before_tables if known else {}, before_files,
                            int(env["MAX_HIDDEN_PERCENT"]))
        hide = not reasons or env.get("ACCEPT", "") == str(len(hidden))
        if not hide:
            status["refused"] = "; ".join(reasons)
            print("REFUSED: new files are copied, nothing is hidden:", *reasons, sep="\n  ", file=sys.stderr)
            print(f"If this is what happened to the lake on purpose: hack/lake-copy.sh accept {len(hidden)}", file=sys.stderr)
        elif reasons:
            print(f"accepted by a person ({len(hidden)} files to hide), although:", *reasons, sep="\n  ")

        # 3. the copy
        keys = Path(env["KEYS_DIR"])
        code = rclone(env, keys, env["ENDPOINT"], [
            "copy", f"s3:{lake}/{prefix.rstrip('/')}", f"s3:{vault}/{prefix.rstrip('/')}", "--immutable",
            # By content, not by time: a copy made by the server has a new time, and every file would count as changed.
            "--checksum", "--fast-list", "--transfers", str(THREADS), "--checkers", str(THREADS),
            "--stats-one-line", "--stats-log-level", "NOTICE",
        ])
        if code != 0:
            problems.append(f"rclone copy ended with {code}: see above. A changed file in the lake, or in the vault?")

        # 4. hide what was counted and checked, those names and no others
        unhidden: list[str] = []
        if hide and code == 0:
            unhidden = each(lambda k: s3.delete_object(Bucket=vault, Key=k), sorted(hidden))
            if unhidden:
                problems.append(f"{len(unhidden)} files could not be hidden")
        hid = hide and code == 0 and not unhidden
        files = list_objects(s3, vault, prefix)
        status["hidden"] = len(there - set(files))

        # 5. the moment
        not_whole = dict(unreadable)
        for name, needed in tables.items():
            if lost := [key for key in needed if key not in files]:
                not_whole[name] = f"{len(lost)} of its files are not in the vault"
        marks: dict = {}
        if status["refused"]:
            marks["held"] = reasons
        if not_whole:
            marks["not_whole"] = not_whole
        if not known:
            marks["tables_unknown"] = True
        if code != 0:
            marks["copy_errors"] = code
        if kept := len(hidden & files.keys()):  # in this moment's list although the lake no longer had them
            marks["dropped"] = kept
        stamp = started.strftime("%Y%m%dT%H%M%SZ")
        dump = Path(env["DUMP"]) if env.get("DUMP") else None
        dumped = bool(dump and dump.is_file())
        if dumped:
            s3.put_object(Bucket=vault, Key=f"catalog/{stamp}.dump", Body=dump.read_bytes())
        elif dump:
            problems.append("the catalog was not dumped: see the log of the container `dump`")
            marks["no_dump"] = True
        whole = {name: location for name, location in metadata.items() if name not in not_whole}
        s3.put_object(Bucket=vault, Key=f"catalog/{stamp}.tables.json", Body=json.dumps(whole, indent=1).encode())
        if marks:
            s3.put_object(Bucket=vault, Key=f"catalog/{stamp}.marks.json", Body=json.dumps(marks, indent=1).encode())
        # The list last: a moment is listed only once everything about it is there.
        s3.put_object(Bucket=vault, Key=f"catalog/{stamp}.files.json.gz", Body=gzip.compress(json.dumps(files).encode()))
        if hid:
            # A table that cannot be read keeps what it was last known to need.
            needs = {**{n: v for n, v in before_tables.items() if n in unreadable or not known}, **tables}
            s3.put_object(Bucket=vault, Key=ACCEPTED, Body=gzip.compress(json.dumps({"tables": needs, "files": sorted(files)}).encode()))
            if dumped or not dump:  # without a new dump the old ones stay
                # by the time in the name: an object's own time moves with every extension of its lock
                oldest = (started - dt.timedelta(days=DUMP_DAYS)).strftime("%Y%m%dT%H%M%SZ")
                for key in list_keys(s3, vault, "catalog/"):
                    if key.removeprefix("catalog/").split(".")[0] < oldest:
                        s3.delete_object(Bucket=vault, Key=key)  # hides it; its version stays until the lock ends

        # 6. read back
        status["min_lock_days"], unlocked = shortest_lock(s3, vault, mode)
        status["objects"] = len(files)
        if unlocked:
            problems.append(f"{len(unlocked)} current objects are NOT locked: is the bucket's default retention gone?")
        elif status["min_lock_days"] < days - 5:
            problems.append(f"the lock that ends first ends in {status['min_lock_days']:.1f} days")
        print(f"the vault holds {len(files)} files of the lake; {status['hidden']} hidden by this run")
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
    # Opened by the run, after the locks: a catalog that does not answer must not end it before them.
    return run(env, s3, lambda: load_catalog("lake", **{
        "type": "rest", "uri": env["CATALOG_URI"], "warehouse": env["WAREHOUSE"],
        "token": "dummy",  # Lakekeeper runs without authentication but wants a token
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
        "s3.endpoint": env["ENDPOINT"], "s3.region": env["AWS_DEFAULT_REGION"], "s3.access-key-id": access,
        "s3.secret-access-key": secret,
    }))


if __name__ == "__main__":
    sys.exit(main())
