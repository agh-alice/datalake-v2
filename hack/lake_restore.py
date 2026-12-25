#!/usr/bin/env python3
"""Bring files of the lake back from the vault (envs/prod/storage/files/lake_copy.py writes it). Run through
`hack/lake-restore.sh`; docs/runbooks/backup-vaults.md. Commands:

  list                          the moments there are: one per run of the copy, marked when not a good one
  table <moment> <ns.table>     the files that table had then, back into the lake; if the catalog no longer has the
                                table, it is registered again with its metadata file of that moment
  files <moment>                every file the lake had then, back into the lake (for the loss of everything; the
                                catalog's dump of the same moment comes with `dump`)
  dump <moment>                 the catalog's dump of that moment, into the lake bucket under recovered/

A moment is taken from the file list that run wrote, not from the versions' times, which move on this gateway.
The lists and dumps are read as they were first written (the oldest version of each name), and of each file the version
with the size and ETag of that list is copied, hidden or not. Files that are in the lake as listed are left alone.

A moment is NOT WHOLE for a table some of whose files the vault did not have (the run that wrote it says so): that table
is not offered at that moment. A HELD moment is one whose run refused to hide: its list still has what the lake had
dropped by then, and `files` brings that back too.
"""

from __future__ import annotations

import concurrent.futures
import gzip
import json
import os
import sys
import urllib.error
import urllib.request

from s3_keys import Failure, Keys

THREADS = 16


def first_written(s3, vault: str, prefix: str) -> dict[str, str]:
    """{name: the id of its OLDEST version} under `prefix`, hidden or not. S3 lists a name's versions newest first."""
    oldest = {}
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=vault, Prefix=prefix):
        for version in page.get("Versions", []):
            oldest[version["Key"]] = version["VersionId"]
    return oldest


def moments(s3, vault: str) -> list[str]:
    return sorted(key.split("/")[1].split(".")[0] for key in first_written(s3, vault, "catalog/") if key.endswith(".files.json.gz"))


def original(s3, vault: str, moment: str, what: str) -> dict:
    key = f"catalog/{moment}.{what}"
    version = first_written(s3, vault, key).get(key)
    if not version:
        raise Failure(f"there is no {key} in the vault: see `list` for the moments and what they lack")
    return {"Bucket": vault, "Key": key, "VersionId": version}


def said(marks: dict) -> str:
    """What the run said against its moment; "" for a good one."""
    parts = []
    if marks.get("not_whole"):
        parts.append("NOT WHOLE: " + ", ".join(sorted(marks["not_whole"])))
    extra = f"`files` also brings back {marks['dropped']} files the lake had already dropped" if marks.get("dropped") else ""
    if marks.get("held"):
        parts.append(f"HELD: {extra}" if extra else "HELD (the lake had dropped nothing)")
    elif extra:
        parts.append(extra)
    for name, words in (("tables_unknown", "TABLES UNKNOWN"), ("no_dump", "NO DUMP"), ("copy_errors", "THE COPY HAD ERRORS")):
        if marks.get(name):
            parts.append(words)
    return "; ".join(parts)


def marks_of(s3, vault: str, moment: str) -> dict:
    key = f"catalog/{moment}.marks.json"
    version = first_written(s3, vault, key).get(key)
    return json.loads(s3.get_object(Bucket=vault, Key=key, VersionId=version)["Body"].read()) if version else {}


def listing(s3, vault: str) -> list[str]:
    lines = []
    for moment in moments(s3, vault):
        lines.append(f"  {moment}  {said(marks_of(s3, vault, moment))}".rstrip())
    return lines


def read(s3, vault: str, moment: str, what: str):
    raw = s3.get_object(**original(s3, vault, moment, what))["Body"].read()
    return json.loads(gzip.decompress(raw) if what.endswith(".gz") else raw)


def version_of(s3, vault: str, key: str, size: int, etag: str) -> str:
    good = []
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=vault, Prefix=key):
        good += [v for v in page.get("Versions", []) if v["Key"] == key and v["Size"] == size and v["ETag"] == etag]
    if not good:
        raise Failure(f"the vault has no version of {key} with the size and ETag of that moment")
    return max(good, key=lambda v: (v["IsLatest"], v["LastModified"]))["VersionId"]


def bring_back(s3, vault: str, lake: str, files: dict[str, list]) -> int:
    """Copy each of `files` ({key: [size, ETag]}) that is not in the lake like that. Returns how many were copied."""
    there = {}
    for prefix in sorted({key.split("/")[0] + "/" for key in files}):
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=lake, Prefix=prefix):
            there.update({o["Key"]: [o["Size"], o["ETag"]] for o in page.get("Contents", [])})
    wanted = [(key, size, etag) for key, (size, etag) in sorted(files.items()) if there.get(key) != [size, etag]]

    def one(item) -> None:
        key, size, etag = item
        source = {"Bucket": vault, "Key": key, "VersionId": version_of(s3, vault, key, size, etag)}
        s3.copy_object(Bucket=lake, Key=key, CopySource=source)

    with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
        list(pool.map(one, wanted))  # the first failure is raised: a restore with a gap must not look done
    return len(wanted)


def bring_dump(s3, vault: str, lake: str, moment: str) -> str:
    """The catalog's dump of that moment into the lake bucket, where it can be fetched. Returns its name there."""
    name = f"recovered/catalog-{moment}.dump"
    s3.copy_object(Bucket=lake, Key=name, CopySource=original(s3, vault, moment, "dump"))
    return name


class Catalog:
    """The three calls of the Iceberg REST catalog that a restore of one table needs."""

    def __init__(self, uri: str, warehouse: str):
        self.base = f"{uri.rstrip('/')}/catalog/v1"
        status, config = self.call("GET", f"/config?warehouse={warehouse}")
        if status != 200:
            raise Failure(f"the catalog answered {status}: {config}")
        self.base += "/" + {**config.get("defaults", {}), **config.get("overrides", {})}["prefix"]

    def call(self, method: str, path: str, body=None) -> tuple[int, dict]:
        request = urllib.request.Request(self.base + path, data=None if body is None else json.dumps(body).encode(), method=method,
                                         headers={"Content-Type": "application/json", "Authorization": "Bearer dummy"})
        try:
            with urllib.request.urlopen(request, timeout=60) as answer:
                raw, status = answer.read(), answer.status
        except urllib.error.HTTPError as exc:
            raw, status = exc.read(), exc.code
        return status, json.loads(raw) if raw else {}

    def current(self, namespace: str, table: str) -> str:
        status, answer = self.call("GET", f"/namespaces/{namespace}/tables/{table}")
        return answer.get("metadata-location", "") if status == 200 else ""

    def register(self, namespace: str, table: str, metadata_location: str) -> None:
        self.call("POST", "/namespaces", {"namespace": [namespace]})  # there already: refused, which is fine
        status, answer = self.call("POST", f"/namespaces/{namespace}/register", {"name": table, "metadata-location": metadata_location})
        if status != 200:
            raise Failure(f"registering {namespace}.{table} answered {status}: {json.dumps(answer)}. If the table was only "
                          "dropped, bring it back with `hack/lake-warehouse.sh undrop` instead")


def restore_table(s3, catalog, vault: str, lake: str, moment: str, name: str) -> None:
    marks = marks_of(s3, vault, moment)
    if why := marks.get("not_whole", {}).get(name):
        raise Failure(f"{name} was not whole at {moment} ({why}): take another moment, `list` marks them")
    metadata = read(s3, vault, moment, "tables.json")
    if name not in metadata:
        unknown = ": which tables there were then is not known" if marks.get("tables_unknown") else f"; there were: {', '.join(sorted(metadata))}"
        raise Failure(f"no table {name} at {moment}{unknown}")
    location = metadata[name]
    directory = location.split("/", 3)[3].split("/metadata/")[0] + "/"
    files = {k: v for k, v in read(s3, vault, moment, "files.json.gz").items() if k.startswith(directory)}
    print(f"{name} at {moment}: {len(files)} files under {directory}")
    print(f"{bring_back(s3, vault, lake, files)} of them copied back")
    namespace, table = name.rsplit(".", 1)
    now = catalog.current(namespace, table)
    if not now:
        catalog.register(namespace, table, location)
        print(f"{name} registered again, at {location.rsplit('/', 1)[1]}")
    elif now != location:
        print(f"the catalog has {name} at a later metadata file ({now.rsplit('/', 1)[1]}); it was not changed. "
              "Its files of that moment are back: see the runbook if the table has to go back, too")
    else:
        print(f"the catalog has {name} at that very metadata file: nothing to change there")


def main(argv: list[str], env) -> int:
    if not argv or len(argv) != {"list": 1, "table": 3, "files": 2, "dump": 2}.get(argv[0]):
        print("usage: lake_restore.py {list | table <moment> <ns.table> | files <moment> | dump <moment>}", file=sys.stderr)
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
                          config=Config(s3={"addressing_style": "path"}, max_pool_connections=THREADS * 2))
        vault, lake = env["VAULT_BUCKET"], env["LAKE_BUCKET"]
        if argv[0] == "list":
            print("\n".join(listing(s3, vault)))
            return
        if argv[0] != "table" and (note := said(marks_of(s3, vault, argv[1]))):
            print(f"NOTE: the run of {argv[1]} said: {note}")
        if argv[0] == "files":
            files = read(s3, vault, argv[1], "files.json.gz")
            print(f"the lake at {argv[1]}: {len(files)} files")
            print(f"{bring_back(s3, vault, lake, files)} of them copied back")
        elif argv[0] == "dump":
            print(f"s3://{lake}/{bring_dump(s3, vault, lake, argv[1])}")
        else:
            restore_table(s3, Catalog(env["LAKEKEEPER_URI"], env["LAKE_WAREHOUSE"]), vault, lake, argv[1], argv[2])

    return keys.guard(program, f"lake_restore {argv[0]}")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
