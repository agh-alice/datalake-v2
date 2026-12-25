#!/usr/bin/env python3
"""Files of the lake that were deleted or written over, brought back inside the bucket, and one table put back to an
earlier moment. Run through `hack/lake-restore.sh`; docs/runbooks/lake-versioning.md. Commands:

  look                     what was deleted or written over, by hour and directory, in the order of time
  look <since>             what `files <since>` would bring back. Changes nothing
  files <since>            undo every deletion and overwriting since then, in the whole lake
  table <ns.table> <time>  the table as it was then: its files as above, and the catalog points to its metadata file
                           of that time. The other tables stay as they are

Times are UTC, 2027-01-03T11:00. The bucket has to be versioned, and what is to come back younger than the days the rule
`old-versions` keeps.

Why this is enough: a file of the lake is written once and never changed, so the version FIRST written under a name is the
right one, whatever was done to it since. It is found by the order in which S3 lists the versions, not by its time: on
this S3 a version's own time can be moved (docs/runbooks/lake-versioning.md). The time of a deletion or of a later version
decides only what was touched since.
"""

from __future__ import annotations

import collections
import concurrent.futures
import datetime as dt
import gzip
import json
import os
import re
import sys

import lake_warehouse
from s3_keys import Failure

THREADS = 16


def moment(text: str) -> dt.datetime:
    if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d)?Z?", text):
        raise Failure(f"not a time: {text!r}. In UTC, like 2027-01-03T11:00")
    return dt.datetime.fromisoformat(text.rstrip("Z")).replace(tzinfo=dt.timezone.utc)


def touched(s3, bucket: str, prefix: str) -> list[dict]:
    """Every name of which a reader does not get the first version's content now: {key, first, size, when: since when,
    over: written over or only deleted, markers: the marks of deletion that hide the right content}."""
    names: dict[str, dict] = {}
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix):
        # S3 lists a name's versions newest first, so the last one of a name is the one first written.
        for version in page.get("Versions", []):
            name = names.setdefault(version["Key"], {"versions": [], "markers": []})
            name["versions"].append(version)
        for marker in page.get("DeleteMarkers", []):
            names.setdefault(marker["Key"], {"versions": [], "markers": []})["markers"].append(marker)
    found = []
    for key, name in sorted(names.items()):
        if not name["versions"]:
            continue  # its versions have run out: nothing to bring back
        *later, first = name["versions"]
        damage = []  # what happened since the name was last right, newest first
        for event in sorted([*later, *name["markers"]], key=lambda e: (e["IsLatest"], e["LastModified"]), reverse=True):
            # A copy of the first version, put on top by an earlier repair, is as good as the first.
            if (event.get("ETag"), event.get("Size")) == (first["ETag"], first["Size"]):
                break
            damage.append(event)
        if damage:
            found.append({"key": key, "first": first["VersionId"], "size": first["Size"], "over": any("ETag" in e for e in damage),
                          "markers": [e["VersionId"] for e in damage if "ETag" not in e], "when": min(e["LastModified"] for e in damage)})
    return found


def directory(key: str) -> str:
    return "/".join(key.split("/")[:3])


def look(s3, bucket: str, prefix: str) -> None:
    hours = collections.defaultdict(list)
    for one in touched(s3, bucket, prefix):
        hours[(f"{one['when']:%Y-%m-%dT%H}", directory(one["key"]), "written over" if one["over"] else "deleted")].append(one["when"])
    if not hours:
        print("nothing was deleted or written over, as far back as versions are kept")
    # By hour, but from which minute to which: the next question is for a time just before the damage.
    for (_, where, what), when in sorted(hours.items(), key=lambda item: (min(item[1]), item[0])):
        print(f"  {min(when):%Y-%m-%dT%H:%M} to {max(when):%H:%M}  {len(when):6d} {what:12s}  {where}")


def bring_back(s3, bucket: str, prefix: str, since: dt.datetime, really: bool = True) -> int:
    chosen = [one for one in touched(s3, bucket, prefix) if one["when"] >= since]

    def one_file(one: dict) -> None:
        if one["over"]:  # the first version goes on top again, by a copy inside S3
            s3.copy_object(Bucket=bucket, Key=one["key"], CopySource={"Bucket": bucket, "Key": one["key"], "VersionId": one["first"]})
        else:  # only deleted: taking the marks of the deletion away is enough, nothing is copied
            for marker in one["markers"]:
                s3.delete_object(Bucket=bucket, Key=one["key"], VersionId=marker)

    if really:
        with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
            list(pool.map(one_file, chosen))  # the first failure is raised: with a gap this must not look done
    counts = collections.Counter(directory(one["key"]) for one in chosen)
    for where, count in sorted(counts.items()):
        print(f"  {count:6d} files  {where}")
    size = sum(one["size"] for one in chosen)
    print(f"{'brought back' if really else 'would be brought back'}: {len(chosen)} files, {size / 1e9:.3f} GB, "
          f"{sum(one['over'] for one in chosen)} of them had been written over")
    return len(chosen)


def metadata_at(s3, bucket: str, place: str, at: dt.datetime) -> str:
    """The table's metadata file that was the current one at that time. Each says itself when it was written; a table
    that was made anew in the same directory has files of both there, and the time tells them apart."""
    keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{place}/metadata/")
            for o in page.get("Contents", []) if o["Key"].endswith(".metadata.json")]

    def written(key: str) -> tuple[int, str]:
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)["last-updated-ms"], key

    with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
        before = [one for one in pool.map(written, keys) if one[0] <= at.timestamp() * 1000]
    if not before:
        raise Failure(f"no metadata file of {at:%Y-%m-%dT%H:%M} or earlier under {place}: the table is younger, or the files have run out")
    return f"s3://{bucket}/{max(before)[1]}"


def restore_table(s3, warehouse: lake_warehouse.Warehouse, name: str, at: dt.datetime) -> None:
    if not re.fullmatch(r"[a-z0-9_]+\.[a-z0-9_]+", name):
        raise Failure(f"not a table: {name!r}. Like alice.job_info")
    bucket, (namespace, table) = warehouse.s.bucket, name.split(".")
    namespaces = f"{warehouse.catalog_url()}/namespaces"
    tables = f"{namespaces}/{namespace}"
    status, loaded = warehouse.http("GET", f"{tables}/tables/{table}")
    if status == 200:
        place, now = loaded["metadata"]["location"], loaded["metadata-location"]
    else:  # purged, or its metadata file itself is gone. The ingest's tables are where dlt puts them
        place, now = f"{warehouse.s.location}/{namespace}/{table}", ""
        print(f"the catalog cannot show {name} ({status}): taken to be at {place}")
    if not place.startswith(warehouse.s.location + "/"):
        raise Failure(f"{name} is at {place}, outside {warehouse.s.location}")
    place = place.removeprefix(f"s3://{bucket}/").rstrip("/")
    bring_back(s3, bucket, place + "/", at)
    wanted = metadata_at(s3, bucket, place, at)
    if wanted == now:
        print(f"the catalog has {name} at its metadata file of that time already: nothing to change there")
        return
    warehouse.http("POST", namespaces, {"namespace": [namespace]})  # there already: refused, which is fine
    status, answer = warehouse.http("POST", f"{tables}/register", {"name": table, "metadata-location": wanted, "overwrite": True})
    if status != 200:
        raise Failure(f"registering {name} answered {status}: {json.dumps(answer)}. If the table was only dropped: "
                      "`hack/lake-warehouse.sh undrop` first, then this again")
    status, loaded = warehouse.http("GET", f"{tables}/tables/{table}")
    if status != 200 or loaded["metadata-location"] != wanted:
        raise Failure(f"read back otherwise than set: {status} {loaded.get('metadata-location') if status == 200 else loaded}")
    print(f"{name} is back at {wanted.rsplit('/', 1)[1]}; before: {now.rsplit('/', 1)[-1] or 'not to be read in the catalog'}")
    # How far the ingest has read stands in the bucket, not in the table: it believes that it is done. A day earlier than
    # the time asked for, because `last_update` is the collector's, and details of a job arrive up to a day after it.
    print(f"""NOT DONE YET. {name} now lacks what was loaded since {at:%Y-%m-%dT%H:%M}, and no nightly will notice. Load it again:
  hack/try-ingest.sh -e INGEST_REREAD_SINCE={at - dt.timedelta(days=1):%Y-%m-%dT%H:%M} run-nightly
It brings back what `landing` still has, the last 14 days. Older rows do not come back.""")


def main(argv: list[str], env) -> int:
    wanted = {"look": (1, 2), "files": (2,), "table": (3,)}
    if not argv or len(argv) not in wanted.get(argv[0], ()):
        print("usage: lake_restore.py {look [<since>] | files <since> | table <ns.table> <time>}", file=sys.stderr)
        return 2
    try:
        settings = lake_warehouse.Settings.from_env(env)
        at = moment(argv[-1]) if len(argv) > 1 else None
    except Failure as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1

    def program() -> None:
        import boto3
        from botocore.config import Config

        s3 = boto3.client("s3", endpoint_url=settings.endpoint, region_name=settings.region,
                          aws_access_key_id=settings.keys.access_key_id, aws_secret_access_key=settings.keys.secret_access_key,
                          config=Config(s3={"addressing_style": "path"}, max_pool_connections=THREADS))
        if s3.get_bucket_versioning(Bucket=settings.bucket).get("Status") is None:
            raise Failure(f"{settings.bucket} was never versioned: nothing deleted can come back")
        prefix = settings.key_prefix + "/"
        if argv[0] == "table":
            restore_table(s3, lake_warehouse.Warehouse(settings, print), argv[1], at)
        elif at:
            bring_back(s3, settings.bucket, prefix, at, really=argv[0] == "files")
        else:
            look(s3, settings.bucket, prefix)

    return settings.keys.guard(program, f"lake_restore {argv[0]}")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
