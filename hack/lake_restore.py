#!/usr/bin/env python3
"""Files of the lake that were deleted or written over, brought back inside the bucket, and one table put back to an
earlier moment. Run through `hack/lake-restore.sh`; docs/runbooks/lake-versioning.md. Commands:

  look                     what was deleted or written over, by hour and directory, in the order of time
  look <since>             what `files <since>` would bring back. Changes nothing
  files <since>            undo what was done to files since then, in the whole lake
  files <since> --written-over   the same, and put the OLDEST content back where a file was written over
  table <ns.table> <time>  the table as it was then: its files as above, and the catalog points to its metadata file
                           of that time. The other tables stay as they are

Times are UTC, 2027-01-03T11:00. The bucket has to be versioned, and what is to come back younger than the days the rule
`old-versions` keeps.

A file of the lake is written once and never changed, so a name has one right content. This program takes it for certain in
two cases only: all versions of the name have the same content, or one of them carries the mark of an earlier repair.
Otherwise something was written over. Then the oldest version is the right one, UNLESS the right one has run out already or
somebody has repaired the file by other means. A program cannot know that: the file is left alone and named, and the end is
a FAIL. A person who does know says `--written-over`; the repair then has the mark.

Versions are taken in the order in which S3 lists them, never by their times, which can move on this S3.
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
MARK = "restored-from"  # x-amz-meta-restored-from: the version a repair was copied from


def moment(text: str) -> dt.datetime:
    if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d)?Z?", text):
        raise Failure(f"not a time: {text!r}. In UTC, like 2027-01-03T11:00")
    return dt.datetime.fromisoformat(text.rstrip("Z")).replace(tzinfo=dt.timezone.utc)


def touched(s3, bucket: str, prefix: str, since: dt.datetime | None = None) -> list[dict]:
    """Every name (last touched since then) of which a reader does not get the right content for certain: {key, when: last
    touched, right: the version that has it, None when that is not certain, versions, markers: its marks of deletion}."""
    names: dict[str, tuple[list, list]] = collections.defaultdict(lambda: ([], []))
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=bucket, Prefix=prefix):
        for version in page.get("Versions", []):  # of each name the newest first
            names[version["Key"]][0].append(version)
        for marker in page.get("DeleteMarkers", []):
            names[marker["Key"]][1].append(marker)

    def judged(key: str) -> dict | None:
        versions, markers = names[key]
        if not versions:
            return None  # all have run out
        when = next(one["LastModified"] for one in (*versions, *markers) if one["IsLatest"])
        if since and when < since:
            return None
        if len({(v["ETag"], v["Size"]) for v in versions}) == 1:
            right = versions[0]
        else:
            right = next((v for v in versions if MARK in s3.head_object(Bucket=bucket, Key=key, VersionId=v["VersionId"])["Metadata"]), None)
        if right and right["IsLatest"]:
            return None
        return {"key": key, "when": when, "right": right, "versions": versions, "markers": markers}

    with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
        return [one for one in pool.map(judged, sorted(names)) if one]


def directory(key: str) -> str:
    return "/".join(key.split("/")[:3])


def look(s3, bucket: str, prefix: str) -> None:
    hours = collections.defaultdict(list)
    for one in touched(s3, bucket, prefix):
        what = "deleted" if one["right"] is one["versions"][0] else "written over"
        hours[(f"{one['when']:%Y-%m-%dT%H}", directory(one["key"]), what)].append(one["when"])
    if not hours:
        print("nothing was deleted or written over, as far back as versions are kept")
    # By hour, but from which minute to which: the next question is for a time just before the damage.
    for (_, where, what), when in sorted(hours.items(), key=lambda item: (min(item[1]), item[0])):
        print(f"  {min(when):%Y-%m-%dT%H:%M} to {max(when):%H:%M}  {len(when):6d} {what:12s}  {where}")


def bring_back(s3, bucket: str, prefix: str, since: dt.datetime, really: bool = True, written_over: bool = False) -> None:
    found = touched(s3, bucket, prefix, since)
    left = [] if written_over else [one for one in found if not one["right"]]
    chosen = [one for one in found if one["right"] or written_over]

    def one_file(one: dict) -> None:
        right = one["right"] or one["versions"][-1]
        if right is one["versions"][0]:  # only deleted: without the marks of deletion the newest version is there again
            for marker in one["markers"]:
                s3.delete_object(Bucket=bucket, Key=one["key"], VersionId=marker["VersionId"])
        else:
            s3.copy_object(Bucket=bucket, Key=one["key"], MetadataDirective="REPLACE", Metadata={MARK: right["VersionId"]},
                           CopySource={"Bucket": bucket, "Key": one["key"], "VersionId": right["VersionId"]})

    if really:
        with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
            list(pool.map(one_file, chosen))  # the first failure is raised: with a gap this must not look done
    for where, count in sorted(collections.Counter(directory(one["key"]) for one in chosen).items()):
        print(f"  {count:6d} files  {where}")
    print(f"{'brought back' if really else 'would be brought back'}: {len(chosen)} files")
    if left:
        for one in left[:20]:
            print(f"  LEFT ALONE  {one['key']}  written over {one['when']:%Y-%m-%dT%H:%M}, the oldest version is of {one['versions'][-1]['LastModified']:%Y-%m-%dT%H:%M}")
        raise Failure(f"{len(left)} files were written over{', the first 20 above,' if len(left) > 20 else ''} and which content is right is not certain: "
                      "left alone. Read \"Files that were written over\" in docs/runbooks/lake-versioning.md")


def metadata_at(s3, bucket: str, place: str, at: dt.datetime, uuid: str | None) -> str:
    """The table's metadata file that was the current one at that time; each says itself when it was written and of which
    table it is. A table that was made anew in the same directory has files of both there."""
    keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{place}/metadata/")
            for o in page.get("Contents", []) if o["Key"].endswith(".metadata.json")]

    def written(key: str) -> tuple[int, str, str]:
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        try:
            content = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except ValueError:
            print(f"  left out, it cannot be read: {key}")
            return sys.maxsize, key, ""
        return content["last-updated-ms"], key, content["table-uuid"]

    with concurrent.futures.ThreadPoolExecutor(THREADS) as pool:
        before = [one for one in pool.map(written, keys) if one[0] <= at.timestamp() * 1000 and uuid in (None, one[2])]
    if not before:
        raise Failure(f"no metadata file of this table of {at:%Y-%m-%dT%H:%M} or earlier under {place}: it is younger, or the files have run out")
    if len({one[2] for one in before}) > 1:
        raise Failure(f"under {place} are metadata files of more than one table, and the catalog does not say which one is meant")
    return f"s3://{bucket}/{max(before)[1]}"


def restore_table(s3, warehouse: lake_warehouse.Warehouse, name: str, at: dt.datetime) -> None:
    if not re.fullmatch(r"[a-z0-9_]+\.[a-z0-9_]+", name):
        raise Failure(f"not a table: {name!r}. Like alice.job_info")
    bucket, (namespace, table) = warehouse.s.bucket, name.split(".")
    namespaces = f"{warehouse.catalog_url()}/namespaces"
    tables = f"{namespaces}/{namespace}"
    status, loaded = warehouse.http("GET", f"{tables}/tables/{table}")
    if status == 200:
        place, now, uuid = loaded["metadata"]["location"], loaded["metadata-location"], loaded["metadata"]["table-uuid"]
    else:  # purged, or its metadata file itself is gone. The ingest's tables are where dlt puts them
        place, now, uuid = f"{warehouse.s.location}/{namespace}/{table}", "", None
        print(f"the catalog cannot show {name} ({status}): taken to be at {place}")
    if not place.startswith(warehouse.s.location + "/"):
        raise Failure(f"{name} is at {place}, outside {warehouse.s.location}")
    place = place.removeprefix(f"s3://{bucket}/").rstrip("/")
    bring_back(s3, bucket, place + "/", at)  # stops here when a file is left alone: the table might need it
    wanted = metadata_at(s3, bucket, place, at, uuid)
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
    step = "run-texts" if table == "trace_text" else "run-nightly"  # the texts have a step of their own
    print(f"""NOT DONE YET. {name} now lacks what was loaded since {at:%Y-%m-%dT%H:%M}, and no nightly will notice. Load it again:
  hack/try-ingest.sh -e INGEST_REREAD_SINCE={at - dt.timedelta(days=1):%Y-%m-%dT%H:%M} {step}
It brings back what `landing` still has (ingest.retentionDays). Older rows do not come back.""")


def main(argv: list[str], env) -> int:
    written_over = argv[0:1] == ["files"] and argv[-1] == "--written-over"
    argv = argv[:-1] if written_over else argv
    wanted = {"look": (1, 2), "files": (2,), "table": (3,)}
    if not argv or len(argv) not in wanted.get(argv[0], ()):
        print("usage: lake_restore.py {look [<since>] | files <since> [--written-over] | table <ns.table> <time>}", file=sys.stderr)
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
            bring_back(s3, settings.bucket, prefix, at, really=argv[0] == "files", written_over=written_over)
        else:
            look(s3, settings.bucket, prefix)

    return settings.keys.guard(program, f"lake_restore {argv[0]}")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
