#!/usr/bin/env python3
"""Close the directory of a stopped database in envs/prod/storage/values.yaml and give it
a new one: what hack/db-backups.sh start writes. Edits this checkout, nothing else.

A new name after every gap, although pgBackRest would go on in the same place: a restore
that comes to a gap takes it for the end and reports success. Tried on 2026-12-24: from
the base backup before the gap 222 of 285 rows came back, "healthy". That is what a
restore gives until the first base backup after the gap is complete.
"""

from __future__ import annotations

import datetime
import re
import sys

from recover_database import VALUES, Refused, Text, closed_directories, closed_entry


def default_name(directory: str, today: datetime.date) -> str:
    return f"{re.sub(r'-20[0-9]{6}$', '', directory)}-{today:%Y%m%d}"


def next_directory(database: str, stopped: str, until: str, why: str, name: str = "", today: datetime.date | None = None,
                   bucket: str = "") -> str:
    text = Text(VALUES["storage"])
    now = text.get("backups", database, "directory")
    if now != stopped:
        raise Refused(f"the running Cluster stopped in {stopped}, but this checkout says {now or 'none'}: be on the current main")
    new = name or default_name(now, today or datetime.datetime.now(datetime.timezone.utc).date())
    if not re.fullmatch(r"[a-z][a-z0-9-]*[a-z0-9]", new):
        raise Refused(f"{new}: a-z, 0-9 and - only")
    taken = {now, *closed_directories(text, "landing"), *closed_directories(text, "catalog")}
    taken |= {text.get("backups", other, "directory") for other in ("landing", "catalog")}
    if new in taken:
        raise Refused(f"there is a directory {new} already: give another name")
    why = re.sub(r'["\\\n]', " ", why)
    if bucket and not re.fullmatch(r"[a-z0-9][a-z0-9-]*", bucket):
        raise Refused(f"{bucket}: not a bucket's name")
    text.append(closed_entry(text, database, now, until, why), "backups", database, "closed")  # before the bucket changes
    text.set(new, "backups", database, "directory")
    if bucket:  # a move to another bucket is a new directory, too: the chain of backups begins again there
        text.set(bucket, "backups", database, "bucket")
    text.write()
    return new


if __name__ == "__main__":
    # next_directory.py <database> <the directory it leaves> <good until> <why> [<new directory>] [--bucket <bucket>]
    argv, to_bucket = sys.argv[1:], ""
    if "--bucket" in argv:
        at = argv.index("--bucket")
        to_bucket, argv = argv[at + 1], argv[:at] + argv[at + 2:]
    try:
        print(next_directory(*argv[:5], bucket=to_bucket))
    except Refused as exc:
        print(f"REFUSED, nothing was changed: {exc}", file=sys.stderr)
        sys.exit(1)
