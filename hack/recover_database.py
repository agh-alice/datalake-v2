#!/usr/bin/env python3
"""Write the change that brings a lost database back from its backup: a new Cluster
under a NEW NAME, made from the old one's directory. Edits the values files of this
checkout, nothing else; look at the diff, merge it, and the rest happens by itself.

  hack/recover_database.py catalog            the names are chosen: catalog -> catalog-b
  hack/recover_database.py landing --why "..." --name landing-x --source landing-2

Why not under its own name: the old Cluster would have to be deleted first, and Argo CD
then either makes an empty database at once (if Git still says so), or does nothing at
all (if its last sync failed, which it does while a Cluster is broken) until somebody
presses Sync on the hub, and the new pods wait for the old volumes of the same name to
go. Under a new name nothing has to be deleted, the clients follow because every
address and password Secret carries the name, and the old one is cut off by its missing
network policy and can be looked at. This is also how `landing` and `catalog` replaced
their predecessors.

What is to be done before and after: docs/runbooks/bootstrap-cyfronet.md, section 8.6.
"""

from __future__ import annotations

import argparse
import datetime
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VALUES = {tier: ROOT / "envs" / "prod" / tier / "values.yaml" for tier in ("storage", "compute", "orchestration")}


class Refused(Exception):
    pass


class Text:
    """A values file, changed line by line so that its comments stay."""

    def __init__(self, path: Path):
        self.path, self.lines = path, path.read_text().split("\n")

    def find(self, *path: str) -> int:
        """The line of a key, given the keys above it."""
        at, indent = -1, -1
        for key in path:
            for i in range(at + 1, len(self.lines)):
                line = self.lines[i]
                if not line.strip() or line.lstrip().startswith("#"):
                    continue
                depth = len(line) - len(line.lstrip())
                if depth <= indent and at >= 0:
                    raise Refused(f"{self.path.name}: no {'.'.join(path)}")
                if re.match(rf"\s*{re.escape(key)}:(\s|$)", line) and (indent >= 0 or depth == 0):
                    at, indent = i, depth
                    break
            else:
                raise Refused(f"{self.path.name}: no {'.'.join(path)}")
        return at

    def get(self, *path: str) -> str:
        value = self.lines[self.find(*path)].split(":", 1)[1]
        return re.sub(r"\s#.*$", "", value).strip().strip("\"'")

    def set(self, value: str, *path: str) -> None:
        i = self.find(*path)
        head, _, rest = self.lines[i].partition(":")
        comment = re.search(r"\s+#.*$", rest)
        self.lines[i] = f"{head}: {value}{comment.group(0) if comment else ''}"

    def append(self, entry: str, *path: str) -> None:
        """Add an entry to a list written as `[]` or in block form."""
        i = self.find(*path)
        indent = " " * (len(self.lines[i]) - len(self.lines[i].lstrip()) + 2)
        if self.get(*path) == "[]":
            self.set("", *path)
            self.lines[i] = self.lines[i].rstrip()
        elif self.get(*path):
            raise Refused(f"{'.'.join(path)}: write the list in block form first")
        end = i + 1
        while end < len(self.lines) and self.lines[end].startswith((indent + "- ", indent + "  ")):
            end += 1
        self.lines.insert(end, f"{indent}- {entry}")

    def replace(self, old: str, new: str) -> None:
        self.lines = [line.replace(old, new) for line in self.lines]

    def write(self) -> None:
        self.path.write_text("\n".join(self.lines))


def next_name(name: str) -> str:
    base, _, letter = name.rpartition("-")
    if base and len(letter) == 1 and "b" <= letter < "z":
        return f"{base}-{chr(ord(letter) + 1)}"
    return f"{name}-b"


def closed_directories(text: Text, database: str) -> list[str]:
    first, last = text.find("backups", database, "closed"), text.find("backups", database, "restoreFrom")
    return re.findall(r"^\s+- \{?\s*directory: ([a-z0-9-]+)", "\n".join(text.lines[first:last]), re.M)


def bucket_of_database(text: Text, database: str) -> str:
    """Where a database's backups go now: its own `bucket`, or backups.bucket."""
    return text.get("backups", database, "bucket") or text.get("backups", "bucket")


def closed_entry(text: Text, database: str, directory: str, until: str, why: str) -> str:
    """What `closed` gets for the directory a database leaves: with its bucket, when that is not backups.bucket."""
    bucket = bucket_of_database(text, database)
    noted = "" if bucket == text.get("backups", "bucket") else f", bucket: {bucket}"
    return f'{{directory: {directory}, until: "{until}", why: "{why}"{noted}}}'


def recover(database: str, name: str, until: str, why: str, source: str = "", target: str = "") -> tuple[str, str, str]:
    texts = {tier: Text(path) for tier, path in VALUES.items()}
    storage = texts["storage"]
    key = {"landing": "landingDb", "catalog": "lakekeeperDb"}[database]
    old, directory = storage.get(key, "name"), storage.get("backups", database, "directory")
    new = name or next_name(old)
    if new == old:
        raise Refused(f"{database} is called {old} already")
    closed = closed_directories(storage, database)
    if directory:
        storage.append(closed_entry(storage, database, directory, until, why), "backups", database, "closed")
        closed.append(directory)
    if not closed:
        raise Refused(f"{database} was never backed up: there is no directory to recover from")
    source = source or closed[-1]
    if source not in closed:
        raise Refused(f"{source} is not a directory of {database}: {', '.join(closed)}")
    if new in closed:
        raise Refused(f"there is a directory {new} already: choose another --name")
    storage.set(new, key, "name")
    storage.set(new, "backups", database, "directory")
    storage.set(source, "backups", database, "restoreFrom")
    storage.set(f'"{target}"', "backups", database, "restoreUntil")  # "" takes an earlier recovery's moment away
    if database == "catalog":
        for item, suffix in (("host_read", "-rw.datalake-storage.svc"), ("host_write", "-rw.datalake-storage.svc"),
                             ("userSecret", "-app"), ("passwordSecret", "-app")):
            if storage.get("lakekeeper", "externalDatabase", item) != old + suffix:
                raise Refused(f"lakekeeper.externalDatabase.{item} is not {old + suffix}")
            storage.set(new + suffix, "lakekeeper", "externalDatabase", item)
    else:
        texts["compute"].set(new, "global", "landingDbCluster")
        host = ("cern-jobs-collector", "database", "host")
        if texts["orchestration"].get(*host) != old + "-rw.datalake-storage.svc":
            raise Refused(f"{'.'.join(host)} is not {old}-rw.datalake-storage.svc")
        texts["orchestration"].set(new + "-rw.datalake-storage.svc", *host)
        texts["orchestration"].replace(f"@{old}-rw.datalake-storage", f"@{new}-rw.datalake-storage")
    for text in texts.values():
        text.write()
    return old, new, source


def reread_since(moment: str) -> str:
    """One day before the moment a catalog is recovered to, as INGEST_REREAD_SINCE takes it: UTC, without Z."""
    for form in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%MZ"):
        try:
            return f"{datetime.datetime.strptime(moment, form) - datetime.timedelta(days=1):%Y-%m-%dT%H:%M:%S}"
        except ValueError:
            pass
    return "<the moment recovered to, less one day>"


def main(argv: list[str]) -> int:
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%MZ")
    parser = argparse.ArgumentParser(description="Prepare the recovery of a database under a new name.")
    parser.add_argument("database", choices=("landing", "catalog"))
    parser.add_argument("--name", default="", help="of the new Cluster and its directory (default: the old one with -b, -c, ...)")
    parser.add_argument("--source", default="", help="the directory to recover from (default: the newest, which may be too new to have a base backup)")
    parser.add_argument("--until", default=now, help="when the old directory ends (default: now, %(default)s)")
    parser.add_argument("--why", default="the Cluster was lost")
    parser.add_argument("--target-time", default="", help="recover up to this moment only, as 2027-01-03T11:00:00Z: before a leak or a "
                        "wrong write (default: everything the change log has)")
    args = parser.parse_args(argv)
    if args.target_time:
        try:
            datetime.datetime.strptime(args.target_time, "%Y-%m-%dT%H:%M:%SZ")
        except ValueError:
            parser.error("--target-time: as 2027-01-03T11:00:00Z (UTC, with seconds)")
    if args.name and not re.fullmatch(r"[a-z][a-z0-9-]*[a-z0-9]", args.name):
        parser.error("--name: a-z, 0-9 and - only")
    try:
        old, new, source = recover(args.database, args.name, args.until, args.why, args.source, args.target_time)
    except Refused as exc:
        print(f"REFUSED, nothing was changed: {exc}", file=sys.stderr)
        return 1
    upto = f", up to {args.target_time}" if args.target_time else ""
    print(f"{args.database}: Cluster {new} from directory {source}{upto}, in place of {old}. Next:")
    print(f"  hack/db-backups.sh chain {source}: is its newest base backup usable, and up to when?")
    print("  git diff; make lint; then a pull request")
    if args.database == "landing":
        print(f"  the remote Secret `ingest-env`: PG_URL has to say {new}-rw instead of {old}-rw")
    print(f"  after the merge: hack/db-backups.sh verify {args.database}")
    if args.database == "catalog":  # the ingest's position is in the lake's bucket and does not go back with the tables
        print("  then the tables get back what was loaded since that moment (bootstrap-cyfronet.md, 8.6): tell whoever keeps")
        print("  the pipeline, and run one nightly by hand:")
        print(f"    hack/try-ingest.sh -e INGEST_REREAD_SINCE={reread_since(args.target_time or args.until)} run-nightly")
        print(f"    hack/try-ingest.sh -e INGEST_REREAD_SINCE={reread_since(args.target_time or args.until)} run-texts")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
