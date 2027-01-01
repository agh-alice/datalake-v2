#!/usr/bin/env python3
"""Shows, switches on and takes off Lakekeeper's protection of tables. Run it as hack/lake-protect.sh.

A protected table cannot be dropped: Lakekeeper answers 409 `ProtectedTabularDeletionWithoutForce`, to DROP TABLE and
to a register with `overwrite` (hack/lake-restore.sh table) alike.

It is a flag on the table in the catalog, not a lock on what is in it. DELETE, CREATE OR REPLACE TABLE, a rename and
every other commit go through, `force=true` goes past it (hack/reset-pipeline.sh deletes with it), and a table that
is made anew starts without it.
https://github.com/lakekeeper/lakekeeper/blob/v0.15.3/docs/docs/concepts.md#protection
All but the last was tried on 2027-01-01 on a table of its own (Lakekeeper 0.15.3, Trino 484).

From this machine through `kubectl port-forward`, not from a pod as hack/lake-warehouse.sh: no key of the S3 is
needed for this, and a pod would mount one.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from types import SimpleNamespace

import lake_warehouse
from s3_keys import Failure

NAMESPACE = "alice"
# Never to be wiped: from 6 January 2027 the lake has the only copy of old jobs.
KEPT = ("job_status_changes", "job_info", "mon_jdls_parsed", "trace")
FORWARD = ["kubectl", "-n", "datalake-storage", "port-forward", "service/lakekeeper", ":8181"]


@contextlib.contextmanager
def forwarded(seconds: float = 30):
    """A `kubectl port-forward` to Lakekeeper on a free local port that kubectl picks; gone afterwards."""
    # A file, not a pipe: kubectl writes a line for each connection, and a full pipe would stop it.
    with tempfile.TemporaryFile() as log:
        kubectl = subprocess.Popen(FORWARD, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + seconds
            while True:
                said = os.pread(log.fileno(), 4096, 0).decode(errors="replace")
                if found := re.search(r"^Forwarding from 127\.0\.0\.1:(\d+) ->", said, re.MULTILINE):
                    break
                if kubectl.poll() is not None or time.monotonic() > deadline:
                    raise Failure(f"no port-forward to Lakekeeper: {said.strip()[-500:]}")
                time.sleep(0.1)
            yield f"http://127.0.0.1:{found[1]}"
        finally:
            kubectl.terminate()
            try:
                kubectl.wait(5)
            except subprocess.TimeoutExpired:
                kubectl.kill()
                kubectl.wait()


def tables_of(warehouse: lake_warehouse.Warehouse, namespace: str) -> dict[str, tuple[str, bool]]:
    """{name: (id, protected)} of the namespace's tables, by name."""
    url = f"{warehouse.catalog_url()}/namespaces/{namespace}/tables?returnUuids=true&returnProtectionStatus=true"
    found, token = {}, None
    while True:
        status, page = warehouse.http("GET", url + (f"&pageToken={urllib.parse.quote(token, safe='')}" if token else ""))
        if status != 200:
            raise Failure(f"listing the tables of {namespace!r} answered {status}: {json.dumps(page)}")
        for one, table_id, protected in zip(page["identifiers"], page["table-uuids"], page["protection-status"], strict=True):
            found[one["name"]] = (table_id, protected)
        token = page.get("next-page-token")
        if not token:
            return dict(sorted(found.items()))


def show(namespace: str, tables: dict[str, tuple[str, bool]]) -> None:
    print(f"lake.{namespace}: {sum(protected for _, protected in tables.values())} of {len(tables)} tables protected")
    width = max(map(len, tables), default=0)
    for name, (_, protected) in tables.items():
        print(f"  {name:<{width}}  {'protected' if protected else '-'}")


def run(warehouse: lake_warehouse.Warehouse, namespace: str, names: list[str], protect: bool, yes: bool) -> int:
    """`names` to be protected, or with `protect` False to lose it. Without `yes` only what is there is shown."""
    tables = tables_of(warehouse, namespace)
    # All of them are looked up before the first one is changed.
    if missing := [name for name in names if name not in tables]:
        show(namespace, tables)
        raise Failure(f"no table {', '.join(missing)} in {namespace}: nothing was changed")
    if not yes:
        show(namespace, tables)
        if not names:
            return 0
        what = "protect" if protect else "take the protection off"
        print(f"Nothing was changed. With --yes this would {what}: {', '.join(names)}")
        return 1
    found = warehouse.find()
    if found is None:
        raise Failure(f"there is no warehouse {warehouse.s.warehouse!r}")
    for name in names:
        table_id, protected = tables[name]
        if protected == protect:
            print(f"{name}: {'was protected already' if protect else 'was not protected'}")
            continue
        path = f"/warehouse/{found['id']}/table/{table_id}/protection"
        warehouse._management("POST", path, {"protected": protect})
        print(f"{name}: {'now protected' if protect else 'protection taken off'}")
    tables = tables_of(warehouse, namespace)
    show(namespace, tables)
    if wrong := [name for name in names if name not in tables or tables[name][1] != protect]:
        raise Failure(f"read back otherwise than set: {', '.join(wrong)}")
    return 0


def asked_for(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(
        prog="hack/lake-protect.sh", allow_abbrev=False,
        description="Which tables of the lake are protected against being dropped, and switching that on and off.",
    )  # fmt: skip
    parser.add_argument("tables", nargs="*", help=f"to be protected; with --yes and none named: {', '.join(KEPT)}")
    parser.add_argument("--namespace", default=NAMESPACE, help="default: %(default)s")
    parser.add_argument("--off", metavar="TABLE", action="append", help="take the protection off this one table")
    parser.add_argument("--yes", action="store_true", help="change it; without this nothing is changed")
    args = parser.parse_intermixed_args(argv)
    names = args.tables
    if args.off is not None:
        if len(args.off) > 1 or args.tables:
            parser.error("--off takes one table, and no other is named beside it")
        names = args.off
    elif args.yes and not names:
        if args.namespace != NAMESPACE:
            parser.error(f"name the tables: only in {NAMESPACE} is it known which are meant without names")
        names = list(KEPT)
    for word in (args.namespace, *names):
        if not re.fullmatch(r"[A-Za-z0-9_]+", word):  # it goes into an address
            parser.error(f"not a name: {word!r}. A table without its namespace, like job_info")
    return args, list(dict.fromkeys(names))


def stopped(number, _frame) -> None:
    sys.exit(128 + number)  # unwinds: the port-forward is closed


def main(argv: list[str]) -> int:
    args, names = asked_for(argv)
    for number in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, stopped)
    # No proxy of the environment between this and 127.0.0.1.
    urllib.request.install_opener(urllib.request.build_opener(urllib.request.ProxyHandler({})))
    try:
        with forwarded() as uri:
            settings = SimpleNamespace(lakekeeper_uri=uri, warehouse=os.environ["LAKE_WAREHOUSE"])
            warehouse = lake_warehouse.Warehouse(settings, print)
            return run(warehouse, args.namespace, names, args.off is None, args.yes)
    except Failure as exc:
        sys.stdout.flush()
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
