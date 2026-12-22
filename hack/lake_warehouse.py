#!/usr/bin/env python3
"""Create, check and re-key the Lakekeeper warehouse on an S3 that has no STS.

Run through `hack/lake-warehouse.sh`, which starts this file in a short-lived
pod; the runbook is docs/runbooks/bootstrap-cyfronet.md. Commands:

  ensure       bootstrap Lakekeeper and create the warehouse. When it exists,
               bring its settings to what Git says; refuse only if the bucket or
               the key prefix differ, which can never be changed.
  rotate-keys  replace the S3 key Lakekeeper stores. Lakekeeper tries the new
               key first (write, read, delete) and keeps the old one if that
               fails, so a wrong or read-only key cannot break the warehouse.
  verify       write, read and delete a small Iceberg table the way the ingest
               does, and see that Lakekeeper really removes its files. With
               TRINO_URI set, also read it through Trino's `lake` catalog and
               check whether Trino's key can write.

Three different S3 clients take part, and one of them working says nothing about
the others: `ensure` and `rotate-keys` use Lakekeeper's (Rust), `verify` adds
pyiceberg's (botocore, as in the ingest) and with TRINO_URI Trino's (Java).

Static keys: `sts-enabled` and `remote-signing-enabled` are both off. The second
one has to be said: its default is on, and Lakekeeper then hands every client a
request signer that replaces the client's own keys.

Settings come from environment variables. The keys are read from two FILES in
LAKE_KEYS_DIR (a mounted Secret), so they are in no command line and no
environment. Everything this process prints, libraries included, passes through
`Keys.hide`.

`ensure` and `rotate-keys` need only the standard library; `verify` uses
pyiceberg, which the ingest image has.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping

# Lakekeeper runs without authentication but wants a bearer token to be there.
AUTH = {"Authorization": "Bearer dummy"}
# Fixed when the warehouse is created: Lakekeeper refuses to change them.
IMMUTABLE = ("bucket", "key-prefix")


class Failure(Exception):
    """An expected failure: printed as one line, without a traceback."""


@dataclass(frozen=True)
class Keys:
    access_key_id: str
    # repr=False: a key must not reach a log through a printed object.
    secret_access_key: str = field(repr=False)

    @classmethod
    def read(cls, directory: str) -> "Keys":
        values = []
        for name in ("access-key-id", "secret-access-key"):
            path = Path(directory) / name
            try:
                value = path.read_text()
            except OSError as exc:
                raise Failure(f"cannot read {path}: {exc.strerror}") from None
            if not value.strip():
                raise Failure(f"{name} is empty")
            if value != value.strip():
                # Not repaired here: Trino and Barman get the same Secret as it is.
                raise Failure(f"{name} has a space or newline around it; store it again with hack/s3-key.sh")
            values.append(value)
        return cls(*values)

    def hide(self, text: str) -> str:
        for value in (self.secret_access_key, self.access_key_id):
            for form in (value, json.dumps(value)[1:-1], urllib.parse.quote(value, safe=""), urllib.parse.quote(value)):
                text = text.replace(form, "<hidden>")
        return text


class HidingStream(io.TextIOBase):
    """Stands in for stdout and stderr: hides the keys, a whole line at a time so
    that a key cannot slip through in two halves."""

    def __init__(self, stream, hide: Callable[[str], str]):
        self.stream, self.hide, self.pending = stream, hide, ""

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        *lines, self.pending = (self.pending + text).split("\n")
        for line in lines:
            self.stream.write(self.hide(line) + "\n")
        self.stream.flush()
        return len(text)

    def finish(self) -> None:
        self.stream.write(self.hide(self.pending))
        self.stream.flush()
        self.pending = ""


@dataclass(frozen=True)
class Settings:
    lakekeeper_uri: str
    endpoint: str
    region: str
    bucket: str
    key_prefix: str
    warehouse: str
    keys: Keys
    legacy_md5: bool = False
    soft_delete_days: int = 30
    trino_uri: str = ""
    trino_read_only: bool = False
    wait_seconds: int = 120

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Settings":
        def need(name: str) -> str:
            value = env.get(name, "").strip()
            if not value:
                raise Failure(f"{name} is not set")
            return value

        return cls(
            lakekeeper_uri=need("LAKEKEEPER_URI").rstrip("/"),
            endpoint=need("LAKE_ENDPOINT").rstrip("/"),
            region=need("LAKE_REGION"),
            bucket=need("LAKE_BUCKET"),
            key_prefix=need("LAKE_KEY_PREFIX").strip("/"),
            warehouse=need("LAKE_WAREHOUSE"),
            keys=Keys.read(need("LAKE_KEYS_DIR")),
            legacy_md5=env.get("LAKE_LEGACY_MD5", "") == "true",
            soft_delete_days=int(need("LAKE_SOFT_DELETE_DAYS")),
            trino_uri=env.get("TRINO_URI", "").rstrip("/"),
            trino_read_only=env.get("TRINO_READ_ONLY", "") == "true",
            wait_seconds=int(env.get("WAIT_SECONDS", "120")),
        )

    @property
    def location(self) -> str:
        return f"s3://{self.bucket}/{self.key_prefix}"

    def storage_profile(self) -> dict[str, Any]:
        return {
            "type": "s3",
            "bucket": self.bucket,
            "key-prefix": self.key_prefix,
            "endpoint": self.endpoint,
            "region": self.region,
            "path-style-access": True,
            "flavor": "s3-compat",
            "sts-enabled": False,
            "remote-signing-enabled": False,
            "legacy-md5-behavior": self.legacy_md5,
        }

    def delete_profile(self) -> dict[str, Any]:
        """A dropped table stays, hidden, for this long: it can be brought back,
        and a catalog database restored to before the drop still finds its files."""
        return {"type": "soft", "expiration-seconds": self.soft_delete_days * 86400}

    def storage_credential(self) -> dict[str, str]:
        return {
            "type": "s3",
            "credential-type": "access-key",
            "access-key-id": self.keys.access_key_id,
            "secret-access-key": self.keys.secret_access_key,
        }


def request(method: str, url: str, body: Any = None, headers: Mapping[str, str] = {}) -> tuple[int, Any]:
    """One HTTP call: (status, parsed JSON). Status 0 means no connection."""
    data = None if body is None else body.encode() if isinstance(body, str) else json.dumps(body).encode()
    req = urllib.request.Request(
        url, data=data, method=method, headers={"Content-Type": "application/json", **AUTH, **headers}
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            status, raw = resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        status, raw = exc.code, exc.read()
    except OSError as exc:
        return 0, str(exc)
    try:
        return status, json.loads(raw) if raw else None
    except ValueError:
        return status, raw.decode(errors="replace")


class Warehouse:
    def __init__(self, settings: Settings, say: Callable[[str], None], http=request, sleep=time.sleep):
        self.s = settings
        self.say = say
        self.http = http
        self.sleep = sleep

    def _management(self, method: str, path: str, body: Any = None, expect: tuple[int, ...] = (200,)) -> Any:
        status, answer = self.http(method, f"{self.s.lakekeeper_uri}/management/v1{path}", body)
        if status not in expect:
            raise Failure(f"Lakekeeper {method} {path} answered {status}: {json.dumps(answer)}")
        return answer

    def wait(self) -> dict:
        url, deadline = f"{self.s.lakekeeper_uri}/management/v1/info", self.s.wait_seconds
        while True:
            status, info = self.http("GET", url)
            if status == 200:
                return info
            if deadline <= 0:
                raise Failure(f"no answer from {url} after {self.s.wait_seconds}s (last: {status} {info})")
            self.sleep(5)
            deadline -= 5

    def find(self) -> dict | None:
        found = [w for w in self._management("GET", "/warehouse")["warehouses"] if w["name"] == self.s.warehouse]
        return found[0] if found else None

    def differences(self, warehouse: dict) -> dict[str, str]:
        """{setting: "is ..., configured ..."} between Lakekeeper and Git."""
        live = warehouse["storage-profile"]
        live = {
            **live,
            # Lakekeeper stores the endpoint with a trailing slash, and answers
            # null for a setting that was never made.
            "endpoint": str(live.get("endpoint") or "").rstrip("/"),
            "legacy-md5-behavior": bool(live.get("legacy-md5-behavior")),
            "delete-profile": warehouse["delete-profile"],
        }
        wanted = {**self.s.storage_profile(), "delete-profile": self.s.delete_profile()}
        return {
            name: f"{name} is {live.get(name)!r}, configured {value!r}"
            for name, value in wanted.items()
            if live.get(name) != value
        }

    def refuse_if_not_ours(self, warehouse: dict, differences: dict[str, str]) -> None:
        fixed = [differences[name] for name in IMMUTABLE if name in differences]
        if fixed:
            raise Failure(
                f"warehouse {self.s.warehouse!r} is somewhere else, which can never be changed; "
                "nothing was done: " + "; ".join(fixed)
            )
        if warehouse["status"] != "active":
            raise Failure(f"warehouse {self.s.warehouse!r} is {warehouse['status']}")

    def existing(self) -> dict:
        warehouse = self.find()
        if warehouse is None:
            raise Failure(f"warehouse {self.s.warehouse!r} does not exist: run `ensure` first")
        differences = self.differences(warehouse)
        self.refuse_if_not_ours(warehouse, differences)
        if differences:
            raise Failure("Lakekeeper and Git differ, run `ensure` first: " + "; ".join(differences.values()))
        return warehouse

    def ensure(self) -> None:
        info = self.wait()
        if info["bootstrapped"]:
            self.say(f"Lakekeeper {info['lakekeeper-version']} was already bootstrapped")
        else:
            self._management("POST", "/bootstrap", {"accept-terms-of-use": True}, expect=(204,))
            self.say(f"Lakekeeper {info['lakekeeper-version']} bootstrapped")
        warehouse = self.find()
        if warehouse is not None:
            self.update(warehouse)
            return
        # Lakekeeper writes, reads and deletes a test object before it answers:
        # a 201 also proves the endpoint, the bucket and the key.
        self._management(
            "POST",
            "/warehouse",
            {
                "warehouse-name": self.s.warehouse,
                "storage-profile": self.s.storage_profile(),
                "storage-credential": self.s.storage_credential(),
                "delete-profile": self.s.delete_profile(),
            },
            expect=(201,),
        )
        self.say(f"warehouse {self.s.warehouse!r} created at {self.s.location}")

    def update(self, warehouse: dict) -> None:
        differences = self.differences(warehouse)
        self.refuse_if_not_ours(warehouse, differences)
        if not differences:
            self.say(f"warehouse {self.s.warehouse!r} already exists as configured, unchanged ({self.s.location})")
            return
        if set(differences) - {"delete-profile"}:
            # Tried by Lakekeeper before it is accepted, like a new warehouse. The
            # key has to be sent along: without one it would be removed.
            self._management(
                "POST",
                f"/warehouse/{warehouse['id']}/storage",
                {"storage-profile": self.s.storage_profile(), "storage-credential": self.s.storage_credential()},
            )
        if "delete-profile" in differences:
            self._management(
                "POST", f"/warehouse/{warehouse['id']}/delete-profile", {"delete-profile": self.s.delete_profile()}
            )
        self.existing()  # what was accepted is also what is stored
        for difference in differences.values():
            self.say(f"changed: {difference}")

    def rotate_keys(self) -> None:
        self.wait()
        warehouse = self.existing()
        self._management(
            "POST",
            f"/warehouse/{warehouse['id']}/storage-credential",
            {"new-storage-credential": self.s.storage_credential()},
        )
        self.say(f"warehouse {self.s.warehouse!r} now uses the key in LAKE_KEYS_DIR")

    # -- verify --------------------------------------------------------------

    def verify(self) -> None:
        self.wait()
        self.existing()
        self.say("warehouse exists as configured: no STS, no remote signing, static keys")
        namespace, table = f"smoke_{uuid.uuid4().hex[:12]}", "t"
        problem = None
        try:
            location = ""
            catalog = self.pyiceberg_catalog()
            catalog.create_namespace(namespace)
            location = self.write_and_read(catalog, namespace, table)
            self.check_table_config(namespace, table)
            if self.s.trino_uri:
                self.check_trino(namespace, table)
        except Exception as exc:  # noqa: BLE001 - raised again below
            problem = exc
        # Also after a failure, but then only reported: what went wrong first is
        # what the caller has to see.
        try:
            self.clean_up(namespace, location)
        except Exception as exc:  # noqa: BLE001
            if problem is None:
                raise
            self.say(f"in addition, the test namespace {namespace} was not removed: {exc}")
        if problem is not None:
            raise problem

    def clean_up(self, namespace: str, location: str) -> None:
        # `force` skips the days a dropped table is normally kept.
        url = f"{self.catalog_url()}/namespaces/{namespace}?recursive=true&force=true&purge=true"
        status, answer = self.http("DELETE", url)
        if status not in (204, 404):
            raise Failure(f"DELETE {url} answered {status}: {json.dumps(answer)}")
        if not location:
            return
        # Lakekeeper answers at once and deletes the files in the background, many
        # with one request. This is the first time that kind of request is made.
        for _ in range(18):
            left = self.files_at(location)
            if not left:
                self.say("test table removed, Lakekeeper has deleted its files")
                return
            self.sleep(5)
        raise Failure(
            f"Lakekeeper has not deleted {left} files at {location} within 90 s. The reason is in its log. "
            "If it is about Content-MD5 or a checksum: set global.lake.legacyMd5 to true, then `ensure` and `verify` again"
        )

    def pyiceberg_catalog(self):
        from pyiceberg.catalog import load_catalog

        # The same properties as `iceberg_catalog_properties` in
        # ingest/src/alice_ingest/pipeline.py: this is the ingest's write path.
        return load_catalog(
            self.s.warehouse,
            **{
                "type": "rest",
                "uri": f"{self.s.lakekeeper_uri}/catalog",
                "warehouse": self.s.warehouse,
                "header.X-Iceberg-Access-Delegation": "vended-credentials",
                "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
                "s3.endpoint": self.s.endpoint,
                "s3.region": self.s.region,
                "s3.access-key-id": self.s.keys.access_key_id,
                "s3.secret-access-key": self.s.keys.secret_access_key,
                # Nothing about path-style: with an endpoint of one's own it is what
                # pyiceberg 0.11.1 does. Do not add `s3.force-virtual-addressing:
                # "false"`, any value of it switches path-style OFF.
            },
        )

    def files_at(self, location: str) -> int:
        """How many objects are under a table's location. Asks S3 for the plain
        list: s3fs would also count a directory entry, which some servers keep."""
        from botocore.session import get_session

        s3 = get_session().create_client(
            "s3",
            endpoint_url=self.s.endpoint,
            region_name=self.s.region,
            aws_access_key_id=self.s.keys.access_key_id,
            aws_secret_access_key=self.s.keys.secret_access_key,
        )
        prefix = location.removeprefix(f"s3://{self.s.bucket}/") + "/"
        return s3.list_objects_v2(Bucket=self.s.bucket, Prefix=prefix)["KeyCount"]

    def write_and_read(self, catalog, namespace: str, table: str) -> str:
        import pyarrow as pa

        first = pa.table({"id": pa.array([1, 2], pa.int64()), "name": ["a", "b"]})
        second = pa.table({"id": pa.array([3], pa.int64()), "name": ["c"]})
        iceberg = catalog.create_table(f"{namespace}.{table}", schema=first.schema)
        iceberg.append(first)
        iceberg.append(second)
        rows = catalog.load_table(f"{namespace}.{table}").scan().to_arrow().sort_by("id").to_pylist()
        if rows != first.to_pylist() + second.to_pylist():
            raise Failure(f"read back other rows than were written: {rows}")
        if not iceberg.location().startswith(self.s.location + "/"):
            raise Failure(f"table is at {iceberg.location()}, outside {self.s.location}")
        self.say(f"pyiceberg wrote and read {len(rows)} rows at {iceberg.location()}")
        return iceberg.location()

    def catalog_url(self) -> str:
        base = f"{self.s.lakekeeper_uri}/catalog/v1"
        status, config = self.http("GET", f"{base}/config?warehouse={self.s.warehouse}")
        if status != 200:
            raise Failure(f"catalog config answered {status}: {config}")
        return f"{base}/{ {**config.get('defaults', {}), **config.get('overrides', {})}['prefix'] }"

    def check_table_config(self, namespace: str, table: str) -> None:
        """Lakekeeper must hand out neither a signer nor credentials: either one
        silently replaces the client's own keys."""
        base = self.catalog_url()
        for wanted in ("vended-credentials", "remote-signing"):
            status, loaded = self.http(
                "GET",
                f"{base}/namespaces/{namespace}/tables/{table}",
                headers={"X-Iceberg-Access-Delegation": wanted},
            )
            if status != 200:
                raise Failure(f"loading the test table answered {status}: {loaded}")
            # `storage-credentials` is always there; without STS it only repeats
            # the endpoint and region.
            answers = [loaded.get("config") or {}, *(c["config"] for c in loaded.get("storage-credentials") or [])]
            given = sorted({k for a in answers for k in a if any(w in k for w in ("sign", "secret", "token"))})
            if given:
                raise Failure(f"a client asking for {wanted} was handed {', '.join(given)}")
        self.say("Lakekeeper hands out no signer and no credentials")

    def trino(self, sql: str) -> list[list]:
        """Run one statement; raise TrinoError with Trino's message."""
        status, page = self.http("POST", f"{self.s.trino_uri}/v1/statement", sql, {"X-Trino-User": "lake-verify"})
        rows: list[list] = []
        while True:
            if status != 200:
                raise Failure(f"Trino answered {status}: {page}")
            if "error" in page:
                raise TrinoError(page["error"].get("message", str(page["error"])))
            rows += page.get("data") or []
            if "nextUri" not in page:
                return rows
            self.sleep(0.2)
            status, page = self.http("GET", page["nextUri"])

    def check_trino(self, namespace: str, table: str) -> None:
        name = f"lake.{namespace}.{table}"
        try:
            rows = self.trino(f"SELECT id, name FROM {name} ORDER BY id")
        except TrinoError as exc:
            raise Failure(f"Trino cannot read the table pyiceberg wrote: {exc}") from None
        if rows != [[1, "a"], [2, "b"], [3, "c"]]:
            raise Failure(f"Trino read other rows than were written: {rows}")
        self.say("Trino reads the table through its `lake` catalog")
        try:
            self.trino(f"INSERT INTO {name} VALUES (4, 'd')")
            can_write = True
        except TrinoError as exc:
            can_write, why = False, str(exc)
        if can_write and self.s.trino_read_only:
            raise Failure("Trino can WRITE although global.lake.readOnlyKey is true: it does not have the read-only key")
        if not can_write and not self.s.trino_read_only:
            raise Failure(f"Trino cannot write with the read-write key: {why}")
        self.say(f"Trino's key {'can' if can_write else 'cannot'} write, as configured")


class TrinoError(Exception):
    pass


COMMANDS = {"ensure": Warehouse.ensure, "rotate-keys": Warehouse.rotate_keys, "verify": Warehouse.verify}


def main(argv: list[str], env: Mapping[str, str]) -> int:
    if len(argv) != 1 or argv[0] not in COMMANDS:
        print(f"usage: lake_warehouse.py {{{','.join(COMMANDS)}}}", file=sys.stderr)
        return 2
    try:
        settings = Settings.from_env(env)
    except Failure as exc:  # names what is missing, has seen no key
        print(f"FAIL: {exc}", file=sys.stderr)
        return 1
    out, err = HidingStream(sys.stdout, settings.keys.hide), HidingStream(sys.stderr, settings.keys.hide)
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try:
            COMMANDS[argv[0]](Warehouse(settings, print))
            print(f"lake_warehouse {argv[0]}: OK")
            code = 0
        except Failure as exc:
            print(f"FAIL: {exc}", file=sys.stderr)
            code = 1
        except Exception as exc:  # noqa: BLE001 - one line; a traceback helps nobody here
            print(f"FAIL: {type(exc).__name__}: {exc}", file=sys.stderr)
            code = 1
    out.finish()
    err.finish()
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
