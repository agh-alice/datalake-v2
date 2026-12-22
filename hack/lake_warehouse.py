#!/usr/bin/env python3
"""Create, check and re-key the Lakekeeper warehouse on an S3 that has no STS.

Run through `hack/lake-warehouse.sh`, which starts this file in a short-lived
pod; the runbook is docs/runbooks/bootstrap-cyfronet.md. Commands:

  ensure       bootstrap Lakekeeper and create the warehouse. Changes nothing
               when the warehouse exists as configured, refuses when it exists
               with other settings.
  rotate-keys  replace the S3 key Lakekeeper stores. Lakekeeper tries the new
               key first (write, read, delete) and keeps the old one if that
               fails, so a wrong or read-only key cannot break the warehouse.
  verify       write, read and delete a small Iceberg table the way the ingest
               does. With TRINO_URI set, also read it through Trino's `lake`
               catalog and check whether Trino's key can write.

Static keys: `sts-enabled` and `remote-signing-enabled` are both off. The second
one has to be said: its default is on, and Lakekeeper then hands every client a
request signer that replaces the client's own keys.

Settings come from environment variables. The keys are read from two FILES in
LAKE_KEYS_DIR (a mounted Secret), so they are in no command line, no environment
and no output: every line printed goes through `Keys.hide`.

`ensure` needs only the standard library; the other two use pyiceberg and boto,
which the ingest image has.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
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
                value = path.read_text().strip()
            except OSError as exc:
                raise Failure(f"cannot read {path}: {exc.strerror}") from None
            if not value:
                raise Failure(f"{path} is empty")
            values.append(value)
        return cls(*values)

    def hide(self, text: str) -> str:
        for value in (self.secret_access_key, self.access_key_id):
            for form in (value, json.dumps(value)[1:-1]):
                text = text.replace(form, "<hidden>")
        return text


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

    def differences(self, warehouse: dict) -> list[str]:
        live = warehouse["storage-profile"]
        wanted = self.s.storage_profile()
        live = {
            **live,
            # Lakekeeper stores the endpoint with a trailing slash, and answers
            # null for a setting that was never made.
            "endpoint": str(live.get("endpoint") or "").rstrip("/"),
            "legacy-md5-behavior": bool(live.get("legacy-md5-behavior")),
        }
        return [
            f"{name} is {live.get(name)!r}, configured {value!r}"
            for name, value in wanted.items()
            if live.get(name) != value
        ]

    def existing(self) -> dict:
        warehouse = self.find()
        if warehouse is None:
            raise Failure(f"warehouse {self.s.warehouse!r} does not exist: run `ensure` first")
        self.check_settings(warehouse)
        return warehouse

    def check_settings(self, warehouse: dict) -> None:
        differences = self.differences(warehouse)
        if differences:
            fixed = [d for d in differences if d.split(" ", 1)[0] in IMMUTABLE]
            hint = " (bucket and key-prefix can never be changed)" if fixed else ""
            raise Failure(
                f"warehouse {self.s.warehouse!r} exists with other settings{hint}, nothing was changed: "
                + "; ".join(differences)
            )
        if warehouse["status"] != "active":
            raise Failure(f"warehouse {self.s.warehouse!r} is {warehouse['status']}")

    def ensure(self) -> None:
        info = self.wait()
        if info["bootstrapped"]:
            self.say(f"Lakekeeper {info['lakekeeper-version']} was already bootstrapped")
        else:
            self._management("POST", "/bootstrap", {"accept-terms-of-use": True}, expect=(204,))
            self.say(f"Lakekeeper {info['lakekeeper-version']} bootstrapped")
        warehouse = self.find()
        if warehouse is not None:
            self.check_settings(warehouse)
            self.say(f"warehouse {self.s.warehouse!r} already exists as configured, unchanged ({self.s.location})")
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
                "delete-profile": {"type": "hard"},
            },
            expect=(201,),
        )
        self.say(f"warehouse {self.s.warehouse!r} created at {self.s.location}")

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
        catalog = self.pyiceberg_catalog()
        catalog.create_namespace(namespace)
        try:
            self.write_and_read(catalog, namespace, table)
            self.check_table_config(namespace, table)
            if self.s.trino_uri:
                self.check_trino(namespace, table)
        finally:
            # Also after a failure: the next run must not find leftovers.
            for name in catalog.list_tables(namespace):
                catalog.purge_table(name)
            catalog.drop_namespace(namespace)
        self.say("test table and namespace removed")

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
            },
        )

    def write_and_read(self, catalog, namespace: str, table: str) -> None:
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

    def check_table_config(self, namespace: str, table: str) -> None:
        """Lakekeeper must hand out neither a signer nor credentials: either one
        silently replaces the client's own keys."""
        base = f"{self.s.lakekeeper_uri}/catalog/v1"
        status, config = self.http("GET", f"{base}/config?warehouse={self.s.warehouse}")
        if status != 200:
            raise Failure(f"catalog config answered {status}: {config}")
        prefix = {**config.get("defaults", {}), **config.get("overrides", {})}["prefix"]
        for wanted in ("vended-credentials", "remote-signing"):
            status, loaded = self.http(
                "GET",
                f"{base}/{prefix}/namespaces/{namespace}/tables/{table}",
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
    hide = str
    try:
        settings = Settings.from_env(env)
        hide = settings.keys.hide
        COMMANDS[argv[0]](Warehouse(settings, lambda line: print(hide(line), flush=True)))
    except Failure as exc:
        print(hide(f"FAIL: {exc}"), file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - libraries' messages may quote a request
        print(hide(f"FAIL: {type(exc).__name__}: {exc}"), file=sys.stderr)
        return 1
    print(f"lake_warehouse {argv[0]}: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
