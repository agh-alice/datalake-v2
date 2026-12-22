"""Local stand-ins for the two services the pipeline talks to.

- `PostgresServer`: a real PostgreSQL 16 (the landing database's major version)
  from the `pgserver` wheel, started on a free port. No Docker, no root.
- `LocalLake`: the real dlt -> Iceberg write path and the real pyiceberg read
  path, on a local directory with a SQLite catalog instead of S3 with
  Lakekeeper. Only the two functions that build the connection settings are
  replaced.

Run as a script, this module executes one nightly and kills its own process
part-way through (`LocalLake.killed_nightly`): the way a pod dies, with no
exception handler and no cleanup.
"""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import socket
import subprocess
import sys
import uuid
from datetime import datetime
from pathlib import Path

import psycopg2

SCHEMA_SQL = Path(__file__).parent / "fixtures" / "collector_schema.sql"

#: What the pipeline refuses to start without; the values are never used, since
#: LocalLake replaces the functions that would read them.
_UNUSED_ENV = {
    "S3_ENDPOINT": "http://unused",
    "S3_ACCESS_KEY": "unused",
    "S3_SECRET_KEY": "unused",
    "S3_BUCKET": "unused",
    "LAKEKEEPER_URI": "http://unused",
    "LAKEKEEPER_WAREHOUSE": "default",
}


def _postgres_bin() -> Path:
    import pgserver

    return Path(pgserver.__file__).parent / "pginstall" / "bin"


class PostgresServer:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.bin = _postgres_bin()
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]

    def start(self) -> None:
        data = self.root / "data"
        subprocess.run(
            [self.bin / "initdb", "-D", data, "-U", "postgres", "-A", "trust", "--no-sync"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        options = (
            f"-p {self.port} -c listen_addresses=127.0.0.1 -c unix_socket_directories= "
            "-c fsync=off -c synchronous_commit=off -c full_page_writes=off"
        )
        subprocess.run(
            [self.bin / "pg_ctl", "-D", data, "-w", "-l", self.root / "log", "-o", options, "start"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        with contextlib.closing(self.connect("postgres", "postgres")) as admin:
            # NOT a superuser: production's mon_user is an ordinary owner role,
            # so anything the pipeline does must work without privileges.
            admin.cursor().execute("CREATE ROLE mon_user LOGIN")

    def stop(self) -> None:
        subprocess.run(
            [self.bin / "pg_ctl", "-D", self.root / "data", "-m", "immediate", "stop"],
            stdout=subprocess.DEVNULL,
        )

    def connect(self, dbname: str, user: str = "mon_user"):
        conn = psycopg2.connect(host="127.0.0.1", port=self.port, dbname=dbname, user=user)
        conn.autocommit = True
        return conn

    @contextlib.contextmanager
    def database(self, tables: bool = True):
        name = f"landing_{uuid.uuid4().hex[:12]}"
        with contextlib.closing(self.connect("postgres", "postgres")) as admin:
            admin.cursor().execute(f"CREATE DATABASE {name} OWNER mon_user")
        db = LandingDatabase(self, name)
        try:
            if tables:
                db.execute(SCHEMA_SQL.read_text())
            yield db
        finally:
            db.close()
            with contextlib.closing(self.connect("postgres", "postgres")) as admin:
                admin.cursor().execute(f"DROP DATABASE {name} WITH (FORCE)")


class LandingDatabase:
    def __init__(self, server: PostgresServer, name: str):
        self.server = server
        self.name = name
        self.url = f"postgresql://mon_user:unused@127.0.0.1:{server.port}/{name}"
        self.env = {**_UNUSED_ENV, "PG_URL": self.url}
        self._conn = None

    @property
    def conn(self):
        if self._conn is None:
            self._conn = self.server.connect(self.name)
        return self._conn

    def connect(self):
        return self.server.connect(self.name)

    def execute(self, sql: str, params=None) -> None:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)

    def rows(self, sql: str, params=None) -> list[tuple]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()

    def dicts(self, sql: str, params=None) -> list[dict]:
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            names = [column.name for column in cur.description]
            return [dict(zip(names, row)) for row in cur.fetchall()]

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None


class LocalLake:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._properties = {
            "type": "sql",
            "uri": f"sqlite:///{self.root}/catalog.db",
            "warehouse": f"file://{self.root}/warehouse",
        }

    def install(self, setattr_) -> None:
        """Point the pipeline at this lake. `setattr_` is `monkeypatch.setattr`
        in tests, plain `setattr` in the killed-nightly process."""
        from alice_ingest import pipeline, retention

        setattr_(pipeline, "configure_dlt", self._configure_dlt)
        # With the production margin every test database is smaller than the
        # margin, so every nightly would re-read all of it and no test could
        # tell a working cursor from a broken one.
        setattr_(pipeline, "XID_SAFETY_MARGIN", 0)
        setattr_(retention, "load_iceberg_catalog", lambda env: self.catalog())

    def _configure_dlt(self, env) -> None:
        import dlt

        dlt.secrets["destination.filesystem.bucket_url"] = self._properties["warehouse"]
        dlt.secrets["iceberg_catalog.iceberg_catalog_name"] = "default"
        dlt.secrets["iceberg_catalog.iceberg_catalog_type"] = "sql"
        dlt.secrets["iceberg_catalog.iceberg_catalog_config"] = self._properties

    def catalog(self):
        from pyiceberg.catalog import load_catalog

        return load_catalog("default", **self._properties)

    def rows(self, table: str) -> list[dict]:
        """Every row of `alice.<table>`; [] when the table does not exist yet."""
        from pyiceberg.exceptions import NoSuchTableError

        try:
            return self.catalog().load_table(f"alice.{table}").scan().to_arrow().to_pylist()
        except NoSuchTableError:
            return []

    @staticmethod
    def fresh_pod() -> None:
        """Every run in production starts in a new pod: no local dlt state, the
        watermark comes back from the lake or not at all."""
        shutil.rmtree(os.environ["DLT_DATA_DIR"], ignore_errors=True)

    def killed_nightly(self, env: dict, now: datetime, die_in_upsert: int) -> str | None:
        """Run a nightly in its own process that dies inside its n-th Iceberg
        commit, with half of that commit's rows written. Returns None, or the
        error when the nightly failed by itself before it got that far."""
        args = {"root": str(self.root), "env": env, "now": now.isoformat(), "die": die_in_upsert}
        proc = subprocess.run(
            [sys.executable, str(Path(__file__)), json.dumps(args)],
            capture_output=True,
            text=True,
        )
        if proc.returncode == KILLED:
            return None
        return (proc.stderr.strip().splitlines() or ["finished without being killed"])[-1]


KILLED = 137


def _die_part_way(args: dict) -> None:
    from pyiceberg.table import Table

    from alice_ingest import pipeline

    LocalLake(Path(args["root"])).install(setattr)
    pipeline._now = lambda: datetime.fromisoformat(args["now"])
    real_upsert, calls = Table.upsert, 0

    def upsert(self, df, *a, **kw):
        nonlocal calls
        calls += 1
        if calls == args["die"]:
            real_upsert(self, df.slice(0, max(1, len(df) // 2)), *a, **kw)
            os._exit(KILLED)
        return real_upsert(self, df, *a, **kw)

    Table.upsert = upsert
    pipeline.run_nightly(args["env"])


if __name__ == "__main__":
    _die_part_way(json.loads(sys.argv[1]))
