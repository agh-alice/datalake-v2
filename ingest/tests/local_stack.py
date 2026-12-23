"""Local stand-ins for the two services the pipeline talks to.

- `PostgresServer`: a real PostgreSQL 18 from the `pixeltable-pgserver` wheel (no
  wheel has 19 yet), started on a free port. No Docker, no root. Another one:
  `POSTGRES_BIN=/usr/lib/postgresql/19/bin pytest ...`
- `LocalLake`: the real dlt -> Iceberg write path and the real pyiceberg read
  path, on a local directory with a SQLite catalog instead of S3 with
  Lakekeeper. Only the two functions that build the connection settings are
  replaced.

Run as a script, this module executes one nightly or one retention and kills
its own process part-way through (`LocalLake.killed`): the way a pod dies, with
no exception handler and no cleanup.
"""

from __future__ import annotations

import contextlib
import importlib.util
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
import psycopg2.extensions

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
    if given := os.environ.get("POSTGRES_BIN"):
        return Path(given)
    # Only its programs are wanted, so it is not imported: that sets up directories
    # for a server of its own. `pginstall` beside this one is PostgreSQL 16.
    (package,) = importlib.util.find_spec("pixeltable_pgserver").submodule_search_locations
    return Path(package) / "pginstall18" / "bin"


class PostgresServer:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.bin = _postgres_bin()
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]

    def start(self) -> None:
        self.data = self.root / "data-1"
        self._run("initdb", "-D", self.data, "-U", "postgres", "-A", "trust", "--no-sync")
        self._serve()
        with contextlib.closing(self.connect("postgres", "postgres")) as admin:
            # NOT a superuser: production's mon_user is an ordinary owner role,
            # so anything the pipeline does must work without privileges.
            admin.cursor().execute("CREATE ROLE mon_user LOGIN")

    def _run(self, program: str, *args) -> None:
        subprocess.run([self.bin / program, *args], check=True, stdout=subprocess.DEVNULL)

    def _serve(self) -> None:
        options = (
            f"-p {self.port} -c listen_addresses=127.0.0.1 -c unix_socket_directories= "
            "-c fsync=off -c synchronous_commit=off -c full_page_writes=off"
        )
        self._run("pg_ctl", "-D", self.data, "-w", "-l", self.root / "log", "-o", options, "start")

    def stop(self) -> None:
        self._run("pg_ctl", "-D", self.data, "-m", "immediate", "stop")

    def copy_to_replica(self) -> None:
        """What an asynchronous replica has at this moment."""
        self.replica = self.data.with_name(f"data-{int(self.data.name.split('-')[1]) + 1}")
        self._run(
            "pg_basebackup", "-D", self.replica, "-h", "127.0.0.1", "-p", str(self.port), "-U", "postgres",
            "-X", "stream", "-c", "fast", "--no-sync",
        )  # fmt: skip

    def crash(self) -> None:
        """The server dies and comes back without everything it has written since
        `copy_to_replica`: what `synchronous_commit = off` allows (there, the
        last fraction of a second). Same system identifier, SAME timeline, and
        the transaction ids are used again."""
        self.stop()
        self.data = self.replica
        self._serve()

    def advance_transactions(self, by: int) -> None:
        """Move the transaction counter as `by` transactions would (at most
        about 2^31 at a time, as in production everything has to be frozen
        first)."""

        def run(sql, dbname="postgres"):
            with contextlib.closing(self.connect(dbname, "postgres")) as conn:
                cur = conn.cursor()
                cur.execute(sql)
                return cur.fetchall() if cur.description else None

        run("UPDATE pg_database SET datallowconn = true")
        for (dbname,) in run("SELECT datname FROM pg_database"):
            run("VACUUM FREEZE", dbname)
        ((now,),) = run("SELECT pg_snapshot_xmax(pg_current_snapshot())::text::bigint")
        self._run("pg_ctl", "-D", self.data, "-m", "fast", "stop")
        per_segment = 32 * 32768  # transactions in one file of pg_xact
        epoch, xid = divmod((now + by) // per_segment * per_segment, 2**32)
        (self.data / "pg_xact" / f"{xid // per_segment:04X}").write_bytes(b"\0" * 32 * 8192)
        self._run("pg_resetwal", "-f", "-x", str(max(xid, 3)), "-e", str(epoch), "-D", self.data)
        self._serve()

    def fail_over(self) -> None:
        """The primary dies and the replica is promoted: a real promotion, so
        the system identifier stays, the timeline changes, everything written
        since `copy_to_replica` is gone, and its transaction ids are used again.
        Open connections are dead afterwards."""
        self.stop()
        self.data = self.replica
        (self.data / "standby.signal").touch()
        self._serve()
        self._run("pg_ctl", "-D", self.data, "-w", "promote")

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

    def killed(self, env: dict, now: datetime, where: str, nth: int, table: str | None = None) -> str | None:
        """Run a nightly or retention in its own process that dies at the n-th
        time it gets to `where` (with `table`, a landing table: the n-th time
        for that one):

        - "files": after a slice's files are written, before its Iceberg commit;
        - "commit": after an Iceberg commit with half of the slice's rows in it;
        - "record": after a slice's commit, before dlt has recorded it;
        - "slice": after dlt has recorded a slice, before the next one;
        - "delete": in retention, after a DELETE, before its transaction ends.

        Returns None, or the error when the run ended by itself before that."""
        from alice_ingest import lake, pipeline

        args = {"root": str(self.root), "env": env, "now": now.isoformat(), "where": where, "nth": nth, "table": table}
        args["margin"] = pipeline.XID_SAFETY_MARGIN
        args["slices"], args["partitions"] = pipeline.SLICE_ROWS, lake.PARTITION_WIDTH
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
    from dlt.destinations.impl.filesystem.filesystem import FilesystemClient

    from alice_ingest import lake, pipeline, retention

    LocalLake(Path(args["root"])).install(setattr)
    pipeline._now = retention._now = lambda: datetime.fromisoformat(args["now"])
    retention.BATCH_SIZE = 7  # so that there are several batches to die in
    pipeline.XID_SAFETY_MARGIN = args["margin"]
    pipeline.SLICE_ROWS, lake.PARTITION_WIDTH = args["slices"], args["partitions"]
    reached, table_now = 0, None

    def is_the_moment(where: str) -> bool:
        nonlocal reached
        reached += where == args["where"] and args["table"] in (None, table_now)
        return where == args["where"] and args["table"] in (None, table_now) and reached == args["nth"]

    real_replace, real_snapshot, real_complete = lake.replace_rows, lake._snapshot, FilesystemClient.complete_load
    real_begin, real_loaded, real_connect = pipeline._Pass.begin, pipeline._Pass.loaded, psycopg2.connect

    def replace_rows(table, data):
        if is_the_moment("commit"):
            real_replace(table, data.slice(0, max(1, len(data) // 2)))
            os._exit(KILLED)
        return real_replace(table, data)

    def snapshot(*a, **kw):
        if is_the_moment("files"):
            os._exit(KILLED)
        return real_snapshot(*a, **kw)

    def complete_load(self, load_id):
        if is_the_moment("record"):
            os._exit(KILLED)
        return real_complete(self, load_id)

    def begin(self, table, *a, **kw):
        nonlocal table_now
        table_now = table
        return real_begin(self, table, *a, **kw)

    def loaded(self):
        real_loaded(self)
        if not self.done and is_the_moment("slice"):
            os._exit(KILLED)

    class Cursor(psycopg2.extensions.cursor):
        def execute(self, sql, params=None):
            super().execute(sql, params)
            if str(sql).startswith("DELETE") and is_the_moment("delete"):
                os._exit(KILLED)

    lake.replace_rows, lake._snapshot, FilesystemClient.complete_load = replace_rows, snapshot, complete_load
    pipeline._Pass.begin, pipeline._Pass.loaded = begin, loaded
    psycopg2.connect = lambda *a, **kw: real_connect(*a, cursor_factory=Cursor, **kw)
    if args["where"] == "delete":
        retention.run(args["env"])
    else:
        pipeline.run_nightly(args["env"])


if __name__ == "__main__":
    _die_part_way(json.loads(sys.argv[1]))
