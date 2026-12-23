"""What the tests run: the collector image's own Java and libraries, a stub of CERN's server, and a real PostgreSQL.

COLLECTOR_ROOT is a directory with the image's file system in it (README.md). Everything is on 127.0.0.1.
"""

from __future__ import annotations

import collections
import contextlib
import os
import queue
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
sys.path.insert(0, str(REPO / "ingest" / "tests"))
from local_stack import PostgresServer  # noqa: E402, F401

INDEXES = REPO / "envs/prod/orchestration/files/job-details-indexes.sql"
PASSPHRASE = "for this test only"


def out_of_reach() -> bool:
    """Whether this process has no network but its own loopback."""
    routes = Path("/proc/net/route").read_text().splitlines()[1:]
    routes6 = [r for r in Path("/proc/net/ipv6_route").read_text().splitlines() if r.split()[-1] != "lo"] if Path("/proc/net/ipv6_route").exists() else []
    return not routes and not routes6


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Image:
    """The collector image, unpacked, with our classes compiled into it if they are not there yet."""

    def __init__(self, work: Path):
        root = Path(os.environ["COLLECTOR_ROOT"]).resolve()
        self.app = root / "app"
        self.bin = root / "usr/local/openjdk-11/bin"
        # Several jars have the same classes. In the collector's pod they come in alphabetical order.
        jars = sorted((self.app / "lib").glob("*.jar"))
        self.collector = [self.app / "bin", *jars]
        self.ours = self.app / "fetcher"
        if not self.ours.is_dir():
            self.ours = self.compile(REPO / "collector/src", work / "ours", self.collector)
        self.tests = self.compile(HERE / "java", work / "tests", [self.ours, *self.collector])
        self.guard = self.compile(HERE / "java/guard", work / "guard", self.collector)

    def compile(self, sources: Path, to: Path, path: list[Path]) -> Path:
        subprocess.run([self.bin / "javac", "-Xlint:all,-processing,-path", "-Werror", "-d", to, "-cp", join(path), *sources.glob("*.java")], check=True)
        return to

    def java(self, main: str, *args, options=(), first=None, **popen) -> subprocess.Popen:
        path = [first or self.tests, self.ours, *self.collector]
        return subprocess.Popen([self.bin / "java", "-Dfile.encoding=UTF-8", *options, "-cp", join(path), main, *map(str, args)], cwd=self.app, **popen)


def join(path) -> str:
    return ":".join(map(str, path))


class Key:
    """A throwaway grid certificate. With this name in it, the library knows its user without asking CERN's LDAP."""

    def __init__(self, work: Path, subject: str = "/C=ch/O=AliEn/CN=Users/CN=test/OU=admin"):
        self.dir = work
        trusts = work / "trusts"
        trusts.mkdir(parents=True)
        self.cert, self.key, self.store = work / "usercert.pem", work / "userkey.pem", work / "server.p12"

        def openssl(*args):
            subprocess.run(["openssl", *args], check=True, stderr=subprocess.DEVNULL)

        openssl("req", "-x509", "-newkey", "rsa:2048", "-days", "2", "-subj", subject, "-keyout", self.key, "-out", self.cert, "-passout", f"pass:{PASSPHRASE}")
        openssl("x509", "-in", self.cert, "-outform", "der", "-out", trusts / "test.der")
        openssl("pkcs12", "-export", "-in", self.cert, "-inkey", self.key, "-passin", f"pass:{PASSPHRASE}", "-out", self.store, "-passout", "pass:stub")
        self.options = [f"-Dtrusted.certificates.location={trusts}", "-Dhostname=test.example"]
        self.env = {"X509_USER_CERT": str(self.cert), "X509_USER_KEY": str(self.key)}


class SlowRoad:
    """A way to the database on which every statement takes `seconds` longer: the collector's writes were measured at 30 to
    70 ms each. Like the database's Service, it keeps its address in a failover."""

    def __init__(self, server: PostgresServer, seconds: float):
        self.server, self.seconds = server, seconds
        self.cut = False  # from then on, whatever is sent in either direction gets lost, without an error for anybody
        self.lost: list[socket.socket] = []
        self.door = socket.create_server(("127.0.0.1", 0))
        self.port = self.door.getsockname()[1]
        threading.Thread(target=self._open, daemon=True).start()

    def _open(self):
        while True:
            client, _ = self._accept()
            if self.cut:
                self.lost.append(client)
                continue
            try:
                database = socket.create_connection(("127.0.0.1", self.server.port))
            except OSError:
                client.close()
                continue
            for s in (client, database):
                s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            under_way = queue.Queue()
            for target, args in ((self._receive, (client, under_way)), (self._deliver, (under_way, database)), (self._back, (database, client))):
                threading.Thread(target=target, args=args, daemon=True).start()

    def _accept(self):
        return self.door.accept()

    def _receive(self, client, under_way):
        data = b"-"
        while data:
            try:
                data = client.recv(1 << 20)
            except OSError:
                data = b""
            under_way.put((time.monotonic() + self.seconds, data))

    def _deliver(self, under_way, database):
        while True:
            due, data = under_way.get()
            time.sleep(max(0, due - time.monotonic()))
            if self.cut:
                self.lost.append(database)
                return
            try:
                if data:
                    database.sendall(data)
                    continue
            except OSError:
                pass
            hang_up(database)
            return

    def _back(self, database, client):
        try:
            while (data := database.recv(1 << 20)) and not self.cut:
                client.sendall(data)
        except OSError:
            pass
        if self.cut:
            self.lost.append(client)
        else:
            hang_up(client)


def hang_up(s: socket.socket) -> None:
    with contextlib.suppress(OSError):
        s.shutdown(socket.SHUT_RDWR)  # close() alone tells nobody while another thread is reading from it
    s.close()


Request = collections.namedtuple("Request", "at kind connection jobs")


class Stub:
    def __init__(self, image: Image, key: Key, jobs, work: Path, name="stub"):
        self.log = work / f"{name}.log"
        lines = work / f"{name}.jobs"
        lines.write_text("".join(j.line() + "\n" for j in jobs))
        self.process = image.java("StubJalien", key.store, "stub", lines, self.log, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.port = int(self.process.stdout.readline().split()[1])

    def tell(self, command: str) -> None:
        self.process.stdin.write(command + "\n")
        self.process.stdin.flush()

    def requests(self) -> list[Request]:
        found = []
        for line in self.log.read_text().splitlines():
            at, kind, connection, about = line.split("\t")
            if kind == "closed":
                continue
            found.append(Request(int(at) / 1000, kind, int(connection), [int(x) for x in about.split(",") if x.isdigit()]))
        return sorted(found)

    def most_connections(self, begin: float = 0) -> int:
        """How many were open at once, used or not, after `begin`."""
        most = now = 0
        for line in self.log.read_text().splitlines():
            at, kind, *_ = line.split("\t")
            before, now = now, now + {"connect": 1, "closed": -1}.get(kind, 0)
            if int(at) / 1000 >= begin:
                most = max(most, before, now)
        return max(most, now)

    def stop(self) -> None:
        self.process.kill()
        self.process.wait()


class Fetcher:
    def __init__(self, image: Image, key: Key, port: int, landing, work: Path, name: str, rate, connections, faster=1, options=(), road=None, first=None):
        self.state = work / f"{name}-state"
        self.state.mkdir(exist_ok=True)
        self.metrics_port = free_port()
        self.log = work / f"{name}.log"
        env = {
            "PATH": os.environ["PATH"], "HOME": str(self.state), "STATE_DIR": str(self.state), "JALIEN_SERVER": f"127.0.0.1:{port}",
            "MAX_REQUESTS_PER_SECOND": str(rate), "MAX_CONNECTIONS": str(connections), "METRICS_PORT": str(self.metrics_port),
            "POSTGRES_HOST": "127.0.0.1", "POSTGRES_PORT": str((road or landing.server).port), "POSTGRES_DB": landing.name,
            "POSTGRES_USER": "mon_user", "POSTGRES_PASSWORD": "unused", **key.env,
        }  # fmt: skip
        options = ["-Xmx1g", f"-Dfetcher.faster={faster}", f"-Djava.io.tmpdir={self.state}", *key.options, *options]
        with self.log.open("a") as log:
            self.process = image.java("Fetcher", options=options, first=first or image.guard, env=env, stdin=subprocess.PIPE, stdout=log, stderr=log, text=True)
        self.process.stdin.write(PASSPHRASE + "\n")
        self.process.stdin.close()

    def page(self, name: str) -> str:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(f"http://127.0.0.1:{self.metrics_port}/{name}", timeout=5) as r:
            return r.read().decode()

    def metrics(self) -> dict[str, float]:
        return {k: float(v) for k, v in (line.rsplit(" ", 1) for line in self.page("metrics").splitlines() if not line.startswith("#"))}

    def cpu_seconds(self) -> float:
        return sum(int(x) for x in Path(f"/proc/{self.process.pid}/stat").read_text().rsplit(")")[-1].split()[11:13]) / os.sysconf("SC_CLK_TCK")

    def most_memory_mb(self) -> int:
        return next(int(line.split()[1]) // 1024 for line in Path(f"/proc/{self.process.pid}/status").read_text().splitlines() if line.startswith("VmHWM"))

    def kill(self) -> None:
        self.process.send_signal(signal.SIGKILL)
        self.process.wait()


def psql(landing, file: Path) -> str:
    server = landing.server
    command = [server.bin / "psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", str(server.port), "-U", "mon_user", "-d", landing.name, "-f", file]
    return subprocess.run(command, check=True, capture_output=True, text=True).stdout


def rows(landing) -> dict[str, dict[int, tuple]]:
    """Everything the collector's loops write, by job; numbers as text, so that 0.5 and 0.500000 differ."""
    found = {}
    for table, columns in {
        "job_info": "jdl_set, trace_set, status, job_submit_timestamp, site",
        "mon_jdls": "LPMJobTypeID, full_jdl",
        "trace": "aliEnCpuEfficiency::text, cpuTime::text, host, maxRSS, cpuEfficiency, finalTimestamp, masterJobID, pid, requestedCPUs, requestedTTL, "
        "runningTimestamp, savingTimestamp, startedTimestamp, wallTime, maxVirt, site, lastStatusChangeTimestamp",
    }.items():
        all_rows = landing.rows(f"SELECT job_id, {columns} FROM {table}")
        found[table] = {r[0]: r[1:] for r in all_rows}
        assert len(found[table]) == len(all_rows), f"a job has two rows in {table}"
    return found


def collectors_own_rows(image: Image, key: Key, db: PostgresServer, jobs, work: Path) -> dict[str, dict[int, tuple]]:
    """The same jobs, given to the collector's own code, in a database of its own."""
    calm = [j for j in jobs if j.trouble != "hangup"]  # its client would try each of them six times, for 21 seconds
    stub = Stub(image, key, calm, work, "stub-for-the-collector")
    stub.tell("delay 0")
    with db.database() as landing:
        landing.execute("INSERT INTO job_info (job_id, site, last_update) SELECT unnest(%s), 'Made-Up', now() - interval '20 min'", ([j.id for j in jobs],))
        config = work / "App.properties"
        config.write_text(
            "lia.Monitor.jdbcDriverString = org.postgresql.Driver\n"
            f"lia.Monitor.ServerName = 127.0.0.1\nlia.Monitor.DatabasePort = {db.port}\nlia.Monitor.DatabaseName = {landing.name}\n"
            "lia.Monitor.UserName = mon_user\nlia.Monitor.Pass = unused\n"
        )
        options = [f"-DapiService=127.0.0.1:{stub.port}", f"-Dlia.Monitor.ConfigURL=file:{config}", "-Dalien.jobs.Trace.url=", *key.options]
        with (work / "collectors-own.log").open("w") as log:
            process = image.java("CollectorsOwn", options=options, env={**os.environ, **key.env}, stdin=subprocess.PIPE, stdout=log, stderr=log, text=True)
            process.communicate(PASSPHRASE + "\n", timeout=600)
        assert process.returncode == 0, log.name
        found = rows(landing)
    stub.stop()
    return found


def busiest(times: list[float], window: float = 1.0) -> int:
    """The most requests in any period of this many seconds."""
    most, first = 0, 0
    times = sorted(times)
    for last, t in enumerate(times):
        while t - times[first] >= window:
            first += 1
        most = max(most, last - first + 1)
    return most


def wait_for(what, seconds: float, every: float = 0.2):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        value = what()
        if value:
            return value
        time.sleep(every)
    raise AssertionError(f"not within {seconds} s")
