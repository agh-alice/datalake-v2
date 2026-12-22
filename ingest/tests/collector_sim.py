"""A model of the live MLClient collector, and a runner that puts the real
nightly and the real retention next to it for weeks of simulated time.

The collector executes the statements of the running image (read 2026-12-22),
verbatim, against a real PostgreSQL whose `now()` is the simulated clock:

- every monitoring event: `insert into job_info ... on conflict (job_id) do
  update set last_update=now()`;
- the status fetcher: jobs quiet for 15 minutes but not for a day, whose status
  is not 'DONE' yet. It does NOT touch `last_update`;
- the JDL fetcher: `insert into mon_jdls`, then, as a separate statement,
  `jdl_set = true`. A restart between the two inserts the JDL again;
- the trace fetcher, likewise.

Each fetch succeeds only once the job's answer is available, which can take up
to a day, so status, JDL and trace arrive late and in any order.

`Ledger` records what the collector last WROTE to every column, from the
model's own point of view. It knows nothing about the pipeline, which is what
makes comparing the lake with it a test. It is per column on purpose: when a
job comes back after its rows have left the landing database, the collector
inserts a bare row, whose empty status is "not fetched yet", not a value.
"""

from __future__ import annotations

import json
import random
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from alice_ingest import pipeline, retention

MINUTE, HOUR, DAY = timedelta(minutes=1), timedelta(hours=1), timedelta(days=1)
START = datetime(2026, 10, 1)

#: `now()` resolves to the simulated clock, because this schema comes before
#: pg_catalog in the collector's search path. The column default is declared
#: again so that it, too, is bound to the simulated clock.
SIMULATED_NOW = """
CREATE SCHEMA sim;
CREATE FUNCTION sim.now() RETURNS timestamptz LANGUAGE sql STABLE
  AS $$ SELECT current_setting('sim.clock')::timestamptz $$;
SET search_path = public, sim, pg_catalog;
SET TimeZone = 'UTC';
ALTER TABLE job_info ALTER COLUMN last_update SET DEFAULT now();
"""

UPSERT_EVENT = (
    "insert into job_info (job_id, site) values (%s, %s) "
    "on conflict (job_id) do update set last_update=now()"
)
SELECT_STATUS = (
    "select job_id from job_info where last_update < now() - interval '15 minutes' "
    "and last_update > now() - interval '1 day' and (status != 'DONE' or status is null) order by job_id"
)
SELECT_JDL = (
    "select job_id from job_info where jdl_set is false "
    "and last_update > now() - interval '1 day' order by job_id"
)
SELECT_TRACE = (
    "select job_id from job_info where trace_set is false "
    "and last_update > now() - interval '1 day' order by job_id"
)

TRACE_COLUMNS = (
    "job_id aliencpuefficiency cputime host maxrss cpuefficiency finaltimestamp masterjobid pid "
    "requestedcpus requestedttl runningtimestamp savingtimestamp startedtimestamp walltime maxvirt "
    "site laststatuschangetimestamp"
).split()


def ms(moment: datetime) -> int:
    return int(moment.replace(tzinfo=timezone.utc).timestamp() * 1000)


@dataclass
class Job:
    """One grid job as the outside world knows it. A `None` delay means the
    answer never comes; every other delay counts from the last event before it."""

    job_id: int
    events: list[datetime]
    final_status: str | None = "DONE"
    status_delay: timedelta = 30 * MINUTE
    jdl_delay: timedelta | None = 30 * MINUTE
    trace_delay: timedelta | None = 30 * MINUTE
    #: how many times the collector dies between INSERT mon_jdls and jdl_set
    jdl_crashes: int = 0
    #: whether a JDL fetched again differs from the first copy
    jdl_changes: bool = False
    jdl_corrupt: bool = False
    #: the source answers nothing at all from this moment on
    forgotten_from: datetime | None = None
    trace_without_timestamp: bool = False
    note: str = ""
    jdl_fetches: int = 0
    trace_fetches: int = 0

    @property
    def site(self) -> str:
        return f"ALICE::SITE_{self.job_id % 25:02d}"

    def last_event(self, now: datetime) -> datetime:
        return max(e for e in self.events if e <= now)

    def answers(self, delay: timedelta | None, now: datetime) -> bool:
        if delay is None or (self.forgotten_from and now >= self.forgotten_from):
            return False
        return now >= self.last_event(now) + delay

    def status(self, now: datetime) -> tuple[str, int] | None:
        if self.forgotten_from and now >= self.forgotten_from:
            return None
        submitted = int((self.events[0] - 2 * HOUR).replace(tzinfo=timezone.utc).timestamp())
        if self.final_status is not None and self.answers(self.status_delay, now):
            return self.final_status, submitted
        return "RUNNING", submitted

    def next_jdl(self, now: datetime) -> tuple[str, str]:
        """(LPMJobTypeID, full_jdl) in production's encoding: the BODY of a
        JSON string literal, i.e. with every quote and slash escaped. Now and
        then a field turns up that no JDL had before."""
        self.jdl_fetches += 1
        if self.jdl_corrupt:
            return "33022", '{\\"TTL\\": \\"3600\\", \\"CPUCores\\": not json'
        version = self.jdl_fetches if self.jdl_changes else 1
        document = {
            "TTL": str(3600 + self.job_id % 7),
            "CPUCores": 1 + self.job_id % 8,
            # the documented quality defect: two spellings of one key
            "LPMPassName" if self.job_id % 2 else "LPMPASSNAME": f"pass{self.job_id % 3}",
            "Packages": ["VO_ALICE@O2::1", f"VO_ALICE@AliPhysics::v{version}"],
            "JobTag": f'comment: "try {version}"',
        }
        if self.job_id % 5 == 0:
            document["MemorySize"] = None
        if self.job_id % 3 == 0 or self.note:
            document[f"Era{(now - START).days // 2}Field"] = str(version)
        return "33022", json.dumps(json.dumps(document))[1:-1].replace("/", "\\/")

    def next_trace(self, now: datetime) -> dict:
        self.trace_fetches += 1
        end = self.last_event(now)
        n = self.job_id + self.trace_fetches
        row = dict.fromkeys(TRACE_COLUMNS)
        row.update(
            job_id=self.job_id,
            aliencpuefficiency=Decimal(n % 10_000_000) / Decimal(100_000),
            cputime=Decimal("-1.0") if n % 11 == 0 else Decimal(n % 90_000) + Decimal("0.123456"),
            host=f"wn{n % 200:04d}.site.alice",
            maxrss=n * 1000,
            cpuefficiency=f"{n % 100}.5",
            finaltimestamp=ms(end),
            masterjobid=None if n % 4 == 0 else self.job_id - 1,
            pid=n % 50_000,
            requestedcpus=1 + self.job_id % 8,
            requestedttl=86_400,
            runningtimestamp=ms(self.events[0]),
            startedtimestamp=ms(self.events[0]),
            savingtimestamp=ms(end) - 1000,
            walltime=n % 80_000,
            maxvirt=n * 4000,
            site=self.site,
            laststatuschangetimestamp=None if self.trace_without_timestamp else ms(end),
        )
        return row


@dataclass
class Ledger:
    job_info: dict[int, dict] = field(default_factory=lambda: defaultdict(dict))
    mon_jdls: dict[int, tuple[str, str]] = field(default_factory=dict)
    trace: dict[int, dict] = field(default_factory=dict)

    def expected_job_info(self, job_id: int) -> dict:
        blank = {"jdl_set": False, "trace_set": False, "status": None, "job_submit_timestamp": None}
        return {"job_id": job_id, **blank, **self.job_info[job_id]}

    def expected_jdl(self, job_id: int) -> dict:
        """The served columns, spelled out by hand rather than with the
        pipeline's own parser."""
        job_type, raw = self.mon_jdls[job_id]
        served = {"job_id": job_id, "lpmjobtypeid": job_type}
        try:
            document = json.loads(json.loads(f'"{raw}"'))
        except ValueError:
            return {**served, "jdl_parse_ok": False, "full_jdl_raw": raw}
        names = {
            "TTL": "jdl__ttl",
            "CPUCores": "jdl__cpu_cores",
            "LPMPassName": "jdl__lpm_pass_name",
            "LPMPASSNAME": "jdl__lpm_pass_name",
            "Packages": "jdl__packages",
            "JobTag": "jdl__job_tag",
            "MemorySize": "jdl__memory_size",
        }
        for key, value in document.items():
            if value is not None and not isinstance(value, str):
                value = json.dumps(value, separators=(",", ":"))
            served[names.get(key) or f"jdl__era{key[3:-5]}_field"] = value
        return {**served, "jdl_parse_ok": True, "full_jdl_raw": None}


class Collector:
    def __init__(self, landing, jobs: list[Job]):
        self.jobs = {job.job_id: job for job in jobs}
        self.ledger = Ledger()
        self.clock = START
        self._pending = sorted((event, job.job_id) for job in jobs for event in job.events)
        self._conn = landing.connect()
        self._run(SIMULATED_NOW)

    def close(self) -> None:
        self._conn.close()

    def _run(self, sql: str, params=None) -> list[tuple]:
        with self._conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else []

    def _at(self, moment: datetime) -> None:
        self.clock = moment
        self._run(f"SET sim.clock = '{moment.isoformat()}+00:00'")

    def advance(self, to: datetime) -> None:
        """All events up to `to`, then one round of the three fetchers."""
        while self._pending and self._pending[0][0] <= to:
            moment, job_id = self._pending.pop(0)
            self._at(moment)
            self._run(UPSERT_EVENT, (job_id, self.jobs[job_id].site))
            self.ledger.job_info[job_id].update(last_update=moment, site=self.jobs[job_id].site)
        self._at(to)
        self._fetch_statuses()
        self._fetch_traces()
        self._fetch_jdls()

    def _fetch_statuses(self) -> None:
        for (job_id,) in self._run(SELECT_STATUS):
            answer = self.jobs[job_id].status(self.clock)
            if answer is None:
                continue
            self._run("update job_info set status = %s, job_submit_timestamp = %s where job_id = %s", (*answer, job_id))
            self.ledger.job_info[job_id].update(status=answer[0], job_submit_timestamp=answer[1])

    def _fetch_jdls(self) -> None:
        for (job_id,) in self._run(SELECT_JDL):
            job = self.jobs[job_id]
            if not job.answers(job.jdl_delay, self.clock):
                continue
            copy = job.next_jdl(self.clock)
            self._run("insert into mon_jdls (job_id, LPMJobTypeID, full_jdl) values (%s, %s, %s)", (job_id, *copy))
            self.ledger.mon_jdls[job_id] = copy
            if job.jdl_crashes > 0:
                job.jdl_crashes -= 1
                continue
            self._run("update job_info set jdl_set = true where job_id = %s", (job_id,))
            self.ledger.job_info[job_id]["jdl_set"] = True

    def _fetch_traces(self) -> None:
        for (job_id,) in self._run(SELECT_TRACE):
            job = self.jobs[job_id]
            if not job.answers(job.trace_delay, self.clock):
                continue
            row = job.next_trace(self.clock)
            self._run(
                f"insert into trace ({', '.join(TRACE_COLUMNS)}) values ({', '.join(['%s'] * len(TRACE_COLUMNS))})",
                [row[c] for c in TRACE_COLUMNS],
            )
            self._run("update job_info set trace_set = true where job_id = %s", (job_id,))
            self.ledger.trace[job_id] = row
            self.ledger.job_info[job_id]["trace_set"] = True


def night(n: int) -> datetime:
    """02:00 on simulated day `n`: the CronWorkflow's schedule."""
    return START + n * DAY + 2 * HOUR


def make_jobs(seed: int, days: int, per_day: int, retention_days: int) -> list[Job]:
    """Ordinary random traffic plus one job for each awkward history that must
    be present whatever the seed. The last two days only settle."""
    rng = random.Random(seed)
    # Roughly increasing with time but not monotonic, like the real ids.
    order = sorted(range(days * per_day + 100), key=lambda k: k + rng.uniform(-40, 40))
    ids = iter(3_600_000_000 + 97 * k for k in order)
    jobs: list[Job] = []

    def lateness() -> timedelta | None:
        kind = rng.random()
        if kind < 0.05:
            return None
        if kind < 0.70:
            return rng.uniform(5, 90) * MINUTE
        return rng.uniform(2, 22) * HOUR

    for day in range(days - 2):
        for _ in range(per_day):
            first = START + (day + rng.random()) * DAY
            events, moment = [first], first
            for _ in range(rng.randrange(6)):
                moment += rng.uniform(0.05, 9) * HOUR
                if moment < START + (days - 2) * DAY:
                    events.append(moment)
            events = [e.replace(microsecond=0) for e in events]
            jobs.append(
                Job(
                    next(ids),
                    events,
                    final_status=rng.choices(["DONE", "ERROR_V", "KILLED", None], [70, 15, 10, 5])[0],
                    status_delay=lateness() or HOUR,
                    jdl_delay=lateness(),
                    trace_delay=lateness(),
                    jdl_crashes=rng.random() < 0.05,
                    jdl_changes=rng.random() < 0.5,
                    jdl_corrupt=rng.random() < 0.02,
                    trace_without_timestamp=rng.random() < 0.05,
                )
            )

    def special(note: str, events: list[datetime], **kw) -> None:
        jobs.append(Job(next(ids), events, note=note, **kw))

    just_before = night(3) - 5 * MINUTE
    special("everything 23 h late", [just_before], status_delay=23 * HOUR, jdl_delay=23 * HOUR, trace_delay=23 * HOUR)
    special("only the trace is late", [just_before - 2 * HOUR], trace_delay=20 * HOUR)
    special("only the JDL is late", [just_before - 2 * HOUR], jdl_delay=20 * HOUR)
    special("two JDL copies on one night", [night(2) - 9 * HOUR], jdl_crashes=1, jdl_changes=True)
    special(
        "two JDL copies, a nightly between them",
        [night(2) - 90 * MINUTE],
        jdl_delay=35 * MINUTE,
        jdl_crashes=1,
        jdl_changes=True,
    )
    first, gone = night(1) - 5 * HOUR, night(retention_days + 3)
    special("quiet for days, then alive again", [first, night(retention_days) - 20 * MINUTE])
    special("comes back after retention, answered", [first, gone - 10 * MINUTE], jdl_changes=True)
    special("comes back after retention, source forgot it", [first, gone - 6 * HOUR], forgotten_from=night(3))
    special("ends in an error state", [night(2) - 4 * HOUR], final_status="ERROR_E")
    special("no JDL, no trace, ever", [night(2) - 4 * HOUR], jdl_delay=None, trace_delay=None)
    special("JDL that does not parse", [night(2) - 4 * HOUR], jdl_corrupt=True)
    special("trace without its timestamp", [night(2) - 4 * HOUR], trace_without_timestamp=True)
    return jobs


@dataclass
class Report:
    nightly_failures: dict[int, str] = field(default_factory=dict)
    retention_exits: dict[int, int] = field(default_factory=dict)
    #: rows that left PostgreSQL while the lake did not hold their final values
    lost: list[str] = field(default_factory=list)
    #: rows the lake lacks, or holds with other than final values, at the end
    wrong: list[str] = field(default_factory=list)
    deleted: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    #: rows whose job had been quiet for less than the retention period
    deleted_early: list[str] = field(default_factory=list)
    left_behind: dict[str, int] = field(default_factory=dict)

    def summary(self) -> str:
        return (
            f"nightly failures: {self.nightly_failures}\nretention exits: {self.retention_exits}\n"
            f"deleted from PostgreSQL: {dict(self.deleted)}, still there past retention: {self.left_behind}\n"
            f"deleted before the lake had the final values: {len(self.lost)}\n  " + "\n  ".join(self.lost[:12]) + "\n"
            f"deleted too early: {len(self.deleted_early)}\n"
            f"wrong or missing in the lake at the end: {len(self.wrong)}\n  " + "\n  ".join(self.wrong[:12])
        )


class Simulation:
    """Weeks of collector traffic with the real nightly and retention at 02:00.

    `skipped` nights do not run at all; `killed` maps a night to the Iceberg
    commit it dies in (1 = job_info, 2 = trace, 3 = mon_jdls). Retention runs
    every day, also after a night that failed: in production the workflow would
    not start it, so this is stricter.
    """

    def __init__(self, landing, lake, setattr_, *, seed, days, retention_days, per_day, skipped=(), killed=None):
        self.landing, self.lake = landing, lake
        self.days, self.tick = days, 2 * HOUR
        self.retention_days = retention_days
        self.skipped, self.killed = set(skipped), dict(killed or {})
        self.collector = Collector(landing, make_jobs(seed, days, per_day, retention_days))
        self.ledger = self.collector.ledger
        self.report = Report()
        self.env = {**landing.env, "RETENTION_DAYS": str(retention_days)}
        self._setattr = setattr_
        self._interleave_collector_with_loads()
        clock = lambda: self.collector.clock.replace(tzinfo=timezone.utc)  # noqa: E731
        setattr_(retention, "_now", clock)
        setattr_(pipeline, "_now", clock, raising=False)

    def _interleave_collector_with_loads(self) -> None:
        """The collector does not pause for the nightly: it gets ten more
        minutes after each of the three loads."""
        from dlt.pipeline.pipeline import Pipeline

        load = Pipeline.run

        def run(pipeline_, *args, **kwargs):
            result = load(pipeline_, *args, **kwargs)
            self.collector.advance(self.collector.clock + 10 * MINUTE)
            return result

        self._setattr(Pipeline, "run", run)

    def run(self) -> Report:
        for n in range(1, self.days + 1):
            while self.collector.clock + self.tick < night(n):
                self.collector.advance(self.collector.clock + self.tick)
            self.collector.advance(night(n))
            self._nightly(n)
            self._retention(n)
        self._final_check()
        self.collector.close()
        return self.report

    def _nightly(self, n: int) -> None:
        self.lake.fresh_pod()
        if n in self.skipped:
            return
        if n in self.killed:
            if error := self.lake.killed_nightly(self.env, self.collector.clock, self.killed[n]):
                self.report.nightly_failures[n] = error[:200]
            return
        try:
            pipeline.run_nightly(self.env)
        except Exception as exc:  # noqa: BLE001 - what a failed pod looks like from outside
            while exc.__cause__ is not None:
                exc = exc.__cause__
            self.report.nightly_failures[n] = f"{type(exc).__name__}: {' '.join(str(exc).split())[:300]}"

    def _landing_rows(self) -> dict[str, dict[int, int]]:
        return {
            table: dict(self.landing.rows(f"select job_id, count(*) from {table} group by job_id"))
            for table in ("job_info", "mon_jdls", "trace")
        }

    def _retention(self, n: int) -> None:
        before = self._landing_rows()
        try:
            self.report.retention_exits[n] = retention.run(self.env)
        except Exception as exc:  # noqa: BLE001
            self.report.retention_exits[n] = -1
            if any(before.values()) and n > self.retention_days:
                self.report.nightly_failures.setdefault(n, f"retention: {type(exc).__name__}")
        after = self._landing_rows()
        served = None
        for table, jobs in before.items():
            for job_id, count in jobs.items():
                removed = count - after[table].get(job_id, 0)
                if not removed:
                    continue
                served = served or self._served()
                self.report.deleted[table] += removed
                self.report.lost += [f"night {n}: {p}" for p in self._compare(table, job_id, served)]
                quiet = self.collector.clock - self.ledger.job_info[job_id]["last_update"]
                if quiet <= self.retention_days * DAY:
                    self.report.deleted_early.append(f"night {n}: {table} {job_id}, quiet for {quiet}")

    def _served(self) -> dict[str, dict[int, list[dict]]]:
        tables = {"job_info": "job_info", "mon_jdls": "mon_jdls_parsed", "trace": "trace"}
        out = {}
        for landing_table, lake_table in tables.items():
            by_job = out[landing_table] = defaultdict(list)
            for row in self.lake.rows(lake_table):
                by_job[row["job_id"]].append(row)
        return out

    def _compare(self, table: str, job_id: int, served) -> list[str]:
        """Differences between the lake and what the collector last wrote."""
        if table == "job_info":
            expected = self.ledger.expected_job_info(job_id)
        elif table == "mon_jdls":
            expected = self.ledger.expected_jdl(job_id)
        else:
            expected = self.ledger.trace[job_id]
        label = f"{table} {job_id}"
        if note := self.collector.jobs[job_id].note:
            label += f" ({note})"
        rows = served[table].get(job_id, [])
        if len(rows) != 1:
            return [f"{label}: {len(rows)} rows in the lake"]
        return [
            f"{label}: {column} is {rows[0].get(column)!r}, last written {value!r}"
            for column, value in expected.items()
            if rows[0].get(column) != value
        ]

    def _final_check(self) -> None:
        served = self._served()
        written = {"job_info": self.ledger.job_info, "mon_jdls": self.ledger.mon_jdls, "trace": self.ledger.trace}
        for table, jobs in written.items():
            for job_id in list(jobs):
                self.report.wrong += self._compare(table, job_id, served)
            unknown = set(served[table]) - set(jobs)
            self.report.wrong += [f"{table} {j}: in the lake, never written" for j in unknown]
        cutoff = self.collector.clock - self.retention_days * DAY
        for table in written:
            old = [j for j in self._landing_rows()[table] if self.ledger.job_info[j]["last_update"] < cutoff]
            self.report.left_behind[table] = len(old)
