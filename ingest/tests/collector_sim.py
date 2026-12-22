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
to a day, so status, JDL and trace arrive late and in any order. The collector
does not pause for the pipeline: it writes between the nightly's noting its
position and reading the rows, between its loads, and all through retention.

`Ledger` records what the collector last WROTE to every column, from the
model's own point of view. It knows nothing about the pipeline, which is what
makes comparing the lake with it a test. It is per column on purpose: when a
job comes back after its rows have left the landing database, the collector
inserts a bare row, whose empty status is "not fetched yet", not a value.
"""

from __future__ import annotations

import copy
import json
import random
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from alice_ingest import lake as lake_tables
from alice_ingest import pipeline, retention

SECOND, MINUTE, HOUR, DAY = timedelta(seconds=1), timedelta(minutes=1), timedelta(hours=1), timedelta(days=1)
START = datetime(2026, 10, 1)

#: `now()` resolves to the simulated clock, because this schema comes before
#: pg_catalog in the collector's search path. The column default is declared
#: again so that it, too, is bound to the simulated clock.
SIMULATED_NOW = """
CREATE SCHEMA sim;
CREATE FUNCTION sim.now() RETURNS timestamptz LANGUAGE sql STABLE
  AS $$ SELECT current_setting('sim.clock')::timestamptz $$;
"""
SESSION = """
SET search_path = public, sim, pg_catalog;
SET TimeZone = 'UTC';
"""
#: What retention does to the landing tables, as PostgreSQL itself sees it.
AUDIT = """
ALTER TABLE job_info ALTER COLUMN last_update SET DEFAULT now();
CREATE TABLE sim.deleted (tbl text, job_id bigint, last_update timestamp, txid bigint DEFAULT txid_current());
CREATE FUNCTION sim.log_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
  INSERT INTO sim.deleted (tbl, job_id, last_update)
  VALUES (TG_TABLE_NAME, OLD.job_id, (to_jsonb(OLD) ->> 'last_update')::timestamp);
  RETURN OLD;
END $$;
CREATE TRIGGER log_delete AFTER DELETE ON job_info FOR EACH ROW EXECUTE FUNCTION sim.log_delete();
CREATE TRIGGER log_delete AFTER DELETE ON mon_jdls FOR EACH ROW EXECUTE FUNCTION sim.log_delete();
CREATE TRIGGER log_delete AFTER DELETE ON trace FOR EACH ROW EXECUTE FUNCTION sim.log_delete();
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


#: Values as they appear in a JDL's JSON text, and the text the lake must serve
#: for them. Written out by hand: a value that changes its type, its digits or
#: its spelling on the way is a wrong value.
ODD_FIELDS = [
    ("Flag", "true", "jdl__flag", "true"),
    ("Mixed", "[true, 0, 1.0, null, false]", "jdl__mixed", "[true,0,1.0,null,false]"),
    ("Ratio", "0.1", "jdl__ratio", "0.1"),
    ("Tiny", "1e-7", "jdl__tiny", "1e-07"),
    ("NoNumber", "NaN", "jdl__no_number", "NaN"),
    ("Nested", '{"b": {"k": [1, "x"]}, "n": NaN}', "jdl__nested", '{"b":{"k":[1,"x"]},"n":NaN}'),
    ("When", '"2026-12-01T10:00:00Z"', "jdl__when", "2026-12-01T10:00:00Z"),
    ("When", '"not yet"', "jdl__when", "not yet"),
    ("Path", '"/alice/cern.ch"', "jdl__path", "/alice/cern.ch"),
]
#: Fields of which the columns cannot hold everything: the text itself must be
#: in the lake as well.
LOSSY_FIELDS = [
    ("Digits", "0.12345678901234567890", "jdl__digits", "0.12345678901234568"),
    ("Twice", '"x", "Twice": "y"', "jdl__twice", "y"),
    ("cpuCores", '"99"', "jdl__cpu_cores", "99"),  # shares the column with CPUCores
    ("ttl", "null", "jdl__ttl", None),  # and this one with TTL
]

#: Numbers as written to trace, and as served (ten decimal places).
ODD_NUMBERS = [
    ("97.531250", "97.53125"),
    ("NaN", None),
    ("-1.0", "-1"),
    ("0.000000000000000000000000000001", "0"),
    ("100000000000000000.000000000001", "100000000000000000"),
    ("0.12345678905", "0.1234567891"),
]


def ms(moment: datetime) -> int:
    return (moment - datetime(1970, 1, 1)) // timedelta(milliseconds=1)


@dataclass
class Job:
    """One grid job as the outside world knows it. A `None` delay means the
    answer never comes; every other delay counts from the last event before it."""

    job_id: int
    events: list[datetime]
    final_status: str | None = "DONE"
    #: (moment, status): resubmitted, it runs again and ends with this status
    resubmitted: tuple[datetime, str | None] | None = None
    status_delay: timedelta = 30 * MINUTE
    jdl_delay: timedelta | None = 30 * MINUTE
    trace_delay: timedelta | None = 30 * MINUTE
    #: how many times the collector dies between INSERT mon_jdls and jdl_set
    jdl_crashes: int = 0
    #: whether a JDL fetched again differs from the first copy
    jdl_changes: bool = False
    jdl_corrupt: bool = False
    #: the source answers nothing at all from this moment on ...
    forgotten_from: datetime | None = None
    #: ... or nothing about the status
    status_silent_from: datetime | None = None
    trace_without_timestamp: bool = False
    #: the lake cannot hold this trace, or cannot date it: retention has to
    #: keep the job, and complain about it, for ever
    trace_infinite: bool = False
    trace_timestamp_zero: bool = False
    note: str = ""
    jdl_fetches: int = 0
    trace_fetches: int = 0

    @property
    def held(self) -> bool:
        return self.trace_infinite or self.trace_timestamp_zero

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
        if any(silent and now >= silent for silent in (self.forgotten_from, self.status_silent_from)):
            return None
        final_status = self.final_status
        if self.resubmitted and now >= self.resubmitted[0]:
            final_status = self.resubmitted[1]
        submitted = int((self.events[0] - 2 * HOUR).replace(tzinfo=timezone.utc).timestamp())
        if final_status is not None and self.answers(self.status_delay, now):
            return final_status, submitted
        return "RUNNING", submitted

    def next_jdl(self, now: datetime) -> tuple[str, str, dict]:
        """(LPMJobTypeID, full_jdl, the row the lake must serve). full_jdl is in
        production's encoding: the BODY of a JSON string literal, i.e. with every
        quote and slash escaped. Now and then a field turns up that no JDL had
        before."""
        self.jdl_fetches += 1
        served = {"job_id": self.job_id, "lpmjobtypeid": "33022", "jdl_parse_ok": True, "full_jdl_raw": None}
        version = self.jdl_fetches if self.jdl_changes else 1
        n = self.job_id
        fields = [
            ("TTL", f'"{3600 + n % 7}"', "jdl__ttl", str(3600 + n % 7)),
            ("CPUCores", str(1 + n % 8), "jdl__cpu_cores", str(1 + n % 8)),
            # the documented quality defect: two spellings of one key
            ("LPMPassName" if n % 2 else "LPMPASSNAME", f'"pass{n % 3}"', "jdl__lpm_pass_name", f"pass{n % 3}"),
            ("Packages", f'["O2::1", "Phys::v{version}"]', "jdl__packages", f'["O2::1","Phys::v{version}"]'),
            ("JobTag", f'"comment: \\"try {version}\\""', "jdl__job_tag", f'comment: "try {version}"'),
            ODD_FIELDS[n % len(ODD_FIELDS)],
        ]
        if n % 5 == 0:
            fields.append(("MemorySize", "null", "jdl__memory_size", None))
        if n % 3 == 0 or self.note:
            era = (now - START).days // 2
            fields.append((f"Era{era}Field", f'"{version}"', f"jdl__era{era}_field", str(version)))
        if n % 7 == 0:
            fields.append(LOSSY_FIELDS[n % len(LOSSY_FIELDS)])
        text = "{" + ", ".join(f'"{key}": {value}' for key, value, _, _ in fields) + "}"
        if self.jdl_corrupt:
            text = '{"TTL": "3600", "CPUCores": not json'
        raw = json.dumps(text)[1:-1].replace("/", "\\/")
        if self.jdl_corrupt:
            return "33022", raw, {**served, "jdl_parse_ok": False, "full_jdl_raw": raw}
        if n % 7 == 0:
            served["full_jdl_raw"] = raw
        return "33022", raw, {**served, **{column: value for _, _, column, value in fields}}

    def next_trace(self, now: datetime) -> tuple[dict, dict]:
        """(the row as written, the row the lake must serve)"""
        self.trace_fetches += 1
        end = self.last_event(now)
        n = self.job_id + self.trace_fetches
        number = ("Infinity", None) if self.trace_infinite else ODD_NUMBERS[n % len(ODD_NUMBERS)]
        timestamp = 0 if self.trace_timestamp_zero else None if self.trace_without_timestamp else ms(end)
        row = dict(
            job_id=self.job_id,
            aliencpuefficiency=number[0],
            cputime=f"{n % 90_000}.123456",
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
            laststatuschangetimestamp=timestamp,
        )
        served = {**row, "cputime": Decimal(row["cputime"])}
        served["aliencpuefficiency"] = None if number[1] is None else Decimal(number[1])
        return row, served


@dataclass
class Ledger:
    """{table: {job_id: {column: the value the lake must serve in the end}}}"""

    job_info: dict[int, dict] = field(default_factory=dict)
    mon_jdls: dict[int, dict] = field(default_factory=dict)
    trace: dict[int, dict] = field(default_factory=dict)
    #: every JDL, trace (rows) and status ever written: {(table, job_id): [...]}
    versions: dict[tuple, list[dict]] = field(default_factory=lambda: defaultdict(list))
    #: After a loss, what the lake had read and PostgreSQL has in an older
    #: version: {(table, job_id): the lake's status, or its whole row}. Either is
    #: right until the collector writes it again (`after_loss`).
    unsettled: dict[tuple, object] = field(default_factory=dict)

    def write(self, table: str, job_id: int, served: dict) -> None:
        getattr(self, table)[job_id] = served
        self.versions[table, job_id].append(served)
        self.unsettled.pop((table, job_id), None)

    def write_job_info(self, job_id: int, **values) -> None:
        blank = {"jdl_set": False, "trace_set": False, "status": None, "job_submit_timestamp": None}
        row = self.job_info.setdefault(job_id, {"job_id": job_id, **blank})
        if "status" in values:
            if row["status"] == "DONE":  # the end: the collector never asks again
                del values["status"]
            else:
                self.versions["job_info", job_id].append(values["status"])
            self.unsettled.pop(("job_info", job_id), None)
        row.update(values)

    def allows(self, table: str, job_id: int, lake: dict) -> bool:
        """Whether the lake's row is the other right one."""
        other = self.unsettled.get((table, job_id))
        if table == "job_info" and other:
            other = {**self.job_info[job_id], "status": other}
        return bool(other) and not differences(other, lake)

    def after_loss(self, copy_: "Ledger", served) -> "Ledger":
        """What can still be expected when PostgreSQL has lost what it wrote
        since `copy_`: what was already in the lake must stay there, what was
        only in PostgreSQL is gone (the price of `synchronous_commit = off`,
        landing-db.yaml).

        One loss is not avoidable: when the lake had read a status other than
        DONE, or a second JDL, and PostgreSQL has the older one again, nothing
        shows which came later. PostgreSQL's is served again as soon as that row
        is read again, which can take until retention has refused it. (Only if
        the lake's really is one of the lost ones: anything else there that
        PostgreSQL does not have is a mistake.)"""
        kept = Ledger(versions=self.versions, unsettled=dict(self.unsettled))

        def lost(table: str, job_id: int) -> list:
            return self.versions[table, job_id][len(copy_.versions[table, job_id]) :]

        for table in ("mon_jdls", "trace"):
            for job_id in getattr(self, table):
                lake = served[table].get(job_id, [{}])[0]
                loaded = [row for row in self.versions[table, job_id] if not differences(row, lake)]
                older = getattr(copy_, table).get(job_id)
                if row := older or (loaded and loaded[-1]):
                    getattr(kept, table)[job_id] = row
                    if loaded and loaded[-1] in lost(table, job_id) and older:
                        kept.unsettled[table, job_id] = loaded[-1]
        for job_id, row in self.job_info.items():
            lake, older = served["job_info"].get(job_id, [{}])[0], copy_.job_info.get(job_id, {})
            if not lake and not older:
                continue
            merged = {**row, "status": older.get("status") or lake.get("status")}
            if lake.get("status") == "DONE":
                merged["status"] = "DONE"
            elif lake.get("status") != merged["status"] and lake.get("status") in lost("job_info", job_id):
                kept.unsettled["job_info", job_id] = lake["status"]
            merged["last_update"] = max(known["last_update"] for known in (lake, older) if known)
            for name in ("jdl_set", "trace_set", "job_submit_timestamp"):
                merged[name] = lake.get(name) or older.get(name) or (False if name.endswith("set") else None)
            kept.job_info[job_id] = merged
        return kept


def same(a, b) -> bool:
    """Equal and of the same type: True is not 1."""
    return type(a) is type(b) and a == b


def differences(expected: dict, served: dict) -> list[str]:
    return [name for name, value in expected.items() if not same(served.get(name), value)]


class Collector:
    def __init__(self, landing, jobs: list[Job]):
        self.jobs = {job.job_id: job for job in jobs}
        self.ledger = Ledger()
        self.clock = START
        self._pending = sorted((event, job.job_id) for job in jobs for event in job.events)
        self._landing = landing
        self._conn = landing.connect()
        self._run(SIMULATED_NOW)
        self._run(SESSION)
        self._run(AUDIT)

    def leave_orphans(self) -> set[int]:
        """Rows whose job is not in job_info, as an earlier cleanup by hand, or a
        copy of only some tables, leaves them. Returns the jobs that retention
        can date: by the trace's timestamp, or because their job_id is below
        every recent one. The last one here it can not."""
        self._at(START)
        lowest, highest = 1_000, 9_000_000_000
        for job_id, jdl, trace in ((lowest, 1, 0), (lowest + 1, 0, 1), (lowest + 2, 1, 1), (highest, 1, 0)):
            job = self.jobs[job_id] = Job(job_id, [START - 300 * DAY], note="has no job_info row")
            if jdl:
                self._insert_jdl(job)
            if trace:
                self._insert_trace(job)
        return {lowest, lowest + 1, lowest + 2}

    def reconnect(self) -> None:
        self._conn.close()
        self._conn = self._landing.connect()
        self._run(SESSION)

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
            self.ledger.write_job_info(job_id, last_update=moment, site=self.jobs[job_id].site)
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
            self.ledger.write_job_info(job_id, status=answer[0], job_submit_timestamp=answer[1])

    def _fetch_jdls(self) -> None:
        for (job_id,) in self._run(SELECT_JDL):
            job = self.jobs[job_id]
            if not job.answers(job.jdl_delay, self.clock):
                continue
            self._insert_jdl(job)
            if job.jdl_crashes > 0:
                job.jdl_crashes -= 1
                continue
            self._run("update job_info set jdl_set = true where job_id = %s", (job_id,))
            self.ledger.write_job_info(job_id, jdl_set=True)

    def _fetch_traces(self) -> None:
        for (job_id,) in self._run(SELECT_TRACE):
            job = self.jobs[job_id]
            if not job.answers(job.trace_delay, self.clock):
                continue
            self._insert_trace(job)
            self._run("update job_info set trace_set = true where job_id = %s", (job_id,))
            self.ledger.write_job_info(job_id, trace_set=True)


    def _insert_jdl(self, job: Job) -> None:
        job_type, raw, served = job.next_jdl(self.clock)
        self._run(
            "insert into mon_jdls (job_id, LPMJobTypeID, full_jdl) values (%s, %s, %s)", (job.job_id, job_type, raw)
        )
        self.ledger.write("mon_jdls", job.job_id, served)

    def _insert_trace(self, job: Job) -> None:
        row, served = job.next_trace(self.clock)
        self._run(
            f"insert into trace ({', '.join(TRACE_COLUMNS)}) values ({', '.join(['%s'] * len(TRACE_COLUMNS))})",
            [row[c] for c in TRACE_COLUMNS],
        )
        self.ledger.write("trace", job.job_id, served)


def night(n: int) -> datetime:
    """02:00 on simulated day `n`: the CronWorkflow's schedule."""
    return START + n * DAY + 2 * HOUR


def make_jobs(seed: int, days: int, per_day: int, retention_days: int, failover: int, crash: int, busy: int) -> list[Job]:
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
            final_status = rng.choices(["DONE", "ERROR_V", "KILLED", None], [70, 15, 10, 5])[0]
            resubmitted, again = None, events[-1] + rng.uniform(1, 72) * HOUR
            if final_status not in ("DONE", None) and rng.random() < 0.6 and again < START + (days - 2) * DAY:
                resubmitted = (again, rng.choice(["DONE", "ERROR_E", "KILLED", "ZOMBIE", None]))
                events.append(again)
            jobs.append(
                Job(
                    next(ids),
                    events,
                    final_status=final_status,
                    resubmitted=resubmitted,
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
    # The last status fetch of its day, minutes before the nightly; both are
    # older than the replica that takes over, and a day later nobody asks again.
    closing = night(failover) - DAY + 5 * MINUTE
    special("DONE is lost with the primary", [closing], status_delay=23 * HOUR)
    special("KILLED is lost with the primary", [closing], status_delay=23 * HOUR, final_status="KILLED")
    # Failed, resubmitted, and running again minutes before a nightly, which
    # therefore sees the new event with the old status (or, once retention has
    # removed the rows, with none).
    for end in ("ZOMBIE", "ERROR_V", "DONE", None):
        for before, again in ((night(1) - 4 * HOUR, night(2)), (first, gone)):
            again -= 5 * MINUTE
            special(f"failed, runs again, ends as {end}", [before, again], final_status="ERROR_E", resubmitted=(again, end))
    special("failed, runs again, then silence", [first, gone - 5 * MINUTE], final_status="KILLED", status_silent_from=gone)
    # From here on nothing but PostgreSQL's and the lake's rows say how the job
    # ended: the source no longer answers.
    special(
        "DONE is lost with the primary, then there is an event",
        [night(failover) - 5 * HOUR, night(failover) + 5 * HOUR],
        status_delay=4 * HOUR,
        status_silent_from=night(failover) + MINUTE,
    )
    special(
        "DONE is lost in a crash, then the trace arrives",
        [night(crash) - 20 * HOUR],
        status_delay=19.5 * HOUR,
        trace_delay=21 * HOUR,
        status_silent_from=night(crash) + MINUTE,
    )
    special(
        "comes back after retention, is said to be running, then silence",
        [first, gone - 3 * HOUR],
        status_delay=5 * HOUR,
        status_silent_from=gone - HOUR,
    )
    for minute in range(33, 57, 3):  # the nightly takes 33 simulated minutes, retention starts then
        special("comes back while retention runs", [night(busy - retention_days) - 3 * HOUR, night(busy) + minute * MINUTE])
    for minute in range(1, 33, 3):  # some of them in a slice that has been loaded
        special("runs on while the nightly runs", [night(busy) - 5 * HOUR, night(busy) + minute * MINUTE + 30 * SECOND])
        special("ends while the nightly runs", [night(busy) + minute * MINUTE - 5 * HOUR], status_delay=5 * HOUR)
    special("trace the lake cannot hold", [night(2) - 4 * HOUR], trace_infinite=True)
    special("trace timestamp zero", [night(2) - 4 * HOUR], trace_timestamp_zero=True)
    special("ends in an error state", [night(2) - 4 * HOUR], final_status="ERROR_E")
    special("no JDL, no trace, ever", [night(2) - 4 * HOUR], jdl_delay=None, trace_delay=None)
    special("JDL that does not parse", [night(2) - 4 * HOUR], jdl_corrupt=True)
    special("trace without its timestamp", [night(2) - 4 * HOUR], trace_without_timestamp=True)
    return jobs


@dataclass
class Report:
    nightly_failures: dict[int, str] = field(default_factory=dict)
    retention_exits: dict[int, int] = field(default_factory=dict)
    #: nights on which retention complained about more jobs than it had to
    complaints: dict[int, str] = field(default_factory=dict)
    #: jobs of which one transaction deleted some rows and left others
    torn: list[str] = field(default_factory=list)
    #: rows that left PostgreSQL while the lake did not hold their final values
    lost: list[str] = field(default_factory=list)
    #: rows the lake lacks, or holds with other than final values, at the end
    wrong: list[str] = field(default_factory=list)
    deleted: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    #: rows whose job had been quiet for less than the retention period
    deleted_early: list[str] = field(default_factory=list)
    left_behind: list[int] = field(default_factory=list)

    def summary(self) -> str:
        return (
            f"nightly failures: {self.nightly_failures}\nretention exits: {self.retention_exits}\n"
            f"deleted from PostgreSQL: {dict(self.deleted)}, still there past retention: {self.left_behind}\n"
            f"deleted before the lake had the final values: {len(self.lost)}\n  " + "\n  ".join(self.lost[:12]) + "\n"
            f"deleted too early: {len(self.deleted_early)}, torn apart: {len(self.torn)}, "
            f"complaints without a reason: {self.complaints}\n"
            f"wrong or missing in the lake at the end: {len(self.wrong)}\n  " + "\n  ".join(self.wrong[:12])
        )


class Simulation:
    """Weeks of collector traffic with the real nightly and retention at 02:00.

    `skipped` nights do not run at all; `killed` maps a night to the point at
    which it dies (LocalLake.killed), `killed_retention` a night to the DELETE
    after which retention dies. In the night `failover` the primary is lost
    right after the nightly, and a replica three hours behind takes over; in the
    night `crash` it comes back by itself, without its last commits; in the
    night `busy` old jobs come back while retention runs. Every night all tables
    are vacuumed and frozen, before the nightly and again during retention.
    Retention runs every day, also after a night that failed: in production the
    workflow would not start it, so this is stricter.
    """

    def __init__(
        self,
        landing,
        lake,
        setattr_,
        *,
        seed,
        days,
        retention_days,
        per_day,
        failover,
        crash,
        busy,
        skipped=(),
        killed=None,
        killed_retention=None,
    ):
        self.landing, self.lake = landing, lake
        self.days, self.tick = days, 2 * HOUR
        self.retention_days, self.failover, self.crash = retention_days, failover, crash
        self.skipped, self.killed = set(skipped), dict(killed or {})
        self.killed_retention = dict(killed_retention or {})
        self.collector = Collector(landing, make_jobs(seed, days, per_day, retention_days, failover, crash, busy))
        self.datable_orphans = self.collector.leave_orphans()
        self.report = Report()
        self.env = {**landing.env, "RETENTION_DAYS": str(retention_days)}
        self._setattr = setattr_
        self._let_the_collector_go_on()
        clock = lambda: self.collector.clock.replace(tzinfo=timezone.utc)  # noqa: E731
        setattr_(retention, "_now", clock)
        setattr_(pipeline, "_now", clock)
        # small enough for several batches and slices a night, and for lookups in
        # several files, some of them without a hit
        setattr_(retention, "BATCH_SIZE", 7)
        setattr_(pipeline, "SLICE_ROWS", {"job_info": 4 * per_day // 3, "trace": per_day, "mon_jdls": per_day // 2})
        setattr_(lake_tables, "PARTITION_WIDTH", dict.fromkeys(lake_tables.PARTITION_WIDTH, 97 * 2 * per_day))

    def _let_the_collector_go_on(self) -> None:
        """The collector does not pause for the nightly or for retention. It
        gets one more minute between a slice's noting its position and reading
        the rows, whatever is left of eleven for each table after its last
        slice, and two in retention before each comparison of a table, that is
        between reading the rows and deleting them."""

        def with_more_traffic(function, before=0):
            def wrapped(*args, **kwargs):
                self.collector.advance(self.collector.clock + before * MINUTE)
                return function(*args, **kwargs)

            return wrapped

        load_table = pipeline._load_table

        def load_one_table(*args):
            started = self.collector.clock
            load_table(*args)
            self.collector.advance(max(self.collector.clock, started + 11 * MINUTE))

        self._setattr(pipeline, "_load_table", load_one_table)
        self._setattr(pipeline, "_rows_to_read", with_more_traffic(pipeline._rows_to_read, before=1))

        compare, whole_pass = with_more_traffic(retention.find_unverified, before=2), retention.run_retention_pass

        def find_unverified(*args):
            self._freeze()
            return compare(*args)

        def run_retention_pass(*args):
            self._results = whole_pass(*args)
            return self._results

        self._setattr(retention, "find_unverified", find_unverified)
        self._setattr(retention, "run_retention_pass", run_retention_pass)

    def _freeze(self) -> None:
        self.landing.execute("VACUUM (FREEZE) job_info")
        self.landing.execute("VACUUM (FREEZE) mon_jdls")
        self.landing.execute("VACUUM (FREEZE) trace")

    def run(self) -> Report:
        for n in range(1, self.days + 1):
            while self.collector.clock + self.tick < night(n):
                self.collector.advance(self.collector.clock + self.tick)
                if n in (self.failover, self.crash) and night(n) - self.tick <= self.collector.clock:
                    self.landing.server.copy_to_replica()
                    self._copy = copy.deepcopy(self.collector.ledger)
            self.collector.advance(night(n))
            self._freeze()
            self._nightly(n)
            if n == self.failover:
                self._lose_the_last_writes(self.landing.server.fail_over)
            if n == self.crash:
                self._lose_the_last_writes(self.landing.server.crash)
            self._retention(n)
        self._final_check()
        self.collector.close()
        return self.report

    def _nightly(self, n: int) -> None:
        self.lake.fresh_pod()
        if n in self.skipped:
            return
        if n in self.killed:
            if error := self.lake.killed(self.env, self.collector.clock, *self.killed[n]):
                self.report.nightly_failures[n] = error[:200]
            return
        try:
            pipeline.run_nightly(self.env)
        except Exception as exc:  # noqa: BLE001 - what a failed pod looks like from outside
            while exc.__cause__ is not None:
                exc = exc.__cause__
            self.report.nightly_failures[n] = f"{type(exc).__name__}: {' '.join(str(exc).split())[:300]}"

    def _lose_the_last_writes(self, how) -> None:
        next_id = "select pg_snapshot_xmax(pg_current_snapshot())::text::bigint"
        ((before,),) = self.landing.rows(next_id)
        self.landing.close()
        how()
        self.collector.reconnect()
        self.collector.ledger = self.collector.ledger.after_loss(self._copy, self._served())
        if how == self.landing.server.crash:
            # Really it is the last fraction of a second that is lost, and the
            # margin is half an hour. Here it is two hours, and the margin,
            # otherwise too small to notice, as much as was lost.
            ((after,),) = self.landing.rows(next_id)
            self._setattr(pipeline, "XID_SAFETY_MARGIN", pipeline.XID_SAFETY_MARGIN + before - after)

    def _retention(self, n: int) -> None:
        tables = ("job_info", "mon_jdls", "trace")
        before = {t: {j for (j,) in self.landing.rows(f"select job_id from {t}")} for t in tables}
        # What a deleted row must have in the lake is what was written by now:
        # a job may come back later in the same retention, with a new row.
        ledger = copy.deepcopy(self.collector.ledger)
        cutoff = self.collector.clock - self.retention_days * DAY
        self._results = {}
        if n in self.killed_retention:
            if error := self.lake.killed(self.env, self.collector.clock, "delete", self.killed_retention[n]):
                self.report.nightly_failures[n] = f"retention: {error[:200]}"
        else:
            try:
                self.report.retention_exits[n] = retention.run(self.env)
            except Exception as exc:  # noqa: BLE001
                self.report.nightly_failures.setdefault(n, f"retention: {type(exc).__name__}: {exc}"[:200])

        has_to_be_held = sum(
            job.held and job_id in ledger.job_info and ledger.job_info[job_id]["last_update"] < cutoff
            for job_id, job in self.collector.jobs.items()
        )
        unverified = sum(result.unverified for result in self._results.values())
        # Retention may refuse what is unsettled, until a nightly reads it again.
        at_most = has_to_be_held + len(ledger.unsettled)
        clean = self._results and n not in self.skipped | set(self.killed)
        if clean and not has_to_be_held <= unverified <= at_most:
            self.report.complaints[n] = f"{unverified} instead of {has_to_be_held}"

        gone = defaultdict(lambda: defaultdict(set))
        deleted = self.landing.rows("delete from sim.deleted returning tbl, job_id, last_update, txid")
        served = self._served() if deleted else None
        for table, job_id, last_update, txid in deleted:
            self.report.deleted[table] += 1
            gone[txid][job_id].add(table)
            if last_update and last_update >= cutoff:
                self.report.deleted_early.append(f"night {n}: {table} {job_id}, last event {last_update}")
        for jobs in gone.values():
            for job_id, from_tables in jobs.items():
                if from_tables != {t for t in tables if job_id in before[t]}:
                    self.report.torn.append(f"night {n}: {job_id} left {sorted(from_tables)}")
                for table in from_tables:
                    self.report.lost += [f"night {n}: {p}" for p in self._compare(table, job_id, served, ledger)]

    def _served(self) -> dict[str, dict[int, list[dict]]]:
        tables = {"job_info": "job_info", "mon_jdls": "mon_jdls_parsed", "trace": "trace"}
        out = {}
        for landing_table, lake_table in tables.items():
            by_job = out[landing_table] = {}
            for row in self.lake.rows(lake_table):
                by_job.setdefault(row["job_id"], []).append(row)
        return out

    def _compare(self, table: str, job_id: int, served, ledger: Ledger) -> list[str]:
        """Differences between the lake and what the collector last wrote."""
        expected = getattr(ledger, table)[job_id]
        label = f"{table} {job_id}"
        if note := job_id in self.collector.jobs and self.collector.jobs[job_id].note:
            label += f" ({note})"
        rows = served[table].get(job_id, [])
        if len(rows) == 1 and ledger.allows(table, job_id, rows[0]):
            return []
        if len(rows) != 1:
            return [f"{label}: {len(rows)} rows in the lake"]
        return [
            f"{label}: {column} is {rows[0].get(column)!r}, last written {expected[column]!r}"
            for column in differences(expected, rows[0])
        ]

    def _final_check(self) -> None:
        served, ledger = self._served(), self.collector.ledger
        for table in ("job_info", "mon_jdls", "trace"):
            written = getattr(ledger, table)
            for job_id in written:
                self.report.wrong += self._compare(table, job_id, served, ledger)
            unknown = set(served[table]) - set(written)
            self.report.wrong += [f"{table} {j}: in the lake, never written" for j in unknown]
        cutoff = self.collector.clock - self.retention_days * DAY
        here = "select job_id from job_info union select job_id from mon_jdls union select job_id from trace"
        self.report.left_behind = [
            job_id
            for (job_id,) in self.landing.rows(here)
            if job_id in self.datable_orphans
            or job_id in ledger.job_info
            and ledger.job_info[job_id]["last_update"] < cutoff
            and not self.collector.jobs[job_id].held
        ]
