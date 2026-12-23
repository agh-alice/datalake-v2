"""The acceptance test: a day's troubles in five minutes, at five times the load of generation 1.

40 new jobs a second for 150 seconds, a server 45 ms away, and one trouble after the other. All waiting times are six
times shorter than in reality (`FASTER`), so the seven minutes a job may take are 70 seconds here. Rates are not
scaled: the limit is the one planned for that load.
"""

from __future__ import annotations

import collections
import contextlib
import json
import os
import threading
import time

import psycopg2
import rig
import world

FASTER = 6
RATE, CONNECTIONS = 120, 8
PER_SECOND, SECONDS = 40, 150
REPORT_EVERY = 120 / FASTER  # a running job is heard of every two minutes
ALLOWED = 7 * 60 / FASTER
WRITE = 0.05  # what a write to the database takes, not scaled either


class Collector(threading.Thread):
    """Records the jobs as the collector does: one upsert per report. Notes which reports the database has taken."""

    def __init__(self, landing, jobs):
        super().__init__(daemon=True)
        self.landing = landing
        self.due = collections.deque(sorted((t, j.id) for j in jobs for t in j.reports(REPORT_EVERY)))
        self.last_report: dict[int, float] = {}
        self.problem = None

    def run(self):
        conn = None
        while self.due:
            now = time.time()
            batch = []
            while self.due and self.due[0][0] <= now:
                batch.append(self.due.popleft())
            while batch:
                try:
                    conn = conn or self.landing.connect()
                    conn.cursor().execute(
                        "INSERT INTO job_info (job_id, site) SELECT DISTINCT unnest(%s), 'Made-Up' ON CONFLICT (job_id) DO UPDATE SET last_update = now()",
                        ([job for _, job in batch],),
                    )
                    self.last_report.update({job: time.time() for _, job in batch})
                    batch = []
                except psycopg2.Error:
                    with contextlib.suppress(Exception):
                        conn.close()
                    conn = None
                    time.sleep(0.2)
            time.sleep(0.1)


class Watch(threading.Thread):
    """Notes when each job was first seen with all its details, by asking the database, not the fetcher."""

    COMPLETE = "SELECT job_id FROM job_info WHERE jdl_set AND trace_set AND status IN ('DONE', 'DONE_WARN', 'ERROR_E', 'ERROR_V', 'EXPIRED', 'KILLED')"

    def __init__(self, landing):
        super().__init__(daemon=True)
        self.landing = landing
        self.complete: dict[int, float] = {}
        self.stopped = False

    def run(self):
        conn = None
        while not self.stopped:
            with contextlib.suppress(psycopg2.Error):
                conn = conn if conn and not conn.closed else self.landing.connect()
                cur = conn.cursor()
                cur.execute(self.COMPLETE)
                now = time.time()
                for (job,) in cur.fetchall():
                    self.complete.setdefault(job, now)
            time.sleep(0.5)


def test_acceptance(image, key, server, landing, tmp_path):
    begin = time.time() + 3
    jobs = world.make(PER_SECOND * SECONDS, begin, PER_SECOND, (20, 60), again_after=20)
    stub = rig.Stub(image, key, jobs, tmp_path)
    collector, watch = Collector(landing, jobs), Watch(landing)
    road = rig.SlowRoad(server, WRITE)

    def fetcher(name):
        return rig.Fetcher(image, key, stub.port, landing, tmp_path, name, RATE, CONNECTIONS, FASTER, road=road)

    events = []

    def at(second, what):
        time.sleep(max(0, begin + second - time.time()))
        events.append((second, what))

    one = fetcher("one")
    collector.start()
    watch.start()
    at(10, "a second fetcher, with the same limit")
    two = fetcher("two")
    at(45, "answers take five times as long")
    stub.tell("delay 225")
    at(53, "and are fast again")
    stub.tell("delay 45")
    at(65, "all connections break, and for five seconds every tenth question breaks one")
    stub.tell("breaks 0.1")
    stub.tell("drop")
    at(70, "no more breaks")
    stub.tell("breaks 0")
    at(80, "every twentieth answer is an error")
    stub.tell("errors 0.05")
    at(85, "no more errors")
    stub.tell("errors 0")
    at(95, "the first fetcher is killed; the second takes over")
    one.kill()
    at(98, "the first is started again")
    one = fetcher("one")
    at(110, "and killed again, so that the other one has to cope alone")
    one.kill()
    at(122, "the database fails over to a replica that lacks the last moments")
    server.copy_to_replica()
    server.fail_over()
    landing.close()
    at(140, "CERN takes no connections and drops those it has")
    stub.tell("refuse yes")
    stub.tell("drop")
    at(145, "CERN is back")
    stub.tell("refuse no")
    at(155, "40 seconds of measuring what it needs")
    cpu = two.cpu_seconds()
    at(195, "measured")
    cpu = (two.cpu_seconds() - cpu) / 40

    fine = [j for j in jobs if j.trouble not in world.HOPELESS and j.trouble != "again"]
    last = max(j.reports(REPORT_EVERY)[-1] for j in jobs)
    at(last - begin + ALLOWED + 10, "the end")
    finished = time.time()
    watch.stopped = True
    metrics = two.metrics()
    memory = two.most_memory_mb()
    two.kill()
    ours = rig.rows(landing)
    requests = stub.requests()
    stub.stop()

    # --- the measurements, before anything can fail
    recorded = [j for j in fine if j.id in ours["job_info"]]
    waited = sorted(watch.complete.get(j.id, float("inf")) - collector.last_report[j.id] for j in recorded)
    share = sum(w <= ALLOWED for w in waited) / len(waited)
    asks = collections.Counter((r.kind, job) for r in requests for job in r.jobs)
    questions = collections.Counter(r.kind for r in requests)
    open_at_once = most_connections(requests)
    result = {
        "jobs": len(jobs),
        "not recorded, lost in the failover before their next report": len(fine) - len(recorded),
        "complete in time": round(100 * share, 2),
        "real minutes after the last report, at 50/90/99/99.9%": [round(waited[int(len(waited) * q)] * FASTER / 60, 1) for q in (0.5, 0.9, 0.99, 0.999)],
        "limit": RATE,
        "most requests in any second": rig.busiest([r.at for r in requests]),
        "most connections": open_at_once,
        "requests": dict(questions),
        "requests per job": round(len(requests) / len(jobs), 2),
        "most questions about one job": {k: max(n for (kind, _), n in asks.items() if kind == k) for k in ("GetJDL", "GetTraceLog", "GetPS")},
        "asked again for a JDL or trace": sum(n - 1 for (kind, job), n in asks.items() if kind != "GetPS" and n > 1),
        "CPUs in use, most memory in MB (heap limit 1 GB)": [round(cpu, 2), memory],
        "events": events,
    }
    print(json.dumps(result, indent=1))
    if os.environ.get("RESULT"):
        with open(os.environ["RESULT"], "w") as f:
            json.dump(result, f, indent=1)

    # 1. the limit, by what arrived at the server; new connections count
    assert result["most requests in any second"] <= RATE
    assert open_at_once <= CONNECTIONS
    # 2. the rows
    collectors = rig.collectors_own_rows(image, key, server, jobs[::4] + [j for i, j in enumerate(jobs) if j.trouble and i % 4], tmp_path)
    different = {}
    for table in ours:
        for job in collectors[table].keys() & {j.id for j in recorded}:
            if ours[table].get(job) != collectors[table][job]:
                different[table, job] = ours[table].get(job), collectors[table][job]
    assert not different, f"{len(different)} of the rows compared, such as {next(iter(different.items()))}"
    assert not ours["mon_jdls"].keys() - ours["job_info"].keys() and not ours["trace"].keys() - ours["job_info"].keys()
    # 3. in time
    assert share >= 0.99
    assert metrics['job_details_jobs_waiting{kind="jdl",backlog="false"}'] <= 60  # hopeless ones
    # 4. nobody is asked about for ever: test_rows.py waits until they are given up
    most = result["most questions about one job"]
    assert max(most["GetJDL"], most["GetTraceLog"]) <= 10, "five tries, and five more after a restart"
    assert most["GetPS"] <= 20, "asked about with others, at growing intervals"
    # 5. a job that failed, was started again and ended well; those are looked for every ten minutes only
    again = [j.id for j in jobs if j.trouble == "again" and j.second_run[1] + (5 + 10 + 1) * 60 / FASTER < finished]
    assert len(again) >= 2 and all(ours["job_info"][j][2] == "DONE" for j in again)


def most_connections(requests) -> int:
    """How many were in use at once, each from its opening to its last question."""
    used: dict[int, list[float]] = {}
    changes = []
    for r in requests:
        if r.kind == "connect" and r.connection in used:  # a port used again
            changes += [(used[r.connection][0], 1), (used[r.connection][1], -1)]
            del used[r.connection]
        used.setdefault(r.connection, [r.at, r.at])[1] = r.at
    for first, last in used.values():
        changes += [(first, 1), (last, -1)]
    most = now = 0
    for _, change in sorted(changes):
        now += change
        most = max(most, now)
    return most
