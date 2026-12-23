"""The rows are the collector's, whatever a JDL or a trace contains; and no job is asked about for ever."""

from __future__ import annotations

import collections
import time

import rig
import world


def test_rows_are_what_the_collector_writes(image, key, server, landing, tmp_path):
    """2,000 ended jobs: once with the fetcher, once with the collector's own loops. Every row is compared, as text."""
    faster = 300  # 5 tries take 85 minutes
    jobs = world.make(2000, time.time() - 3600, 1, (10, 20), again_after=1)
    stub = rig.Stub(image, key, jobs, tmp_path)
    stub.tell("delay 5")
    add = "INSERT INTO job_info (job_id, site, last_update) SELECT unnest(%s), 'Made-Up', now() - interval '20 min'"
    first, later = jobs[:1850], jobs[1850:]
    landing.execute(add, ([j.id for j in first],))
    before = landing.rows("SELECT job_id, last_update FROM job_info")
    guard = tmp_path / "guard.log"
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 1000, 4, faster, ["-Djava.security.manager=Guard", f"-Dguard.log={guard}"])
    fine = [j for j in jobs if j.trouble not in world.HOPELESS]

    for job in later:  # one now and then: tries count only while others get answers
        landing.execute(add, ([job.id],))
        time.sleep(0.2)

    def all_there():
        return landing.rows("SELECT count(*) FROM job_info WHERE jdl_set AND trace_set AND status IS NOT NULL")[0][0] >= len(fine)

    rig.wait_for(all_there, 60)
    given_up = [fetcher.metrics()[f'job_details_jobs_given_up{{kind="{k}"}}'] for k in ("jdl", "trace")]
    assert given_up == [sum(j.trouble in t for j in jobs) for t in ({"no jdl", "bad jdl", "hangup"}, {"no end", "hangup"})]
    asked_so_far = len(stub.requests())
    time.sleep(3)  # 15 minutes in fast motion
    fetcher.kill()
    ours = rig.rows(landing)
    collectors = rig.collectors_own_rows(image, key, server, jobs, tmp_path)

    # Two kinds of trouble were not made for the collector: its client would try a job where the server hangs up six times,
    # and it asks for one status at a time, in a way that has an answer here.
    skip = {j.id for j in jobs if j.trouble in ("hangup", "garbage")}
    for table in ours:
        a = {i: r for i, r in ours[table].items() if i not in skip}
        b = {i: r for i, r in collectors[table].items() if i not in skip}
        assert a.keys() == b.keys(), table
        different = {i: (a[i], b[i]) for i in a if a[i] != b[i]}
        assert not different, f"{table}: {len(different)} rows, such as {next(iter(different.items()))}"
    assert len(ours["mon_jdls"]) > 1980 and len(ours["trace"]) > 1980

    # never touched: the ingest goes by it after a failover
    after = dict(landing.rows("SELECT job_id, last_update FROM job_info"))
    assert all(after[job] == t for job, t in before)
    # the library has a way of its own to CERN's web server, LDAP and monitoring
    assert not guard.exists(), guard.read_text()

    # Nobody is asked about for ever.
    asks = collections.Counter((r.kind, job) for r in stub.requests() for job in r.jobs)
    troubles = {j.id: j.trouble for j in jobs}
    for trouble, kind in {"no jdl": "GetJDL", "bad jdl": "GetJDL", "hangup": "GetJDL", "no end": "GetTraceLog", "garbage": "GetPS"}.items():
        times = [asks[kind, i] for i, t in troubles.items() if t == trouble]
        # a status that cannot be read is asked for again after the trace
        assert times and all(5 <= n <= (15 if trouble == "garbage" else 5) for n in times), (trouble, times)
    assert not {k: n for k, n in asks.items() if n > 5 and k[0] != "GetPS"}
    # what goes on is the hourly check whether a failed job was started again
    later = stub.requests()[asked_so_far:]
    assert {r.kind for r in later} <= {"GetPS", "connect"}
