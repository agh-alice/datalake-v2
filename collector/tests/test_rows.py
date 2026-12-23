"""The rows are the collector's, whatever a JDL or a trace contains; and no job is asked about for ever."""

from __future__ import annotations

import collections
import os
import shutil
import subprocess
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
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 120, 8, faster, ["-Djava.security.manager=Guard", f"-Dguard.log={guard}"])
    fine = [j for j in jobs if j.trouble not in world.HOPELESS]

    for job in later:  # one now and then: tries count only while others get answers
        landing.execute(add, ([job.id],))
        time.sleep(0.4)

    def all_there():
        return landing.rows("SELECT count(*) FROM job_info WHERE jdl_set AND trace_set AND status IS NOT NULL")[0][0] >= len(fine)

    rig.wait_for(all_there, 60)
    hopeless = [sum(j.trouble in t for j in jobs) for t in ({"no jdl", "bad jdl", "hangup"}, {"no end", "hangup"})]
    rig.wait_for(lambda: [fetcher.metrics()[f'job_details_jobs_given_up{{kind="{k}"}}'] for k in ("jdl", "trace")] == hopeless, 30)
    check_metrics(fetcher.page("metrics"))
    asked_so_far = len(stub.requests())
    time.sleep(3)  # 15 minutes in fast motion
    fetcher.kill()
    # The probe that watches the collector goes by its HOT updates (mlclient.yaml): the fetcher must not make any.
    landing.execute("SELECT pg_stat_force_next_flush()")
    ((updates, hot),) = landing.rows("SELECT n_tup_upd, n_tup_hot_upd FROM pg_stat_user_tables WHERE relname = 'job_info'")
    assert updates > 3 * 1980 and hot == 0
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


def check_metrics(text: str) -> None:
    """The format: one block per family, its buckets in order, and what Prometheus's own check finds. That needs promtool,
    which CI installs; elsewhere it may be missing."""
    names = [line.split("{")[0].split(" ")[0].removesuffix("_bucket").removesuffix("_sum").removesuffix("_count") for line in text.splitlines() if not line.startswith("#")]
    blocks = [n for i, n in enumerate(names) if i == 0 or names[i - 1] != n]
    for kind in ("jdl", "trace", "status"):
        limits = [line.split('le="')[1].split('"')[0] for line in text.splitlines() if f'answer_seconds_bucket{{kind="{kind}"' in line]
        assert limits == sorted(limits, key=lambda x: float(x.replace("+Inf", "inf"))) and limits[-1] == "+Inf", limits
    assert len(blocks) == len(set(blocks)), blocks
    promtool = shutil.which("promtool")
    if promtool is None:
        assert os.environ.get("REQUIRE_PROMTOOL") != "1", "promtool not on PATH"
        return
    result = subprocess.run([promtool, "check", "metrics"], input=text, capture_output=True, text=True)
    assert result.returncode == 0 and not result.stderr, result.stderr
