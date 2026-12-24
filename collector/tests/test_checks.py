"""8% of the jobs end in another state than DONE (production, 2026-12-23). They are asked about again although they have their
trace, because anybody may start them again; and many jobs still run when they are first asked about, five minutes after their
last report. When the fetcher has run for a day, both kinds stand in the same line, the newest first, and the first kind can
fill all questions about the status there are."""

from __future__ import annotations

import collections
import dataclasses
import random
import time

import rig
import world

FASTER = 10  # five minutes are 30 seconds here
FAILED, LACKING = 50_000, 1000


def test_traces_do_not_wait_for_those_that_lack_nothing(image, key, server, landing, tmp_path):
    rng = random.Random(1)
    first = world.FIRST_ID
    template = dataclasses.replace(world.make(1, time.time() - 3600, 1, (10, 20), troubles={})[0], id=1, status="ERROR_E")  # what the stub says about the failed ones
    begin = time.time()
    lacking = []
    for i, job in enumerate(world.make(LACKING, begin - 600, 1, (10, 20), troubles={})):
        # 3 to 10 minutes from the last report to the end
        lacking.append(dataclasses.replace(job, id=first + 100 * i + 1, status="DONE" if i % 12 else "ERROR_E", start=begin - 600, end=begin + rng.uniform(18, 60)))
    stub = rig.Stub(image, key, [template, *lacking], tmp_path)
    stub.tell("everybody yes")
    landing.execute(
        "INSERT INTO job_info (job_id, site, jdl_set, trace_set, status, last_update) "
        # found soon after their last report, as when the fetcher has been running all the time
        f"SELECT {first} + 2 * i, 'Made-Up', true, true, 'ERROR_E', now() - interval '35 s' - random() * interval '20 s' FROM generate_series(1, {FAILED}) i"
    )
    landing.execute("INSERT INTO job_info (job_id, site, jdl_set) SELECT unnest(%s), 'Made-Up', true", ([j.id for j in lacking],))
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", 120, 8, FASTER)
    time.sleep(max(0, begin + 90 - time.time()))  # 15 minutes after the last reports
    ((traces, finished),) = landing.rows("SELECT count(*) FILTER (WHERE trace_set), count(*) FILTER (WHERE status IN ('DONE', 'ERROR_E')) FROM job_info WHERE job_id % 2 = 1")
    time.sleep(15)
    fetcher.kill()
    questions = [r for r in stub.requests() if r.kind == "GetPS"]
    asked = collections.Counter(job for r in questions for job in r.jobs)
    ours = {j.id for j in lacking}
    times = [r.at for r in questions]
    print(
        f"{traces} of {LACKING} traces and {finished} final states a quarter of an hour after the last report; {len(questions)} questions about the status, for "
        f"{sum(n for job, n in asked.items() if job in ours)} statuses of those that lacked a trace and {sum(n for job, n in asked.items() if job not in ours)} of the others"
    )
    assert traces >= 0.99 * LACKING
    assert not asked.keys() - ours, "they have an hour, which is six minutes here"
    assert rig.busiest(times, 60 / FASTER) <= 31, "no more than every two seconds"
