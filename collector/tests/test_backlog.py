"""With a million jobs waiting, as in production on 2026-12-23, and with five: a day at five times that load. To pass them all
takes a while, every few seconds, and meanwhile the questions have to go on: they stopped for up to a second each time."""

from __future__ import annotations

import time

import pytest
import rig
import world

RATE, CONNECTIONS = 120, 8
FASTER = 4  # the jobs are passed every 1.25 seconds


@pytest.mark.parametrize("millions", [1, 5])
def test_the_questions_go_on_with_millions_waiting(image, key, server, landing, tmp_path, millions):
    landing.execute(
        "INSERT INTO job_info (job_id, site, jdl_set, trace_set, last_update) SELECT 3500000000 + i, 'Made-Up', i % 2 = 0, i % 2 = 1, "
        f"now() - interval '6 min' - random() * interval '22 hours' FROM generate_series(1, {millions} * 1000000) i"
    )
    landing.execute("VACUUM ANALYZE job_info")
    stub = rig.Stub(image, key, world.make(1, time.time() - 3600, 1, (10, 20), troubles={}), tmp_path)
    stub.tell("everybody yes")
    # the heap of the pod, which has 3 GiB; it keeps 600 MB of them for traces
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "fetcher", RATE, CONNECTIONS, FASTER, ["-Xmx2g"])
    rig.wait_for(lambda: "at full speed" in fetcher.log.read_text(), 120)
    waiting = rig.wait_for(lambda: sum(n for name, n in fetcher.metrics().items() if "jobs_waiting" in name), 60)
    begin, cpu = time.time(), fetcher.cpu_seconds()
    time.sleep(30)
    end, cpu = time.time(), fetcher.cpu_seconds() - cpu
    memory = fetcher.most_memory_mb()
    fetcher.kill()
    at = [r.at for r in stub.requests() if begin <= r.at < end]
    stub.stop()
    gaps = [b - a for a, b in zip(at, at[1:])]
    pauses = [g for g in gaps if g > 0.1]
    rate, most = len(at) / (end - begin), RATE / 1.05
    print(
        f"{waiting / 1e6:.1f} million wait: {rate:.1f} requests a second of {most:.1f}; {len(pauses)} pauses over 0.1 s, together {100 * sum(pauses) / (end - begin):.1f}% "
        f"of the time, the longest gap {1000 * max(gaps):.0f} ms; {cpu / (end - begin):.2f} CPUs, at most {memory} MB"
    )
    assert waiting > 0.98e6 * millions
    assert sum(pauses) < 0.03 * (end - begin)
    assert rate > 0.95 * most
    assert memory < 2400
