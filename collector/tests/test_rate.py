"""Requests and writes do not wait for each other."""

from __future__ import annotations

import time

import rig
import world


def rate(image, key, server, tmp_path, name, write_takes: float, limit, connections) -> float:
    """Requests a second at full speed, with more to ask than there is time for."""
    jobs = world.make(4000, time.time() - 3600, 2, (10, 20), troubles={})
    stub = rig.Stub(image, key, jobs, tmp_path, f"stub-{name}")
    with server.database() as landing:
        rig.psql(landing, rig.INDEXES)
        landing.execute("INSERT INTO job_info (job_id, site, last_update) SELECT unnest(%s), 'Made-Up', now() - interval '20 min'", ([j.id for j in jobs],))
        road = rig.SlowRoad(server, write_takes)
        fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, name, limit, connections, 30, road=road)
        rig.wait_for(lambda: "at full speed" in fetcher.log.read_text(), 60)
        time.sleep(2)
        begin, rows = time.time(), landing.rows("SELECT (SELECT count(*) FROM mon_jdls) + (SELECT count(*) FROM trace)")[0][0]
        time.sleep(10)
        end, rows = time.time(), landing.rows("SELECT (SELECT count(*) FROM mon_jdls) + (SELECT count(*) FROM trace)")[0][0] - rows
        fetcher.kill()
    asked = sum(begin <= r.at < end for r in stub.requests()) / (end - begin)
    stub.stop()
    print(f"{connections} connections, a write takes {1000 * write_takes:.0f} ms: {asked:.1f} requests and {rows / (end - begin):.1f} rows a second")
    assert rows / (end - begin) > 0.85 * asked, "the rows keep up"
    return asked


def test_a_slow_database_does_not_slow_down_the_requests(image, key, server, tmp_path):
    fast = rate(image, key, server, tmp_path, "one-fast", 0, 1000, 1)
    slow = rate(image, key, server, tmp_path, "one-slow", 0.05, 1000, 1)
    assert slow > 0.93 * fast  # with the write before the next question, as in the collector, it would be half
    assert rate(image, key, server, tmp_path, "eight", 0.05, 120, 8) > 0.9 * 120
