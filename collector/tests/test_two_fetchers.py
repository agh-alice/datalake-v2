"""Two fetchers never ask at the same time: not when the database fails over, nor when it vanishes without a word, nor
when one of them is frozen. CERN has been promised one limit, so everything is counted over both, at the server."""

from __future__ import annotations

import signal
import time

import pytest
import rig
import world

RATE, CONNECTIONS = 60, 4
FASTER = 5  # a lease is 3 seconds here


def fails_over(server, road, first):
    server.fail_over()


def vanishes(server, road, first):
    """For the first fetcher only: its packets get lost from now on, both ways. The second one sees a clean failover."""
    road.cut = True
    server.fail_over()


def freezes(server, road, first):
    """The first fetcher stands still, as in a very long pause of its node, while the database fails over. It cannot hang
    up in that state: its connections stay open, and silent. But it must do so, and ask nothing, the moment it wakes up."""
    first.process.send_signal(signal.SIGSTOP)
    server.fail_over()
    time.sleep(8)
    first.process.send_signal(signal.SIGCONT)
    return time.time() + 1


@pytest.mark.parametrize("what", [fails_over, vanishes, freezes])
def test_the_limit_holds_for_both_together(image, key, server, landing, tmp_path, what):
    jobs = world.make(6000, time.time() - 3600, 5, (10, 20), troubles={})
    landing.execute("INSERT INTO job_info (job_id, site, last_update) SELECT unnest(%s), 'Made-Up', now() - interval '20 min'", ([j.id for j in jobs],))
    stub = rig.Stub(image, key, jobs, tmp_path)
    roads = [rig.SlowRoad(server, 0), rig.SlowRoad(server, 0)]
    first = rig.Fetcher(image, key, stub.port, landing, tmp_path, "first", RATE, CONNECTIONS, FASTER, road=roads[0])
    rig.wait_for(lambda: "at full speed" in first.log.read_text(), 60)
    second = rig.Fetcher(image, key, stub.port, landing, tmp_path, "second", RATE, CONNECTIONS, FASTER, road=roads[1])
    rig.wait_for(lambda: "another fetcher is at work" in second.log.read_text(), 30)
    server.copy_to_replica()

    begin = time.time()
    settled = what(server, roads[0], first) or 0
    landing.close()
    time.sleep(20)
    roads[0].cut = False  # and later the network is back
    time.sleep(10)
    first.kill()
    second.kill()

    requests = [r.at for r in stub.requests() if r.at >= begin]
    busiest, most = rig.busiest([r.at for r in stub.requests()]), stub.most_connections(settled)
    pause = max(b - a for a, b in zip([begin, *requests], [*requests, time.time()]))
    print(f"{what.__name__}: at most {busiest} requests in any second (limit {RATE}) and {most} connections (limit {CONNECTIONS}); nobody asked for {pause:.1f} s")
    assert busiest <= RATE
    assert most <= CONNECTIONS
    assert len(requests) > 10 * RATE * 0.5, "one of them went on"


def test_an_answer_from_before_replaces_nothing(image, key, server, landing, tmp_path):
    """A status is under way when the first fetcher loses the database. When it is back, somebody else is at work, and
    has written a newer one."""
    (job,) = world.make(1, time.time() - 3600, 1, (90_000, 90_000), troubles={})  # it is still running
    landing.execute("INSERT INTO job_info (job_id, site, last_update) VALUES (%s, 'Made-Up', now() - interval '20 min')", (job.id,))
    stub = rig.Stub(image, key, [job], tmp_path)
    stub.tell("delay 2000")
    road = rig.SlowRoad(server, 0)
    fetcher = rig.Fetcher(image, key, stub.port, landing, tmp_path, "first", RATE, CONNECTIONS, FASTER, road=road)
    rig.wait_for(lambda: any(r.kind == "GetPS" for r in stub.requests()), 30)
    road.cut = True  # the database does not notice, so the lock stays where it is, as if another one had it
    landing.execute("UPDATE job_info SET status = 'ERROR_E' WHERE job_id = %s", (job.id,))
    time.sleep(8)
    road.cut = False
    rig.wait_for(lambda: "another fetcher is at work" in fetcher.log.read_text(), 30)
    time.sleep(8)
    fetcher.kill()
    assert landing.rows("SELECT status FROM job_info") == [("ERROR_E",)]
    assert "not written" in fetcher.log.read_text()
