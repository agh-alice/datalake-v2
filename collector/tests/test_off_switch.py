"""The collector without its loops, against the real one with them (conftest.py, two_collectors)."""

from __future__ import annotations

import collections
import time


def test_the_collector_runs_and_asks_for_no_details(two_collectors):
    time.sleep(max(0, two_collectors.started + 330 - time.time()))  # its first loop begins after 5 minutes
    kinds = {}
    for main in ("SimpleClient", "CollectorWithoutLoops"):
        collector = getattr(two_collectors, main)
        assert collector.process.poll() is None, collector.log
        assert "Jini client subscribed to predicates" in collector.log.read_text(), collector.log
        kinds[main] = collections.Counter(r.kind for r in collector.stub.requests())
    print(kinds)
    assert kinds["SimpleClient"]["GetJDL"] == two_collectors.jobs, "the control: this is what the switch prevents"
    # At its start it opens a connection and asks for a directory of its user, whatever its loops do.
    assert set(kinds["CollectorWithoutLoops"]) <= {"connect", "LFNfromString"}
    # CERN was promised a number of connections for the fetcher: this one must not stay open beside them.
    assert two_collectors.CollectorWithoutLoops.stub.most_connections(time.time()) == 0
