"""The property the pipeline exists for, tested against a model of the real
collector (collector_sim.py):

  Every job, JDL and trace the collector ever wrote ends up in the lake with
  its final values, and nothing leaves PostgreSQL before the lake has them.

The short run is part of the normal test run. The long one (production's
14-day retention, 24 days, more jobs, two seeds) is marked `slow`:
`pytest -m slow`; CI runs both on every pull request.
"""

from __future__ import annotations

import pytest

from alice_ingest import pipeline
from collector_sim import Simulation


def check(sim: Simulation) -> None:
    report = sim.run()
    print(report.summary())
    assert report.lost == []
    assert report.deleted_early == []
    assert report.wrong == []
    assert report.nightly_failures == {}
    # Liveness. Without it, a retention that never deletes anything would pass.
    assert min(report.deleted[t] for t in ("job_info", "mon_jdls", "trace")) > 0
    assert report.left_behind == {"job_info": 0, "mon_jdls": 0, "trace": 0}
    # Retention may only complain on a day whose nightly did not finish.
    complained = {n for n, code in report.retention_exits.items() if code}
    assert complained <= sim.skipped | set(sim.killed)


def test_nothing_is_lost(landing, lake, monkeypatch):
    check(
        Simulation(
            landing,
            lake,
            monkeypatch.setattr,
            seed=1,
            days=11,
            retention_days=4,
            per_day=6,
            skipped={3},
            killed={4: 1, 6: 2, 8: 3},
        )
    )


@pytest.mark.slow
@pytest.mark.parametrize("seed, margin", [(2, 0), (3, 500)])
def test_nothing_is_lost_in_24_days(landing, lake, monkeypatch, seed, margin):
    # A margin (pipeline.py) makes every nightly read some rows a second time.
    monkeypatch.setattr(pipeline, "XID_SAFETY_MARGIN", margin)
    check(
        Simulation(
            landing,
            lake,
            monkeypatch.setattr,
            seed=seed,
            days=24,
            retention_days=14,
            per_day=25,
            skipped={4, 16, 17},
            killed={6: 1, 9: 2, 12: 3, 19: 2, 21: 1},
        )
    )
