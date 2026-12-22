"""The property the pipeline exists for, tested against a model of the real
collector (collector_sim.py):

  Every job, JDL and trace the collector ever wrote ends up in the lake with
  its final values, and nothing leaves PostgreSQL before the lake has them.

The short run is part of the normal test run. The long one (production's
14-day retention, 24 days, more jobs, four seeds) is marked `slow`:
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
    assert report.torn == []
    assert report.wrong == []
    assert report.nightly_failures == {}
    # Liveness. Without it, a retention that never deletes anything would pass.
    assert min(report.deleted[t] for t in ("job_info", "mon_jdls", "trace")) > 0
    assert report.left_behind == []
    # Retention may only complain about the jobs nobody can help, except on a
    # day whose nightly did not finish.
    assert report.complaints == {}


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
            failover=5,
            crash=10,
            busy=9,
            skipped={3},
            killed={
                4: ("commit", 1, "job_info"),
                5: ("slice", 1, "job_info"),  # a run that goes on after another is killed, too
                6: ("record", 1, "trace"),
                7: ("slice", 1, "mon_jdls"),
                8: ("commit", 1, "mon_jdls"),
                10: ("record", 1, "job_info"),
            },
            killed_retention={7: 2},
        )
    )


@pytest.mark.slow
@pytest.mark.parametrize("seed, margin, failover, crash", [(2, 0, 10, 20), (3, 500, 20, 9), (4, 0, 22, 7), (5, 0, 5, 11)])
def test_nothing_is_lost_in_24_days(landing, lake, monkeypatch, seed, margin, failover, crash):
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
            failover=failover,
            crash=crash,
            busy=18,
            skipped={4, 16, 17},
            killed={
                6: ("commit", 1, "job_info"),
                7: ("slice", 1, "job_info"),
                **({failover: ("slice", 2, "job_info")} if seed % 2 else {}),  # the rest comes from the new primary
                9: ("record", 1, "trace"),
                12: ("commit", 1, "mon_jdls"),
                13: ("slice", 2, "mon_jdls"),
                14: ("files", 2, "job_info"),
                19: ("commit", 2, "trace"),
                21: ("record", 2, "mon_jdls"),
            },
            killed_retention={22: 5},
        )
    )
