"""`check-freshness`: do the descriptions of the newest jobs say anything? Real
loads into a real lake; the statements are answered as in test_completeness.py."""

from __future__ import annotations

import pytest
from test_completeness import Trino, check, job
from test_ingest import JDL, clock, nightly  # noqa: F401  (clock: autouse)

from alice_ingest import descriptions

UNREADABLE = "not a JDL"
EMPTY = '{\\"User\\": \\"somebody\\"}'  # readable, with neither TTL nor Executable


@pytest.fixture
def trino(landing, lake):
    return Trino(landing, lake)


def described(landing, job_id, jdl):
    """A finished job with this description."""
    job(landing, job_id)
    landing.execute("UPDATE mon_jdls SET full_jdl = %s WHERE job_id = %s", (jdl, job_id))


def test_good_descriptions_are_counted_and_nothing_is_red(landing, lake, trino, monkeypatch, capsys):
    for job_id in (1, 2, 3):
        job(landing, job_id)
    nightly(landing, lake)
    assert check(trino, monkeypatch) == 0
    assert "DESCRIPTIONS newest_ids=2000000 jdls=3 unreadable=0 empty=0\n" in capsys.readouterr().out


@pytest.mark.parametrize(
    "jdl, found, fault",
    [
        (UNREADABLE, "unreadable=12 empty=0 unreadable_job_ids=12,11,10,9,8", "cannot be read"),
        (EMPTY, "unreadable=0 empty=12 empty_job_ids=12,11,10,9,8", "are empty"),
    ],
)
def test_a_night_of_bad_ones_is_red(landing, lake, trino, monkeypatch, capsys, jdl, found, fault):
    for job_id in range(1, 13):
        described(landing, job_id, jdl)
    nightly(landing, lake)  # a lake that has never had a column for TTL or Executable
    assert check(trino, monkeypatch) == 1
    out = capsys.readouterr().out
    assert f"DESCRIPTIONS newest_ids=2000000 jdls=12 {found}\n" in out
    assert f"FRESHNESS CHECK FAILED: 12 of the 12 newest job descriptions {fault} (" in out


def test_one_of_the_two_fields_is_enough(landing, lake, trino, monkeypatch, capsys):
    for job_id in range(1, 13):
        described(landing, job_id, '{\\"Executable\\": \\"/bin/true\\"}')
    job(landing, 13)  # with a TTL only
    nightly(landing, lake)
    assert check(trino, monkeypatch) == 0
    assert "jdls=13 unreadable=0 empty=0\n" in capsys.readouterr().out


def test_one_odd_description_of_twenty_is_not_a_red_night(landing, lake, trino, monkeypatch, capsys):
    for job_id in range(1, 20):
        job(landing, job_id)
    described(landing, 20, UNREADABLE)
    nightly(landing, lake)
    assert check(trino, monkeypatch) == 0
    assert "jdls=20 unreadable=1 empty=0 unreadable_job_ids=20\n" in capsys.readouterr().out


def test_good_old_rows_do_not_hide_a_new_fault(landing, lake, trino, monkeypatch, capsys):
    """Of the whole table the twelve are 0.6%. Of the newest job ids they are all."""
    landing.execute(
        "INSERT INTO mon_jdls (job_id, LPMJobTypeID, full_jdl) SELECT i, '1', %s FROM generate_series(1, 2000) i",
        (JDL % 1,),
    )
    for job_id in range(3_000_001, 3_000_013):
        described(landing, job_id, UNREADABLE)
    nightly(landing, lake)
    assert check(trino, monkeypatch) == 1
    assert "jdls=12 unreadable=12 empty=0 " in capsys.readouterr().out


@pytest.mark.parametrize(
    "jdls, bad, red",
    [(0, 0, False), (20, 1, False), (20, 10, False), (20, 11, True), (10_000, 100, False), (10_000, 101, True)],
)
def test_red_above_one_in_a_hundred_and_more_than_ten(jdls, bad, red):
    for found in (descriptions.Descriptions(jdls, bad, 0), descriptions.Descriptions(jdls, 0, bad)):
        assert bool(found.faults) is red
