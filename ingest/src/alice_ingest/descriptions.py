"""Whether the job descriptions of the newest jobs say anything: the part of
`check-freshness` that asks about content. The comparison with `landing`
(completeness.py) finds rows that are missing, not rows that are empty. A parser
that stops understanding descriptions leaves every row in place: the rehearsal
on production's data in July 2026 could read none of 146,896 (jdl.py), and
generation 1 served rows holding nothing but the job_id for months.

Asked of the newest job ids only and not of the whole table: a fault that begins
tonight must not be hidden by millions of good rows from before.
"""

from __future__ import annotations

from dataclasses import dataclass

from alice_ingest.views import CATALOG, SOURCE_SCHEMA

TABLE = f"{CATALOG}.{SOURCE_SCHEMA}.mon_jdls_parsed"
NEWEST_ID = f"SELECT max(job_id) FROM {TABLE}"
# How many job ids, from the newest down, are asked about: a day or two of jobs.
NEWEST_IDS = 2_000_000
# A night is red above this share of them: today it is 0, and a fault of this kind takes nearly all.
RED_SHARE = 0.01
# ... and only above this many: a young lake, or kind's, has so few that one odd description is 5%.
RED_AT_LEAST = 10
# A readable description with neither says nothing about its job: on 27 December 2026 not one of
# 3.7 million lacked them.
FIELDS = ("jdl__ttl", "jdl__executable")


@dataclass(frozen=True)
class Descriptions:
    jdls: int
    unreadable: int
    empty: int
    unreadable_ids: tuple[int, ...] = ()
    empty_ids: tuple[int, ...] = ()

    def summary(self) -> str:
        """One line."""
        line = f"DESCRIPTIONS newest_ids={NEWEST_IDS} jdls={self.jdls} unreadable={self.unreadable} empty={self.empty}"
        for name, ids in (("unreadable_job_ids", self.unreadable_ids), ("empty_job_ids", self.empty_ids)):
            if ids:
                line += f" {name}=" + ",".join(map(str, ids))
        return line

    @property
    def faults(self) -> list[str]:
        """What makes the night red."""
        limit = max(RED_AT_LEAST, RED_SHARE * self.jdls)
        return [
            f"{count} of the {self.jdls} newest job descriptions {what}"
            for count, what in ((self.unreadable, "cannot be read"), (self.empty, "are empty"))
            if count > limit
        ]


def ask(client) -> Descriptions:
    ((newest,),) = client.run(NEWEST_ID)
    if newest is None:
        return Descriptions(0, 0, 0)
    among = f"job_id > {newest - NEWEST_IDS} AND job_id <= {newest}"
    # dlt makes a column when a first description has the field. Where none has had it, the column
    # is not there, and that is a case this has to see and not to fail on.
    present = {row[0] for row in client.run(f"SHOW COLUMNS FROM {TABLE}")}
    unreadable = "coalesce(jdl_parse_ok, false) = false"
    empty = " AND ".join(["jdl_parse_ok", *(f"{field} IS NULL" for field in FIELDS if field in present)])
    ((jdls, n_unreadable, n_empty),) = client.run(
        f"SELECT count(*), count_if({unreadable}), count_if({empty}) FROM {TABLE} WHERE {among}"
    )

    def some(condition: str, count: int) -> tuple[int, ...]:
        if not count:
            return ()
        rows = client.run(f"SELECT job_id FROM {TABLE} WHERE {among} AND {condition} ORDER BY job_id DESC LIMIT 5")
        return tuple(row[0] for row in rows)

    return Descriptions(jdls, n_unreadable, n_empty, some(unreadable, n_unreadable), some(empty, n_empty))
