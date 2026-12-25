"""Whether the lake has what it has to have: `landing` and the lake compared
through Trino, the last part of `check-freshness` (Q1 to Q3 of the pipeline's
metrics).

What has to be there is what was quiet before the night that loads it began. That
moment comes from the workflow or from the clock, never from the lake: a lake
that has gone back to an earlier state tells an earlier time, and would be found
complete.

Each question is one statement. Retention deletes beside it, and only rows the
lake holds: a row that goes away can lower what was asked, never raise what is
missing. The rows that retention holds back are old, so they are asked about.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from typing import Mapping

from alice_ingest.views import CATALOG, SOURCE_SCHEMA

# The creation time of the workflow, RFC 3339 (the chart's check-freshness step).
ENV_NIGHT_BEGAN = "NIGHT_BEGAN"
# A job quiet for less may still have been at work while the load read it.
QUIET = timedelta(minutes=15)
# Without a workflow, by the clock: the schedule's time (UTC) of the last night whose deadline has passed.
SCHEDULED = timedelta(hours=2)
DEADLINE = timedelta(hours=6)
# A trace or a JDL comes up to a day after its job's last event (the fetcher's own limit).
DETAILS = timedelta(days=1)

LANDING = "landing.public"
LAKE = f"{CATALOG}.{SOURCE_SCHEMA}"


def quiet_before(env: Mapping[str, str], now: datetime) -> datetime:
    """A job whose last event is before this has to be in the lake. Naive UTC, as
    `job_info.last_update` is."""
    if began := env.get(ENV_NIGHT_BEGAN):
        started = datetime.fromisoformat(began)
        if started.tzinfo is None:
            raise ValueError(f"{ENV_NIGHT_BEGAN}={began!r} has no time zone")
        return started.astimezone(timezone.utc).replace(tzinfo=None) - QUIET
    over = now.astimezone(timezone.utc).replace(tzinfo=None) - SCHEDULED - DEADLINE
    return datetime.combine(over.date(), time()) + SCHEDULED - QUIET


def timestamp(moment: datetime) -> str:
    return f"TIMESTAMP '{moment.isoformat(sep=' ', timespec='microseconds')}'"


def questions(before: datetime) -> dict[str, str]:
    """One statement per landing table. Each answers with how many rows were
    asked about and how many are not in the lake; job_info also with how many the
    lake has older than `landing`, which an earlier state of the table does."""
    settled = before - DETAILS
    quiet_since_long = f"j.last_update < {timestamp(settled)}"
    settled_ms = int(settled.replace(tzinfo=timezone.utc).timestamp() * 1000)
    return {
        "job_info": (
            "SELECT count(*), count_if(l.job_id IS NULL), count_if(l.last_update < p.last_update) "
            f"FROM {LANDING}.job_info p LEFT JOIN {LAKE}.job_info l ON l.job_id = p.job_id "
            f"WHERE p.last_update < {timestamp(before)}"
        ),
        # Dated by the job, not by the trace's own time: a trace can arrive today with an
        # old time. Without a job (retention keeps such rows, too) there is nothing else.
        "trace": (
            "SELECT count(*), count_if(l.job_id IS NULL) "
            f"FROM {LANDING}.trace p LEFT JOIN {LANDING}.job_info j ON j.job_id = p.job_id "
            f"LEFT JOIN {LAKE}.trace l ON l.job_id = p.job_id "
            f"WHERE coalesce({quiet_since_long}, p.laststatuschangetimestamp < {settled_ms})"
        ),
        # A JDL has no time of its own: without a job it counts as retention counts it,
        # old when its job_id is below that of every job that is not.
        "mon_jdls": (
            "SELECT count(*), count_if(l.job_id IS NULL) "
            f"FROM {LANDING}.mon_jdls p LEFT JOIN {LANDING}.job_info j ON j.job_id = p.job_id "
            f"LEFT JOIN {LAKE}.mon_jdls_parsed l ON l.job_id = p.job_id "
            f"WHERE coalesce({quiet_since_long}, p.job_id < "
            f"(SELECT min(job_id) FROM {LANDING}.job_info WHERE last_update >= {timestamp(settled)}))"
        ),
    }


@dataclass(frozen=True)
class Answer:
    before: datetime
    jobs: int
    jobs_missing: int
    jobs_older: int
    traces: int
    traces_missing: int
    jdls: int
    jdls_missing: int

    @property
    def lacking(self) -> bool:
        return any((self.jobs_missing, self.jobs_older, self.traces_missing, self.jdls_missing))

    def summary(self) -> str:
        """One line."""
        return (
            f"COMPLETENESS quiet_before={self.before.isoformat()} "
            f"jobs={self.jobs} jobs_missing={self.jobs_missing} jobs_older_in_lake={self.jobs_older} "
            f"traces={self.traces} traces_missing={self.traces_missing} "
            f"jdls={self.jdls} jdls_missing={self.jdls_missing}"
        )


def ask(client, before: datetime) -> Answer:
    (jobs,), (traces,), (jdls,) = (client.run(statement) for statement in questions(before).values())
    return Answer(before, *jobs, *traces, *jdls)
