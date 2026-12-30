"""Whether the lake has what it has to have: `landing` and the lake compared
through Trino, the last part of `check-freshness` (Q1 to Q3 of the pipeline's
metrics).

What has to be there is what was quiet before the night that loads it began. That
moment comes from the workflow or from the clock, never from the lake: a lake
that has gone back to an earlier state tells an earlier time, and would be found
complete.

Each question is asked in portions of job_id, one statement each. Retention
deletes beside them, and only rows the lake holds: a row that goes away can lower
what was asked, never raise what is missing. The rows that retention holds back
are old, so they are asked about.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Collection, Mapping

from alice_ingest.pipeline import OPTIONAL_TABLES
from alice_ingest.views import CATALOG, SOURCE_SCHEMA, TrinoQueryError, _is_missing_table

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

# job_ids asked about at a time. Trino holds the lake's side of each join in memory
# (query.max-memory-per-node is 1 GB, and the lake grows for good); with bounds in the
# statement that side is this many ids.
PORTION = 2_000_000
# The landing tables, and how many of a statement's first columns are counts; the
# others are the smallest job_id of each thing found, after the number of rows.
TABLES = {"job_info": 3, "trace": 2, "mon_jdls": 2}
# The fetcher's further tables are asked about one by one (`ask_further`): `landing` can be
# without them.


def there(table: str) -> str:
    """A row where landing has the table."""
    return f"SELECT 1 FROM landing.information_schema.tables WHERE table_schema = 'public' AND table_name = '{table}'"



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


def portions_query(table: str, before: datetime) -> str:
    """Which portions of the landing table have something to ask about. For job_info
    only the quiet jobs count, so that a few old ones do not cost hundreds of empty
    portions; traces and JDLs are old or young by their job, which the statement asks."""
    where = f" WHERE last_update < {timestamp(before)}" if table == "job_info" else ""
    return f"SELECT job_id / {PORTION} FROM {LANDING}.{table}{where} GROUP BY 1"


def questions(before: datetime, portion: int, further_in_lake: bool = True) -> dict[str, str]:
    """One statement per landing table for the jobs of one portion. Each answers with
    how many rows were asked about and how many are not in the lake; job_info also with
    how many the lake has older than `landing`, which an earlier state of the table does.
    Then the smallest job_id of each of these, to look at."""
    settled = before - DETAILS
    quiet_since_long = f"j.last_update < {timestamp(settled)}"
    settled_ms = int(settled.replace(tzinfo=timezone.utc).timestamp() * 1000)
    # Numbers and no arithmetic: in Trino the product of two integers overflows. The
    # bounds reach the other side of the joins, too.
    of_portion = f" AND p.job_id >= {portion * PORTION} AND p.job_id < {(portion + 1) * PORTION}"
    missing = "count_if(l.job_id IS NULL)"
    first_missing = "min(p.job_id) FILTER (WHERE l.job_id IS NULL)"
    older = "l.last_update < p.last_update"
    # Where the lake has no such table yet, it lacks every row: a join with a row of no job.
    in_lake = lambda table: f"{LAKE}.{table}" if further_in_lake else "(SELECT CAST(NULL AS bigint) AS job_id)"
    # Dated as a trace is: by the job, and without one by the time of the job's trace.
    further = {
        table: (
            f"SELECT count(*), {missing}, {first_missing} "
            f"FROM {LANDING}.{table} p LEFT JOIN {LANDING}.job_info j ON j.job_id = p.job_id "
            f"LEFT JOIN {LANDING}.trace t ON t.job_id = p.job_id "
            f"LEFT JOIN {in_lake(table)} l ON l.job_id = p.job_id "
            f"WHERE coalesce({quiet_since_long}, t.laststatuschangetimestamp < {settled_ms}){of_portion}"
        )
        for table in OPTIONAL_TABLES
    }
    return {
        **further,
        "job_info": (
            f"SELECT count(*), {missing}, count_if({older}), {first_missing}, min(p.job_id) FILTER (WHERE {older}) "
            f"FROM {LANDING}.job_info p LEFT JOIN {LAKE}.job_info l ON l.job_id = p.job_id "
            f"WHERE p.last_update < {timestamp(before)}{of_portion}"
        ),
        # Dated by the job, not by the trace's own time: a trace can arrive today with an
        # old time. Without a job (retention keeps such rows, too) there is nothing else.
        "trace": (
            f"SELECT count(*), {missing}, {first_missing} "
            f"FROM {LANDING}.trace p LEFT JOIN {LANDING}.job_info j ON j.job_id = p.job_id "
            f"LEFT JOIN {LAKE}.trace l ON l.job_id = p.job_id "
            f"WHERE coalesce({quiet_since_long}, p.laststatuschangetimestamp < {settled_ms}){of_portion}"
        ),
        # A JDL has no time of its own: without a job it counts as retention counts it,
        # old when its job_id is below that of every job that is not.
        "mon_jdls": (
            f"SELECT count(*), {missing}, {first_missing} "
            f"FROM {LANDING}.mon_jdls p LEFT JOIN {LANDING}.job_info j ON j.job_id = p.job_id "
            f"LEFT JOIN {LAKE}.mon_jdls_parsed l ON l.job_id = p.job_id "
            f"WHERE coalesce({quiet_since_long}, p.job_id < "
            f"(SELECT min(job_id) FROM {LANDING}.job_info WHERE last_update >= {timestamp(settled)})){of_portion}"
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
    # The smallest job_id of each thing found, for whoever has to look.
    first_missing_job: int | None = None
    first_older_job: int | None = None
    first_missing_trace: int | None = None
    first_missing_jdl: int | None = None

    @property
    def lacking(self) -> bool:
        return any((self.jobs_missing, self.jobs_older, self.traces_missing, self.jdls_missing))

    def summary(self) -> str:
        """One line."""
        examples = ("first_missing_job", "first_older_job", "first_missing_trace", "first_missing_jdl")
        return " ".join(
            [
                f"COMPLETENESS quiet_before={self.before.isoformat()} "
                f"jobs={self.jobs} jobs_missing={self.jobs_missing} jobs_older_in_lake={self.jobs_older} "
                f"traces={self.traces} traces_missing={self.traces_missing} "
                f"jdls={self.jdls} jdls_missing={self.jdls_missing}",
                *(f"{name}={found}" for name in examples if (found := getattr(self, name)) is not None),
            ]
        )


def _portions(client, table: str, before: datetime) -> list[int]:
    return sorted(row[0] for row in client.run(portions_query(table, before)))


def _add_up(
    client, table: str, counts: int, before: datetime, portions: list[int], missing_ok: bool = False, **lake
) -> tuple[list[int], list[int | None]]:
    """The statements of one table over its portions: (the counts, the smallest job_ids)."""
    rows = [client.run(questions(before, portion, **lake)[table], missing_ok=missing_ok)[0] for portion in portions]
    columns = list(zip(*rows)) or [()] * (2 * counts - 1)  # no portion: nothing asked, nothing found
    return (
        [sum(column) for column in columns[:counts]],
        [min((job_id for job_id in column if job_id is not None), default=None) for column in columns[counts:]],
    )


def ask(client, before: datetime) -> Answer:
    totals = {
        table: _add_up(client, table, counts, before, _portions(client, table, before))
        for table, counts in TABLES.items()
    }
    (jobs, first_jobs), (traces, first_trace), (jdls, first_jdl) = totals.values()
    return Answer(before, *jobs, *traces, *jdls, *first_jobs, *first_trace, *first_jdl)


@dataclass(frozen=True)
class Further:
    table: str
    rows: int
    missing: int
    first_missing: int | None = None

    def summary(self) -> str:
        line = f"COMPLETENESS table={self.table} rows={self.rows} rows_missing={self.missing}"
        return line if self.first_missing is None else f"{line} first_missing={self.first_missing}"


def ask_further(client, table: str, before: datetime) -> Further | None:
    """One of the further tables; None where `landing` does not have it. Asked for by name first:
    "no such table" from a count would not say whether landing's or the lake's is missing."""
    if not client.run(there(table)):
        return None
    portions = _portions(client, table, before)
    try:
        (rows, missing), (first,) = _add_up(client, table, 2, before, portions, missing_ok=True)
    except TrinoQueryError as exc:
        if not _is_missing_table(exc):  # landing's is there, so it is the lake's
            raise
        (rows, missing), (first,) = _add_up(client, table, 2, before, portions, further_in_lake=False)
    return Further(table, rows, missing, first)


# --------------------------------------------------------------------------
# Complete against CERN: of the jobs that the history (events.py) says ended DONE on the last whole day,
# which have no row in the lake's job_info. A number for the logbook, never a reason for a red night. A
# master job never runs and has no row of its own, so of those without one the masters are counted apart:
# SPLIT or SPLITTING in their history, or, split before the history began, neither a host nor STARTED (a job
# that ran before the history began has neither too, and its row). So the four add up: done = with a row +
# masters + without a row. On 28 December 2026: 857,648 = 837,314 + 20,334 + 0. Jobs that ended otherwise
# (ERROR_*, KILLED, EXPIRED) are not counted.
# --------------------------------------------------------------------------

HISTORY = f"{LAKE}.job_status_changes"
# How far back a job's changes are read, from the day it ended.
HISTORY_BEFORE = timedelta(days=14)


@dataclass(frozen=True)
class Done:
    day: date
    done: int
    #: of those without a row, the masters, which have none
    masters: int
    #: of the others without a row
    without_a_row: int

    def summary(self) -> str:
        """One line."""
        return (
            f"CERN day={self.day} done={self.done} done_masters={self.masters} "
            f"done_without_a_row={self.without_a_row}"
        )


def _utc(moment: datetime) -> str:
    return f"TIMESTAMP '{moment:%Y-%m-%d %H:%M:%S} UTC'"


def ask_done(client, day: date) -> Done | None:
    """None where the lake has no history. In portions of job_id, as the rest of the check."""
    start = datetime.combine(day, time())
    end = start + timedelta(days=1)
    of_day = f"status = 'DONE' AND status_time >= {_utc(start)} AND status_time < {_utc(end)}"
    try:
        portions = client.run(f"SELECT job_id / {PORTION} FROM {HISTORY} WHERE {of_day} GROUP BY 1", missing_ok=True)
    except TrinoQueryError as exc:
        if not _is_missing_table(exc):
            raise
        return None
    totals = [0, 0, 0]
    for (portion,) in sorted(portions):
        low, high = portion * PORTION, (portion + 1) * PORTION
        of_portion = f"job_id >= {low} AND job_id < {high}"
        ((done, masters, without),) = client.run(
            f"WITH ended AS (SELECT DISTINCT job_id FROM {HISTORY} WHERE {of_day} AND {of_portion}), "
            "jobs AS (SELECT h.job_id, count_if(h.status IN ('SPLIT', 'SPLITTING')) > 0 "
            "OR (count(h.host) = 0 AND count_if(h.status = 'STARTED') = 0) AS master "
            f"FROM {HISTORY} h JOIN ended e ON e.job_id = h.job_id "
            f"WHERE h.status_time >= {_utc(start - HISTORY_BEFORE)} AND h.status_time < {_utc(end)} "
            f"AND h.job_id >= {low} AND h.job_id < {high} GROUP BY h.job_id) "
            "SELECT count(*), count_if(jobs.master AND l.job_id IS NULL), count_if(NOT jobs.master AND l.job_id IS NULL) "
            f"FROM jobs LEFT JOIN {LAKE}.job_info l ON l.job_id = jobs.job_id AND l.job_id >= {low} AND l.job_id < {high}"
        )
        totals = [total + found for total, found in zip(totals, (done, masters, without))]
    return Done(day, *totals)


# --------------------------------------------------------------------------
# Does every trace have its companions? The fetcher (cern-jobs-collector) writes the course of a trace
# (`trace_usage`, with empty lists where nothing was measured) and its text (`trace_text`) in the statement that
# writes the row of `trace`. A number for the logbook, never a reason for a red night.
#
# `job_info.trace_read_at` is when the question was sent that CERN last answered with a trace. It moves too where the
# trace was only confirmed and its row left alone, and then nothing is written beside it. So a trace from before its
# companion (trace_usage: 27 December 2026; trace_text: 29 December, 08:52 UTC) that is only confirmed counts as
# without one, and is no loss. A text that `run-texts` refused (`not_loaded`, texts.py) counts as without one too: that
# one is a loss, and the check is red for it by itself.

# {table: (its name in the statement, {the number: how it is counted})}
COMPANIONS = {
    "trace_usage": ("u", {
        "without_usage": "count_if(u.job_id IS NULL)",
        # a row and nothing measured in it: the job's agent never watched it
        "usage_without_lines": "count_if(cardinality(u.run_seconds) = 0)",
    }),
    "trace_text": ("x", {"without_text": "count_if(x.job_id IS NULL)"}),
}  # fmt: skip


@dataclass(frozen=True)
class Companions:
    day: date
    #: `traces`, and of the companions that the lake has a table for, the numbers of COMPANIONS
    numbers: dict[str, int]

    def summary(self) -> str:
        """In percent as the fetcher counts them: a row without lines, of those that have a row."""
        traces = self.numbers["traces"]
        line = f"COMPANIONS day={self.day} traces={traces}"
        for name, found in self.numbers.items():
            if name == "traces" or not traces:
                continue
            of = traces - self.numbers["without_usage"] if name == "usage_without_lines" else traces
            line += f" {name}={found}" + (f" ({found / of:.1%})" if of else "")
        return line


def ask_companions(client, day: date, tables: Collection[str]) -> Companions:
    """Of the traces read on this day (UTC) that are in the lake's `trace`. `tables`: what the lake has. In portions
    of job_id, as the rest of the check; the fetcher's own queries (scripts/sql) count the same."""
    start = datetime.combine(day, time())
    of_day = f"j.trace_read_at >= {_utc(start)} AND j.trace_read_at < {_utc(start + timedelta(days=1))}"
    there = {table: found for table, found in COMPANIONS.items() if table in tables}
    counts = {"traces": "count(*)"}
    for _, numbers in there.values():
        counts.update(numbers)
    portions = client.run(f"SELECT j.job_id / {PORTION} FROM {LAKE}.job_info j WHERE {of_day} GROUP BY 1")
    totals = [0] * len(counts)
    for (portion,) in sorted(portions):
        low, high = portion * PORTION, (portion + 1) * PORTION

        def of_portion(alias: str) -> str:
            return f"{alias}.job_id >= {low} AND {alias}.job_id < {high}"

        joins = "".join(
            f" LEFT JOIN {LAKE}.{table} {alias} ON {alias}.job_id = t.job_id AND {of_portion(alias)}"
            for table, (alias, _) in there.items()
        )
        (found,) = client.run(
            f"SELECT {', '.join(counts.values())} FROM {LAKE}.job_info j "
            f"JOIN {LAKE}.trace t ON t.job_id = j.job_id AND {of_portion('t')}{joins} "
            f"WHERE {of_day} AND {of_portion('j')}"
        )
        totals = [total + more for total, more in zip(totals, found)]
    return Companions(day, dict(zip(counts, totals)))
