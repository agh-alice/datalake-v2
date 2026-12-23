# Runbook: the job details fetcher

**It takes the place of the collector's own three loops, first with what these ask CERN today** (15.5 requests a second over
one connection, measured on 2026-12-23), **then in steps, each decided by what the one before has shown** (section 4; the
owner's decision). What is switched on is in `envs/prod/orchestration/values.yaml`, `fetcher` and `mlclient.detailLoops`.

The collector (`mlclient.md`) records that a job exists. Its details come from CERN's JAliEn: the
JDL (job description), the status, and the trace (the job's log). The collector's own three loops ask
for them one at a time over one connection, about 20 a second at best, so fewer than half of the
jobs get them, hours late. This program takes the place of those loops. It asks over several
connections and writes the same rows into the same tables. Source: `collector/`.

## 1. What it does

| When | Question to CERN | Then |
|---|---|---|
| a job appears in `job_info` | its JDL | row in `mon_jdls`, `jdl_set` |
| a job has not reported for 5 minutes | the status of up to 500 jobs at once (`GetPS`), every 15 seconds; every 2 while a full question of jobs waits for its turn | `status`, `job_submit_timestamp`; if it goes on, again after 1, 2, 4 ... minutes, then hourly |
| its status is final | its trace | row in `trace`, `trace_set` |
| it failed, and has its trace | its status, an hour after its last report, then after 2, 4, 8 hours more, and only when nobody who lacks a trace is waiting: anybody may start any job again. Then it reports again, and this begins anew | `status` |

- Jobs that have just ended come first, then new ones, then the backlog; the newest first.
- **The database is the only work list.** It is read again every 5 seconds, so a restart or a failover
  loses nothing. A row and its flag are written together or not at all.
- No connection to CERN waits for the database: one thread writes whatever has arrived, in one statement.
  With writes of 50 ms, one connection still made 21 requests a second, and eight kept to a limit of 120
  (`collector/tests/test_rate.py`). It uses three database connections in all.
- Only jobs with a report in the last 24 hours, and `last_update` is never written: the nightly ingest
  relies on both after a failover (`ingest/src/alice_ingest/pipeline.py`).
- A question without a useful answer is repeated after 10 seconds, 80 seconds, 11 minutes and an hour,
  then the job is given up; or, if it was about its status, goes on to its trace. While CERN answers nobody, tries do
  not count, and the next comes after 80 seconds, and later up to 10 minutes. A restart forgets who was given up. If one job spoils the answer about the status of 500, the others are
  asked about again at once, in parts, and that does not count either.
- Rows are the collector's to the last character, backslashes included: `collector/tests/test_rows.py`
  compares them with what the collector's own code writes. Like the collector, it sets the flag without
  a row when the database cannot take one (a job type longer than 255 characters). One difference, on
  purpose: a submit time of 0 replaces none that is there.

## 2. The limits

`fetcher.maxRequestsPerSecond` and `fetcher.maxConnections` in `envs/prod/orchestration/values.yaml`, for
all connections together. Opening a connection counts as a request. 0 in either: it asks nothing.

- A request is sent while holding a lock, and the next one waits its turn, so there are no bursts.
- It starts at a quarter of the limit. It halves its speed when answers take three times as long as usual
  or more than 1% fail, down to 1/64, and goes back up by half every 30 seconds.
- An answer has a minute, a new connection 20 seconds, 3 of them to reach the server; until it has, nobody else asks.
  Then it hangs up.
- After a connection that failed, or never brought an answer, the next is opened after 1, 2, 4 ... seconds, up
  to 5 minutes, one at a time.
- **Two fetchers never ask at the same time**, also when the database fails over or vanishes. The one at work
  has a lock in the database, asks every 2 seconds whether it still has it, and 15 seconds after the last yes
  it stops and hangs up, by its own clock. What it has not written by then it drops. Whoever gets the lock waits
  20 seconds first. So nothing is asked for 20 seconds after every start and every failover. (A program that is
  frozen cannot hang up: its connections stay open, silent, until it wakes up.)
- What the lease does not cover is two primaries at once, each with a lock to give. When the primary of `landing` is cut
  off, CloudNativePG 1.30 lets a replica take over once it has seen the primary's Lease unchanged for 15 seconds
  (`docs/src/failover.md`). It shuts down a primary that reaches neither the Kubernetes API nor any other instance
  (`docs/src/instance_manager.md`), by the liveness probe: every 10 seconds, three failures, then
  `smartShutdownTimeout: 15`. So for up to about 35 seconds there can be two. A second fetcher does not exist
  then: there is one replica with `Recreate`, and Kubernetes replaces the pod of a node it cannot reach after 300 seconds. On
  the live cluster, 2026-12-23: `.spec.probes.liveness.isolationCheck.enabled` is `true`, the Lease `landing` has
  `leaseDurationSeconds: 15`, the pods of this namespace tolerate `unreachable` for 300 seconds. This is from documentation and
  settings; nobody has cut off a primary to see it. **So never run two replicas, and after losing a node do not
  delete the fetcher's pod by force in the first three minutes.**
- More than 120 requests a second or 8 connections, the most CERN has been told of, are refused twice: by
  `values.schema.json` and by the program. Limits above 0 while the collector's own loops are on do not render.

## 3. Stop it

**At once**, for example because CERN asks:

```bash
kubectl -n datalake-orchestration exec deploy/job-details-fetcher -c fetcher -- touch /run/fetcher/stop
```

No request leaves after that; answers under way are still written. `rm` the same file to go on. The file
survives a restart of the container, not a new pod, so also change Git: back to the collector's loops, see
below; or, if CERN wants nobody to ask, both limits to 0 with `fetcher.nobodyAsks: true`, without which that
does not render. Scaling the Deployment to 0 does not last: Argo CD puts it back.

**The way back to the collector's loops**, at any stage, in one commit:

```yaml
mlclient: {detailLoops: true}
fetcher: {maxRequestsPerSecond: 0, maxConnections: 0}
```

The collector restarts and its loops begin after 5 to 15 minutes. There is nothing to convert. Later set
`fetcher.enabled: false` in both charts. The three indexes stay. With the collector's loops more than half of all jobs stand
in them until the retention deletes them, and every flag that is set changes an index: if it is for long, remove them:
`DROP INDEX CONCURRENTLY job_info_no_jdl_idx;`, and the same for `job_info_no_trace_idx` and `job_info_not_done_idx`.

## 4. Stages

**Stage 5 is live since 2026-12-23 15:39 UTC.** Every stage was a commit, and the way back is to revert it.

| Stage | Values | Go on when |
|---|---|---|
| 1. Look only. Asks CERN nothing | `images.fetcher` = the digest from the workflow `collector-image`; `fetcher.enabled: true` in **both** charts (storage lets it into the database); limits 0; the collector's loops stay on. Before that, check that the image can be pulled without a login, as below | its log says `at most 0 requests a second`; `job_details_jobs_waiting` and `job_details_jobs_later` together agree with the database; `LandingWritesStalled` is quiet |
| 2. In place of the collector's loops, with no more than they ask | `mlclient.detailLoops: false`, 15 requests a second, 1 connection | answers as fast as on the first day (below), under 1% failed; of the first query in section 5 `status` and `submitted` above 95, and the second one finds no difference |
| 3 | 25 and 2 | the same, and `job_details_allowed_requests_per_second` stays at the limit |
| 4 | 50 and 4 | the same; the backlog of the last day shrinks; of the first query in section 5 `jdl`, `status`, `submitted` and `trace_of_ended` above 95 |
| 5 | 120 and 8, the most the program allows | the retention fits `landing`: at 40 jobs a second with all details, 14 days do not (`docs/capacity/`) |

**If answers get slower or fail with a higher limit, go back one stage**, also when the brake has already slowed down by
itself: then CERN has shown what it can take.

What was measured on 2026-12-23. The owner decided to go up without waiting for CERN's answer, and without a day at every
stage; stage 3 was left out.

| Stage, UTC | Questions a second | An answer took, on average | Failed |
|---|---|---|---|
| 2, 14:03 to 14:37 | 12.5 | 45 ms | 0 of 19,096 |
| 4, 14:37 to 15:39 | 42.2 | 48 ms | 4 of 152,233 |
| 5, from 15:39 | 100.6 | 48 ms | 9 of 360,813 in the first hour |
| 5, from 17:02, without the pauses of the program (#50) | 114.3 while there was a backlog, the most that 120 allows with its margin | 47 ms | 17 of 851,001 in three hours |

- `GetPS`: 1,939 questions about 961,481 jobs, none failed, every job named; 0.19 s on average, for up to 500 jobs. No
  implausible submit time.
- A trace is complete when the status is final: 0.2% of 419,000 had no end yet when they were asked for.
- Of the jobs silent for 7 to 60 minutes at 19:56, 100% had their JDL, and of those that had ended 99.98% their trace.

A job needs two requests, so a limit of 120 is enough for 57 new jobs a second, and 15 for 7. On 2026-12-23 it was about 10
on average. When more come, traces go first and JDLs fall behind, the backlog grows, and `JobDetailsLate` fires.

Stage 2 restarts the collector with another image: `images.mlclient` plus our classes. Its log then says
`the collector's own three loops are switched off`. How: each loop has a thread of its own, and
`CollectorWithoutLoops` gives that thread a task that never ends before it starts the collector.

New packages on GHCR may be private. This has to print a manifest, not an error:

```bash
docker --config "$(mktemp -d)" manifest inspect ghcr.io/agh-alice/datalake-v2-collector@<DIGEST>
```

`hack/tests/test_job_details_fetcher.py` pins the stage (`Off.test_production_is_at_stage_5`): change that one test in the same
commit.

**The collector without its loops still opens one connection to JAliEn when it starts**, and asks for one
directory; it hangs up after a minute. It is not among the fetcher's connections.

## 5. Is it working?

Ask the database, not the program. Of the jobs that fell silent in the last hour, nearly all should have everything. **Silent
is not ended**: jobs can go on running for more than an hour after their last report (2026-12-23: a fifth of the silent ones,
most of them of one batch). They have no trace, and only `trace_of_ended` says whether traces are late.

```sql
SELECT count(*) AS jobs,
       round(100.0 * avg(jdl_set::int), 1) AS jdl,
       round(100.0 * avg((status IS NOT NULL)::int), 1) AS status,
       round(100.0 * avg((job_submit_timestamp > 0)::int), 1) AS submitted,
       round(100.0 * avg((NOT trace_set AND status IN ('WAITING', 'ASSIGNED', 'STARTED', 'RUNNING', 'SAVING'))::int), 1) AS still_running,
       round(100.0 * avg(trace_set::int) FILTER (WHERE trace_set OR status NOT IN ('WAITING', 'ASSIGNED', 'STARTED', 'RUNNING', 'SAVING')), 1) AS trace_of_ended
FROM job_info
WHERE last_update BETWEEN now() - interval '60 minutes' AND now() - interval '7 minutes';
```

Also whether `GetPS` gives the same submit times as the collector's `GetJob` did, in the same unit: a job
cannot be submitted after it was started, nor years before.

```sql
SELECT j.job_id, j.job_submit_timestamp, t.startedtimestamp / 1000 AS started
FROM job_info j JOIN trace t USING (job_id)
WHERE j.last_update > now() - interval '1 hour' AND t.startedtimestamp > 0 AND j.job_submit_timestamp > 0
  AND (j.job_submit_timestamp > t.startedtimestamp / 1000 + 60 OR j.job_submit_timestamp < t.startedtimestamp / 1000 - 90 * 86400)
LIMIT 20;
```

```bash
kubectl -n datalake-orchestration logs deploy/job-details-fetcher -c fetcher --tail=50
kubectl -n datalake-orchestration port-forward svc/job-details-fetcher 9404 & curl -s localhost:9404/metrics
```

| Metric (`job_details_...`) | |
|---|---|
| `requests_total{kind, result}` | `ok`; `in_vain`: an answer without what was asked for; `failed` |
| `answer_seconds` | how long CERN takes, by kind |
| `jobs_waiting{kind, backlog}` | jobs that lack something and whose turn has come. If it grows, the limit is too low |
| `jobs_later{kind, backlog}` | jobs that lack something and are not due yet: they still run, or the last answer was of no use. No sign of trouble |
| `jobs_given_up{kind}` | not asked about any more, until the next restart. Some 100 always: a machine at CERN reports made-up jobs with the numbers 3456789000 to 3456789099 |
| `oldest_unasked_seconds{kind, backlog}` | the longest any job has waited for its first question: about its JDL since it was first seen, about its status since its last report, about its trace since CERN has said that it has ended |
| `limit_requests_per_second`, `allowed_requests_per_second` | the limit, and what the brake allows now |
| `answers_unwritten` | at 500 the database is too slow or away, and the questions wait for it |
| `status_jobs_total{listed}` | whether CERN's answers name the jobs we ask about |
| `connections`, `looks_failed_total`, `last_look_timestamp_seconds` | |

| Alert | Means |
|---|---|
| `LandingFetchesStalled` (storage chart) | no rows arrive, whoever should fetch them |
| `LandingWritesStalled` (storage chart) | the collector hangs. With the fetcher on it counts, among the newest 100,000 jobs, those whose `last_update`, which only the collector writes, is less than a minute old. The probe that restarts the collector goes by the same. If the database gives no answer for ten minutes, the probe restarts the collector once, and again every quarter of an hour. If the collector is well all the same, look whether the metric `cnpg_landing_collector_jobs_heard_of` is there: it needs `GRANT SELECT ON job_info TO pg_monitor`, which the fetcher's init container gives at every start |
| `JobDetailsLate` | jobs wait for more than 20 minutes for a first question that is due: more arrive or end than the limit allows; twice the number of new jobs a second is needed. Jobs that still run do not count |
| `JobDetailsLooksFail` | the fetcher cannot read the database, or not one of its three queries, and does not see new jobs. Its log names the query |
| `JobDetailsSlowedDown` | half an hour at less than half speed: CERN is slow or failing, or somebody has stopped it, or the database is away |
| `JobDetailsWithoutStatus` | CERN's lists lack more than a sixth of our jobs. If nearly all: `GetPS` does not work for us, go back |
| `JobDetailsStatusFails` | most questions about the status (`GetPS`) fail. Jobs get JDL and trace, but no status, and nothing else shows it. The log says why; if our library cannot read the answers any more, go back |
| `JobDetailsGivenUp` | CERN answers, but without what was asked for, for more than 5% of the jobs |

## 6. When something breaks

| | What happens |
|---|---|
| connections break, answers fail or are slow | slower at once, then back by itself; the jobs concerned are asked about again |
| CERN is away | one attempt every 5 minutes at most; afterwards the newest jobs first |
| the program or its node dies | the next one starts with what the database says is missing |
| the database fails over | no requests until 20 seconds after it is back; answers not yet written are dropped and asked for again, like what the new primary has lost |
| one of its threads hangs | after ten minutes the kubelet restarts it (`/healthz`). Not because CERN or the database is away |
| one of its looks at the database fails | the others go on; the log and `looks_failed_total` say so |
| the grid certificate expires | no new connections, and it does not start again: `mlclient.md`, section 4 |
| an answer nobody can read, or too large for the memory | it costs that job five questions, and no other job its details |
| the memory is full for three answers in a row, or the image's classes are not the ones ours were built with | the program ends, and the kubelet starts it again: look for the reason in the log of the previous container |

## 7. Known limits

- **A failed job that is started again keeps the trace of its first run**, as with the collector. This
  program asks minutes after a failure, not hours, so it will happen more often.
- Traces above 64 MB are given up.
- What the lease cannot see: a virtual machine that is suspended from outside loses its sense of time. Its
  fetcher could go on for up to 15 seconds after it wakes up, until it notices that its lock is gone.
- Two primaries at once (section 2): from documentation and settings, never tried.
- **Seen, not explained: at some hours the collector's last report of a job comes long after the job's end.** The median, by
  the hour of the last report, in UTC: 16 to 17 minutes at 07 and 08 on 2026-12-23, 15 at 19 and 12 at 16 on 2026-12-22, 12 at
  19 and 9 at 18 on 2026-12-23; 0 at 10 to 13 and at 16 on 2026-12-23. The jobs' details come later by as much. It belongs to
  MonALISA or the collector, not to this program.

## 8. Changing it

`collector/tests/run.sh IMAGE` runs all tests, in a network namespace without a way out, with the image's own
Java and library, a stub of CERN's server and a real PostgreSQL 16. **Never point it at a CERN host.** The
acceptance test (`test_acceptance.py`, about six minutes) plays 40 new jobs a second through slow answers,
errors, broken connections, a restart and a failover, with writes that take 50 ms and all waiting times six times
shorter. `test_two_fetchers.py` runs two at once through failovers, `test_backlog.py` measures the rate and the memory
with a million jobs waiting, and after a day without CERN at five times the load of 2026-12-23. A merged change
runs nowhere until `images.fetcher` has the new digest.
