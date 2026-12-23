# Runbook: the job details fetcher

**Off.** It may ask CERN for something only after CERN has agreed and the owner has said when.

The collector (`mlclient.md`) records that a job exists. Its details come from CERN's JAliEn: the
JDL (job description), the status, and the trace (the job's log). The collector's own three loops ask
for them one at a time over one connection, about 20 a second at best, so fewer than half of the
jobs get them, hours late. This program takes the place of those loops. It asks over several
connections and writes the same rows into the same tables. Source: `collector/`.

## 1. What it does

| When | Question to CERN | Then |
|---|---|---|
| a job appears in `job_info` | its JDL | row in `mon_jdls`, `jdl_set` |
| a job has not reported for 5 minutes | the status of up to 500 jobs at once (`GetPS`), at most 12 times a minute | `status`, `job_submit_timestamp`; if it goes on, again after 1, 2, 4 ... minutes, then hourly |
| its status is final | its trace | row in `trace`, `trace_set` |
| it failed, and has its trace | its status, at the same growing intervals: failed jobs can be started again | `status` |

- Jobs that have just ended come first, then new ones, then the backlog; the newest first.
- **The database is the only work list.** It is read again every 5 seconds, so a restart or a failover
  loses nothing. A row and its flag are written together or not at all.
- No connection to CERN waits for the database: one thread writes whatever has arrived, in one statement.
  With writes of 50 ms, one connection still made 21 requests a second, and eight kept to a limit of 120
  (`collector/tests/test_rate.py`). It uses two database connections in all.
- Only jobs with a report in the last 24 hours, and `last_update` is never written: the nightly ingest
  relies on both after a failover (`ingest/src/alice_ingest/pipeline.py`).
- A question without a useful answer is repeated after 10 seconds, 80 seconds, 11 minutes and an hour,
  then the job is given up. While CERN answers nobody, tries do not count. A restart forgets who was given up.
  If one job spoils the answer about the status of 500, the others are asked about again at once, in parts.
- Rows are the collector's to the last character, backslashes included: `collector/tests/test_rows.py`
  compares them with what the collector's own code writes. Like the collector, it sets the flag without
  a row when the database cannot take one (a job type longer than 255 characters).

## 2. The limits

`fetcher.maxRequestsPerSecond` and `fetcher.maxConnections` in `envs/prod/orchestration/values.yaml`, for
all connections together. Opening a connection counts as a request. 0 in either: it asks nothing.

- A request is sent while holding a lock, and the next one waits its turn, so there are no bursts.
- It starts at a quarter of the limit. It halves its speed when answers take three times as long as usual
  or more than 1% fail, down to 1/64, and goes back up by half every 30 seconds.
- After a connection that failed, or never brought an answer, the next is opened after 1, 2, 4 ... seconds, up
  to 5 minutes, one at a time.
- Only one fetcher works at any time: it holds a lock in the database. Without the database it asks nothing.
- The chart refuses more than 120 requests a second or 8 connections, the most CERN has been told of, and
  refuses limits above 0 while the collector's own loops are on.

## 3. Stop it

**At once**, for example because CERN asks:

```bash
kubectl -n datalake-orchestration exec deploy/job-details-fetcher -c fetcher -- touch /run/fetcher/stop
```

No request leaves after that; answers under way are still written. `rm` the same file to go on. The file
survives a restart of the container, not a new pod, so also set both limits to 0 in Git. Scaling the
Deployment to 0 does not last: Argo CD puts it back.

**The way back to the collector's loops**, at any stage, in one commit:

```yaml
mlclient: {detailLoops: true}
fetcher: {maxRequestsPerSecond: 0, maxConnections: 0}
```

The collector restarts and its loops begin after 5 to 15 minutes. There is nothing to convert. Later set
`fetcher.enabled: false` in both charts. The two indexes stay and do no harm. To remove them:
`DROP INDEX CONCURRENTLY job_info_no_jdl_idx;` and the same for `job_info_no_trace_idx`.

## 4. Stages

Every stage is a commit. Go on only when its checks hold.

| Stage | Values | Go on when |
|---|---|---|
| 1. Look only. Asks CERN nothing | `images.fetcher` = the digest from the workflow `collector-image`; `fetcher.enabled: true` in **both** charts (storage lets it into the database); limits 0; the collector's loops stay on | its log says `at most 0 requests a second`; `job_details_jobs_waiting` agrees with the database; `LandingWritesStalled` is quiet |
| 2. **After CERN's answer, on the owner's word** | `mlclient.detailLoops: false`, 25 requests a second, 2 connections | one hour: answers as fast as on the first day (median about 45 ms), under 1% failed |
| 3 | 50 and 4 | a full day; the backlog of the last day is gone after 8 to 11 hours |
| 4 | up to 120 and 8 | only when more jobs come. First shorten the retention or enlarge `landing`: at 40 jobs a second with all details, 14 days do not fit (`docs/capacity/`) |

In stage 2 the limit is just what today's 12 new jobs a second need: the backlog stays, and `JobDetailsLate`
may fire. It restarts the collector with another image: `images.mlclient` plus our classes. Its log then says
`the collector's own three loops are switched off`. How: each loop has a thread of its own, and
`CollectorWithoutLoops` gives that thread a task that never ends before it starts the collector.

`hack/tests/test_job_details_fetcher.py` pins the state "off"; change it in the same commit.

## 5. Is it working?

Ask the database, not the program. Of the jobs that fell silent in the last hour, nearly all should have everything:

```sql
SELECT count(*) AS jobs,
       round(100.0 * avg(jdl_set::int), 1) AS jdl,
       round(100.0 * avg(trace_set::int), 1) AS trace,
       round(100.0 * avg((status IS NOT NULL)::int), 1) AS status
FROM job_info
WHERE last_update BETWEEN now() - interval '60 minutes' AND now() - interval '7 minutes';
```

```bash
kubectl -n datalake-orchestration logs deploy/job-details-fetcher -c fetcher --tail=50
kubectl -n datalake-orchestration port-forward svc/job-details-fetcher 9404 & curl -s localhost:9404/metrics
```

| Metric (`job_details_...`) | |
|---|---|
| `requests_total{kind, result}` | `ok`; `in_vain`: an answer without what was asked for; `failed` |
| `answer_seconds` | how long CERN takes, by kind |
| `jobs_waiting{kind, backlog}`, `jobs_given_up{kind}` | counted in the database at every look |
| `oldest_unasked_seconds{kind, backlog}` | the longest any job has waited for its first question |
| `limit_requests_per_second`, `allowed_requests_per_second` | the limit, and what the brake allows now |
| `answers_unwritten` | at 500 the database is too slow or away, and the questions wait for it |
| `connections`, `last_look_timestamp_seconds` | |

| Alert | Means |
|---|---|
| `LandingFetchesStalled` (storage chart) | no rows arrive, whoever should fetch them |
| `JobDetailsLate` | more jobs than the limit allows; twice the number of new jobs a second is needed |
| `JobDetailsSlowedDown` | half an hour at less than half speed: CERN is slow or failing, or somebody has stopped it, or the database is away |
| `JobDetailsGivenUp` | CERN answers, but without what was asked for, for more than 5% of the jobs |

## 6. When something breaks

| | What happens |
|---|---|
| connections break, answers fail or are slow | slower at once, then back by itself; the jobs concerned are asked about again |
| CERN is away | one attempt every 5 minutes at most; afterwards the newest jobs first |
| the program or its node dies | the next one starts with what the database says is missing |
| the database fails over | no requests until it is back; what the new primary has lost is fetched again |
| the grid certificate expires | no new connections, and it does not start again: `mlclient.md`, section 4 |
| an answer nobody can read | it costs that job five questions, and no other job its details |

## 7. Known limits

- **A failed job that is started again keeps the trace of its first run**, as with the collector. This
  program asks minutes after a failure, not hours, so it will happen more often.
- Traces above 64 MB are given up.
- What only CERN's real servers can show: whether `GetPS` works with our library of 2022 and how long it
  takes for 500 jobs, how soon a trace is complete after the status is final (an hour is allowed for it),
  and what load they really tolerate.

## 8. Changing it

`collector/tests/run.sh IMAGE` runs all tests, in a network namespace without a way out, with the image's own
Java and library, a stub of CERN's server and a real PostgreSQL 16. **Never point it at a CERN host.** The
acceptance test (`test_acceptance.py`, about six minutes) plays 40 new jobs a second through slow answers,
errors, broken connections, a restart and a failover, with writes that take 50 ms and all waiting times six times
shorter. A merged change
runs nowhere until `images.fetcher` has the new digest.
