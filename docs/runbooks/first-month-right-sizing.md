# First-month right-sizing review

**When: on 2027-01-21**, 30 days after live data began to flow (collector 2026-12-22 13:25
UTC, first ingest the same evening).

**Why a review at all:** the production requests and limits were designed in
July from a 35,000-concurrent-job estimate and a gen-1 measurement, not from
measurements of this deployment. They were set generously on purpose
(`deliverables/2026-07-12-cyfronet-cluster-requirements.md`, "Projected at
production scale"). The one thing that cannot be changed later is the landing
volume size (`cinder-perf` cannot expand); everything else in this document is
a values edit in `envs/prod/*/values.yaml`.

**Where to run it:** the platform's Grafana (Explore, Prometheus datasource)
or Prometheus UI on the tenant cluster. Every query below was run against
kind's Prometheus on 2026-12-22 and returns data there (kind has a tiny
history, so ratios are small; the shapes and labels are what was verified).
Replace `job="datalake-storage/landing"` with another cluster's job if you
review the catalog DB. Look at a 30-day range; the instant value of a
`max_over_time(...[30d])` expression already covers it.

## 1. Usage against requests, per container

Peak memory working set as a fraction of the request, then of the limit
(`namespace`/`container` aggregation: the nightly ingest pods are transient, a
per-pod view would drown in names):

```promql
max by (namespace, container) (max_over_time(container_memory_working_set_bytes{namespace=~"datalake-.*", container!="", container!="POD"}[30d]))
  / on (namespace, container)
max by (namespace, container) (kube_pod_container_resource_requests{namespace=~"datalake-.*", resource="memory"})
```

```promql
max by (namespace, container) (max_over_time(container_memory_working_set_bytes{namespace=~"datalake-.*", container!="", container!="POD"}[30d]))
  / on (namespace, container)
max by (namespace, container) (kube_pod_container_resource_limits{namespace=~"datalake-.*", resource="memory"})
```

CPU, 95th percentile of the 5-minute rate over 30 days, as a fraction of the
request:

```promql
max by (namespace, container) (quantile_over_time(0.95, rate(container_cpu_usage_seconds_total{namespace=~"datalake-.*", container!="", container!="POD"}[5m])[30d:5m]))
  / on (namespace, container)
max by (namespace, container) (kube_pod_container_resource_requests{namespace=~"datalake-.*", resource="cpu"})
```

Hard failures in the window (both should return nothing):

```promql
kube_pod_container_status_last_terminated_reason{namespace=~"datalake-.*", reason="OOMKilled"} == 1
sum by (namespace, pod, container) (increase(kube_pod_container_status_restarts_total{namespace=~"datalake-.*"}[30d])) > 0
```

How to read it:

| Memory peak / request | Memory peak / limit | Action |
|---|---|---|
| below 0.4 for the whole month | n/a | the request is generous: lower it towards peak / 0.7 (the limit stays, it is the safety net) |
| 0.4 to 0.9 | below 0.8 | leave it |
| above 0.9 | above 0.8 | raise the request and the limit together; for the landing DB also re-derive `shared_buffers` and `effective_cache_size` (below) |
| any OOMKilled | any | raise the limit now, do not wait for the month |

CPU has no limit by convention; compare p95 with the request only to decide
whether the request (the scheduling guarantee) is honest.

**The nightly ingest pods are the exception to "average it out":** their
request is a guaranteed reservation for the whole 6 h
`activeDeadlineSeconds`. Look at `run-nightly` (`container="main"` inside the
`ingest-nightly` workflow pods) separately, and only after the first full
backfill, because the 9.9 M-row backlog drain is a one-off that does not
represent steady state.

## 2. PostgreSQL memory and connections (landing)

What to change when one of these thresholds is passed, with the price of it:
`docs/capacity/README.md`, "`landing`'s PostgreSQL settings". No alert hangs on
them; they are questions for this review and for the weeks after the load has
grown. The numbers behind them are from a copy of the database on a machine of
its own (2026-12-24 to 26, 14 days of rows, up to five times that week's load).

**Is the memory too small?** What was read from disk although it had been in
memory before, in a day, as a share of the database's size:

```promql
sum by (pod) (increase(container_memory_workingset_refault_file_total{namespace="datalake-storage", container="postgres", pod=~"landing-.*"}[1d])) * 4096
  / on () group_left ()
max(cnpg_pg_database_size_bytes{job="datalake-storage/landing", datname="mon_data"})
```

**Above 1 on the primary on most days: the next memory step.** On 2026-12-26, with a
limit of 8Gi and 10 GB of data, it was 1.02, and practically all reading from
disk was such reading. On the copy, with 41 GB, one nightly made 1.3 with 8Gi
and 0.7 with 20Gi. The replicas stay near 0.

**The buffer hit ratio does not show this:** it was 99.5% on the same day. It is
the share of reads served from `shared_buffers`, primary only:

```promql
sum by (pod) (rate(cnpg_pg_stat_database_blks_hit{job="datalake-storage/landing", datname="mon_data"}[1h]))
  /
(sum by (pod) (rate(cnpg_pg_stat_database_blks_hit{job="datalake-storage/landing", datname="mon_data"}[1h]))
 + sum by (pod) (rate(cnpg_pg_stat_database_blks_read{job="datalake-storage/landing", datname="mon_data"}[1h])))
```

It falls during the nightly, which reads whole tables. Below 0.95 outside the
nightly: look at the first query, then at the memory step.

**Files written by sorts and hashes that did not fit in `work_mem`,** bytes a day:

```promql
sum by (pod) (increase(cnpg_pg_stat_database_temp_bytes{job="datalake-storage/landing", datname="mon_data"}[1d]))
```

With `work_mem` at 16MB the nightlies of 25 and 26 December 2026 wrote 0.6 and 0.8 GB,
between 02:00 and 03:00 UTC; once the ingest asks for 1GB in its own connection,
that should go to 0. About 11 GB more came on the 25th in single minutes of the
day: 7 of them while somebody worked in `psql`, the rest from Trino and
`mon_user`. **Above 1 GB on most days:** find out who.
`log_temp_files: "100MB"` in `landingDb.parameters` (a reload) writes the statement
into the log. Slow queries, no danger.

**Memory of the processes themselves,** the most in a day, in GiB. This is where
too much `work_mem` shows, and it is the one that can end the database:

```promql
max by (pod) (max_over_time(container_memory_rss{namespace="datalake-storage", container="postgres", pod=~"landing-.*"}[1d])) / 2^30
```

The ingest takes up to 1.7 for a moment, 20 of Trino's joins at once 2.2. **Above 5:**
more than one program asks for a large `work_mem` in its own connection, or the
server's value was raised for everybody. It stays at 64MB. At about 11, with
`shared_buffers` full, the pod is killed.

**Connections in use,** the most in a day, of 250:

```promql
max by (pod) (max_over_time(sum by (pod) (cnpg_backends_total{job="datalake-storage/landing"})[1d:5m]))
```

52 on 2026-12-26. **Above 200:** find out who holds them before allowing more. A
higher `max_connections` restarts every instance, and a restore then needs as many.

## 3. Checkpoint and WAL pressure (landing)

Share of checkpoints forced by WAL volume rather than by the timer, per day:

```promql
sum by (pod) (increase(cnpg_pg_stat_checkpointer_checkpoints_req{job="datalake-storage/landing"}[1d]))
  /
(sum by (pod) (increase(cnpg_pg_stat_checkpointer_checkpoints_req{job="datalake-storage/landing"}[1d]))
 + sum by (pod) (increase(cnpg_pg_stat_checkpointer_checkpoints_timed{job="datalake-storage/landing"}[1d])))
```

**Above 0.1 on most days: `max_wal_size` from 4GB to 8GB,** a reload. It is then
reached before `checkpoint_timeout` (30min) has passed. With 1GB, which forces
nearly every one, the change log was 10% larger and checkpoints wrote two to
four times the pages; the collector's writes were as fast. So this is about
change log and backups, not urgent. 0 forced ones on 2026-12-25, against 48 by the
timer; at five times that load one about every 23 minutes.

WAL generation rate and the live WAL directory size:

```promql
rate(cnpg_collector_wal_bytes{job="datalake-storage/landing"}[1h])
cnpg_collector_pg_wal{job="datalake-storage/landing", value="size"}
```

The second must stay well inside `max_wal_size` plus `wal_keep_size` (512MB,
CNPG's default). A WAL directory that keeps growing while checkpoints are
healthy points at a replica that has fallen behind or a stuck slot, not at
sizing: check `cnpg_pg_replication_lag` and `cnpg_pg_replication_streaming_replicas`.

## 4. Autovacuum lag (landing)

The tables are update-heavy, so this is the review that matters most for the
landing DB.

Dead rows as a share of the live ones, tables of more than 100,000 rows:

```promql
cnpg_landing_tables_n_dead_tup{job="datalake-storage/landing"}
  / (cnpg_landing_tables_n_live_tup{job="datalake-storage/landing"} > 100000)
```

**Above 0.1 for a day:** first look for a transaction left open
(`docs/runbooks/xid-wraparound.md`), it stops the clean-up whatever the settings
say; then the cost budget below. `job_info` had 0.03 on 2026-12-26, and 0.03 to
0.04 on the copy at five times that load.

Transaction-ID age against the freeze limit (1.0 is forced anti-wraparound
vacuum; the `LandingDBXidAgeHigh` alert fires at an age of 1e9):

```promql
max by (pod) (cnpg_pg_database_xid_age{job="datalake-storage/landing", datname="mon_data"})
  / on (pod)
max by (pod) (cnpg_pg_settings_setting{job="datalake-storage/landing", name="autovacuum_freeze_max_age"})
```

Dead tuples against the autovacuum trigger, per table (run on the primary;
`kubectl -n datalake-storage exec <primary-pod> -c postgres -- psql -U postgres -d mon_data`):

```sql
SELECT s.relname, s.n_dead_tup,
       round(current_setting('autovacuum_vacuum_threshold')::int
             + current_setting('autovacuum_vacuum_scale_factor')::float * c.reltuples) AS vacuum_trigger,
       s.n_mod_since_analyze, s.last_autovacuum, s.last_autoanalyze, s.autovacuum_count
FROM pg_stat_user_tables s JOIN pg_class c ON c.oid = s.relid
ORDER BY s.n_dead_tup DESC LIMIT 10;
```

```sql
SELECT count(*) AS busy_workers FROM pg_stat_activity WHERE backend_type = 'autovacuum worker';
```

Reading it: a table whose `n_dead_tup` sits far above `vacuum_trigger` for
days, or a `last_autovacuum` older than a few days on a table that takes
updates, means autovacuum is behind. If `busy_workers` is at
`autovacuum_max_workers` (6) most of the time, the workers are the limit;
if workers are idle but tables are behind, the limit is the cost budget:
autovacuum workers share one `autovacuum_vacuum_cost_limit` (default 200),
so more workers alone do not add throughput. The July brief did not set it;
raising `autovacuum_vacuum_cost_limit` (for example to 1000) is the first
change to try, ahead of more workers. Add it to `landingDb.parameters` (and
to `REQUIRED_PARAMS` in `hack/kind-verify.sh` if it becomes mandatory).

A per-table `autovacuum_vacuum_scale_factor` override on `job_info` and
`trace` (`ALTER TABLE ... SET (autovacuum_vacuum_scale_factor = 0.02)`) is
the surgical option; it is a table property created by the ingest path, not
a chart value, so record it here if used.

### From 6 January 2027: the first nights that delete

`ingest.retentionDays` is 14, so retention deletes for the first time that night,
about 0.76 million jobs. What to expect, from the same command on the copy
(2026-12-26, 1.47 million jobs in 24 minutes, nobody else writing):

| | Expected each night | On the copy |
|---|---|---|
| autovacuum | one for each of `job_info`, `trace`, `mon_jdls` and its TOAST table, minutes each, beginning while retention still deletes | the same, each under 10 minutes |
| dead rows left | up to 5% of the table, until the next night brings it over the trigger again | 3 to 4% |
| change log | 1.4 GB, 1,900 bytes a job | 2.8 GB |
| the tables' files | **hardly growing from about 8 January:** new rows take the space of deleted ones. They do not get smaller | not seen, no rows came afterwards |

```promql
sum by (pod) (delta(cnpg_landing_tables_total_bytes{job="datalake-storage/landing", relname=~"job_info|trace|mon_jdls"}[1d])) / 1e9
```

GB a day, 1.8 on 2026-12-26. Each vacuum is a line in the primary's log ("automatic
vacuum of table") with its duration, the rows it removed, and those that are "dead
but not yet removable".

**Still growing after 8 January, or many rows "not yet removable":** somebody holds
a transaction open, and no autovacuum setting helps against that. The oldest one is
the first line:

```sql
SELECT pid, usename, application_name, state, age(backend_xmin) AS xmin_age, xact_start
FROM pg_stat_activity WHERE backend_xmin IS NOT NULL ORDER BY age(backend_xmin) DESC LIMIT 5;
```

What to do about it: `docs/runbooks/xid-wraparound.md`. If nobody does, and the
vacuums are missing or take hours, it is the cost budget above.

## 5. Trino JVM heap

**No Prometheus metric exists for JVM heap in this deployment**: Trino is not
scraped through a JMX exporter, so any `jvm_*` or `trino_*` query returns
nothing (checked on kind 2026-12-22). Two things work today.

Container memory against the coordinator's limit is already in section 1
(`container="trino-coordinator"`); the JVM heap is a fixed `-Xmx`
(`trino.coordinator.jvm.maxHeapSize`, 8G in prod, memory limit 10Gi), so a
working set near the limit means off-heap pressure, not heap.

Live heap occupancy and GC cost, from inside the coordinator (the image ships
a JDK, in `$JAVA_HOME`; checked in the image of Trino 484, which has no `ps` and
no `grep`). Sample it while the nightly workload is running, not at idle:

```bash
kubectl -n datalake-compute exec deploy/trino-coordinator -- sh -c \
  '$JAVA_HOME/bin/jcmd 1 GC.heap_info; $JAVA_HOME/bin/jstat -gcutil 1 1000 5'
```

Read `used` against
`total reserved` from `GC.heap_info` and the `O` (old
generation, percent) and `FGC`/`FGCT` (full GC count/time) columns from
`jstat`. Old generation persistently above 70 percent after GC, or full GCs
growing during queries: raise `maxHeapSize` and the request/limit together
(keep the limit about 2Gi above the heap). Old generation below 30 percent at
the busiest point of the month: the heap is oversized for single-digit-TB
Iceberg; lower it and the request.

To get this as a time series instead of a manual sample, Trino needs a JMX
exporter (or the jmx catalog plus a scrape); that is a follow-up, not part of
this change set.

## Record the outcome

| Item | Value |
|---|---|
| First successful ingest | 2026-12-22 |
| Review run on | (date) |
| landing: memory peak / request, limit | |
| landing: buffer hit ratio (primary) | |
| landing: forced-checkpoint share, WAL size | |
| landing: worst table dead tuples vs trigger | |
| catalog DB: memory peak / request | |
| Trino coordinator: working set / limit, old gen % | |
| lakekeeper, nightly ingest, other containers | |
| Changes made (values keys, new numbers) | |
