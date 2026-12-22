# First-month right-sizing review

**When:** one month after live data starts flowing, i.e. 30 days after the
first successful ingest into the new `landing` cluster. That date is not
known yet: ingest also needs S3 and MLClient writing into the in-cluster
`landing` database, neither of which exists as of 2026-12-22. Write the real
start date in the table at the end the day it happens and set the review
date from it.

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

## 2. PostgreSQL buffer hit ratio (landing)

Fraction of block reads served from `shared_buffers` (primary only; replicas
are read-mostly and report their own):

```promql
sum by (pod) (rate(cnpg_pg_stat_database_blks_hit{job="datalake-storage/landing", datname="mon_data"}[1h]))
  /
(sum by (pod) (rate(cnpg_pg_stat_database_blks_hit{job="datalake-storage/landing", datname="mon_data"}[1h]))
 + sum by (pod) (rate(cnpg_pg_stat_database_blks_read{job="datalake-storage/landing", datname="mon_data"}[1h])))
```

Healthy is above 0.99 on the primary at steady state. `blks_read` also counts
reads served by the OS page cache, so a ratio of 0.95 to 0.99 is not alarming
by itself. Below 0.95 with the memory limit not close to its peak: raise
`landingDb.parameters.shared_buffers` (keep it at about 25 percent of the
limit; `hack/tests/test_postgres_sizing.py` refuses more than 40 percent) and
`effective_cache_size` together with the memory limit. Above 0.999 with
`shared_buffers` at 2GB and a working set well below it: the memory is
over-provisioned, see section 1.

Temporary-file spill (a `work_mem` that is too small for the sorts the
workload really runs):

```promql
rate(cnpg_pg_stat_database_temp_bytes{job="datalake-storage/landing", datname="mon_data"}[1h])
```

Sustained non-zero spill: raise `work_mem` within the brief's 16 to 64MB
window (it is allocated per sort per connection, 60 connections).

## 3. Checkpoint and WAL pressure (landing)

Share of checkpoints forced by WAL volume rather than by the timer, per day:

```promql
sum by (pod) (increase(cnpg_pg_stat_bgwriter_checkpoints_req{job="datalake-storage/landing"}[1d]))
  /
(sum by (pod) (increase(cnpg_pg_stat_bgwriter_checkpoints_req{job="datalake-storage/landing"}[1d]))
 + sum by (pod) (increase(cnpg_pg_stat_bgwriter_checkpoints_timed{job="datalake-storage/landing"}[1d])))
```

Above about 0.1 on most days means `max_wal_size` (4GB) is being hit before
`checkpoint_timeout`: raise it (the brief allows 2 to 4GB; going beyond means
a conscious decision about volume headroom, the WAL lives on the same 100Gi
volume as the data). Near 0 all month: it is generous, leave it.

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
landing DB. The CNPG exporter has no per-table dead-tuple metric, so the
Prometheus half is freeze-horizon and the dead-tuple half is SQL.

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

## 5. Trino JVM heap

**No Prometheus metric exists for JVM heap in this deployment**: Trino is not
scraped through a JMX exporter, so any `jvm_*` or `trino_*` query returns
nothing (checked on kind 2026-12-22). Two things work today.

Container memory against the coordinator's limit is already in section 1
(`container="trino-coordinator"`); the JVM heap is a fixed `-Xmx`
(`trino.coordinator.jvm.maxHeapSize`, 8G in prod, memory limit 10Gi), so a
working set near the limit means off-heap pressure, not heap.

Live heap occupancy and GC cost, from inside the coordinator (the image ships
a JDK; there is no `curl`, `ps` or `jmap` on the PATH, so call the JDK tools
by path). Sample it while the nightly workload is running, not at idle:

```bash
kubectl -n datalake-compute exec deploy/trino-coordinator -- sh -c \
  'J=$(echo /usr/lib/jvm/temurin/jdk-*/bin); $J/jcmd 1 GC.heap_info; $J/jstat -gcutil 1 1000 5'
```

The JDK path (`/usr/lib/jvm/temurin/jdk-*`) was checked on kind's Trino 476
image only; production runs Trino 480, so if the glob matches nothing, look
under `/usr/lib/jvm` for the JDK that image ships. Read `used` against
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
| First successful ingest into `landing` | (date) |
| Review run on | (date) |
| landing: memory peak / request, limit | |
| landing: buffer hit ratio (primary) | |
| landing: forced-checkpoint share, WAL size | |
| landing: worst table dead tuples vs trigger | |
| catalog DB: memory peak / request | |
| Trino coordinator: working set / limit, old gen % | |
| lakekeeper, nightly ingest, other containers | |
| Changes made (values keys, new numbers) | |
