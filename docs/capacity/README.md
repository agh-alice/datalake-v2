# Scaling: what happens when more data comes

For whoever plans to collect more, and for whoever sees `landing`'s disk fill up. **[M]** measured, **[C]** calculated from
measurements, **[G]** guessed. Written anew on 28 December 2026, after the first full day without MLClient: it caused 72% of
the change log, nine tenths of the processor time and all but a hundredth of the transactions, and it is gone. What was
measured under its load, up to 7,800 events a second, is in the history of this file (commit ffcac39).

**In one paragraph.** One thing decides: **`landing`'s disk.** Processors, connections, change log, questions to CERN and the
nightly have room for five times generation 1. The disk holds 10 days of rows at the mean load of the last year with a
quarter to spare, and 5 days in the busiest week since 2018; five times generation 1 does not fit at all. The way out is
fewer days at once, and larger volumes before production.

## Three yardsticks

| | new jobs a second | |
|---|---|---|
| the mean of the last year | 9.5 (820,000 a day) | an ordinary week; 28 December 2026: 7.9 [M] |
| the busiest week since 2018 plus 20% | 23.4 | 19.5 in February 2020; the busiest day 25.6 (9 April 2026), the busiest hour 41.9 (10 June 2026) |
| five times generation 1 | 40.5 | the target: room for more data for each job, not for more jobs |

From ALICE's own statistics (alimonitor.cern.ch, jobs that ended, every year since 2018, read by the collector's agent on
2026-12-25) [M]. A disk fills over days: it goes by the first two. Processors and questions to CERN have to stand the busiest
hour plus 20%, 50 a second. The mean has grown by 16% a year since 2023, the lowest year.

```bash
hack/capacity.py                          # the mean of the last year: what is full, what is tight, what to do
hack/capacity.py --busy --days 5          # the busiest week plus 20%, with 5 days of rows
hack/capacity.py --v1x 5 --days 10
hack/capacity.py --add-field mon_jdls=1000
hack/capacity.py --add-table samples=500,150
```

## Forecast

With `trace_text`, the packed text of each trace, which comes at the turn of the year. All [C], from `docs/capacity/model.yaml`.

| | mean of the last year | busiest week + 20% | 5x V1 |
|---|---|---|---|
| `landing`, disk for 14 days of rows (the nightly may stand still for) | 63 of 97 GB (9.6 days) | 156 of 82 GB (0.0 days) | 270 of 63 GB (0.0 days) |
| `landing`, disk for 10 days of rows (the nightly may stand still for) | 45 of 97 GB (14.8 days) | 111 of 82 GB (0.0 days) | 193 of 63 GB (0.0 days) |
| `landing`, disk for 7 days of rows (the nightly may stand still for) | 32 of 97 GB (18.7 days) | 78 of 82 GB (0.4 days) | 135 of 63 GB (0.0 days) |
| `landing`, disk for 5 days of rows (the nightly may stand still for) | 23 of 97 GB (21.3 days) | 56 of 82 GB (3.0 days) | 96 of 63 GB (0.0 days) |
| a volume that holds 10 days with a quarter free | 108 GiB | 211 GiB | 338 GiB |
| change log a day | 14 GB | 36 GB | 62 GB |
| a replica that is away is lost after | 36 hours | 14 hours | 8 hours |
| `landing`, connections, of 250 | 35 | 35 | 35 |
| `landing`, processors in peaks, of 8 | 0.2 | 0.5 | 0.8 |
| changes of status a second in peaks, 2,180 tried | 68 | 167 | 289 |
| questions to CERN a second (peaks), of 114 | 20 (28) | 50 (69) | 86 (120) |
| nightly with retention, of 6 hours (the first after a failover) | 0.5 (1.0) | 1.3 (2.3) | 2.2 (4.1) |
| S3, files in the backup bucket | 12,000 | 30,000 | 52,000 |
| S3, database backups, of 2 TB for everything | 0.4 TB | 0.9 TB | 1.6 TB |
| S3, the lake, per year | 0.23 TB | 0.57 TB | 0.98 TB |
| ... and its old versions, constant | 0.11 TB | 0.26 TB | 0.45 TB |

The nightly's hours are those of `avx2-0`; a worker needs twice as long. Old versions of the lake's files are an amount
that does not add up over the years, so they have a line of their own.

## `landing`'s disk: the plan

| `ingest.retentionDays` | fits up to, as a mean over those days | with a quarter of the room to spare, up to |
|---|---|---|
| 14 | 13.8 jobs a second | 10.7 |
| 10 | 18.3 | 14.4 |
| 7 | 24.2 | 19.3 |
| 5 | 30.8 | 25.1 |

[C], with 14 days of `job_status_changes` and the texts as measured in their first 24 hours (836 bytes a row; 1,120 had been planned).
On 28 and 29 December 2026 CERN ended 11.1 and 12.7 jobs a second, 9.5 is the last year's mean.

1. **Now: 14 days,** the owner's decision of 12 July 2026. `landing` is then the second copy of everything the lake has:
   on 27 December that made it possible to load the lake anew within an hour. The first deletion comes on 6 January 2027, 02:00 UTC.
2. **12 days from the night of 8 January 2027, 10 from the night of the 10th** (the owner, 28 December: "yes. If we don't
   lose anything, of course"): each step only when the deletions before it have been seen to be clean, with a verified base
   backup before it. That was decided for 100 GiB, where fourteen did not fit: 68 of 65 GB. In 130 GiB they
   do, 63 of 97 GB, up to 13.8 jobs a second; at 12.7 it is 85, and ten days take 60. The owner's yes stands (30 December). Each of the
   two nights deletes three days of jobs, some 2.5 million: about an hour [C].
3. **When, with ten days, a week brings more than 18 jobs a second as a mean: 7 days; more than 24: 5,** which is the setting for
   a week like the busiest of 2026 plus 20% (23.4) if the nightly is to have a few days to spare. It is one line in
   `envs/prod/orchestration/values.yaml`, live within minutes, and it works the next night. In 2026 the busy weeks were in April and
   June. `DiskFullInThreeWeeks` says so in time, **once an alert reaches a person.**
4. **Before production: volumes of 250 GiB instead of 130,** which hold 10 days in the busiest week plus 20% with a quarter
   free; five times V1 needs 354. The volumes grow in place, but only while no pod has them: one instance after the other,
   copies first, the primary after a switchover (platform repository, `addons/cluster-manifests/storageclass-typed.yaml`).
   It takes 360 GB more of the project's volume quota, and some 50 of 2,000 GB are free after this step [M, 2026-12-30]. Ask weeks ahead.

## In full size, 26 and 27 December 2026

Tried, not calculated, with `landing` holding 14 days (15.3 million jobs), the ingest as it is since 2026-12-27 and the real S3, on a machine with the processor of `avx2-0` and the database nodes
(Intel, 3.2 GHz). The worker nodes have an older one (AMD, 2.3 GHz) and need about twice the time: one busy processor does nearly all of the work.

| | jobs | Intel [M] | on a worker [C] | memory [M] | its own disk [M] |
|---|---|---|---|---|---|
| the highest day since 2018 plus 20% | 2.63 million ended | 41 min | 1.4 hours | 3.0 GiB | 0.7 GB |
| ... and a failover before it: three days again | 4.71 million | 1.4 hours | 3 hours | 3.7 GiB | 1.2 GB |
| an empty lake, filled from 5 days | 4.49 million | 1 hour | 2.1 hours | 1.6 GiB | 1.1 GB |
| everything again, 14 days (code of before) | 15.29 million | 3.6 hours | 6.2 to 7.6 hours, more than the 6 a night has: it goes on the next night | 2.1 GiB | 3.0 GB |
| retention, each job compared before it goes | 1.47 million | 24 min | 0.9 hours, 480 jobs a second | 3.1 GiB | |

Nothing was missing or double in any of them. With 14 days in `landing` a night takes 2.5 minutes more than with a few: noting its position and cutting the slices 70 s, the first slice 74 s [M].

**The database under the collector's load,** 2026-12-27, with the settings of that day and a nightly beside it [M]: at 2,180 changes a second, ten times the highest hour since 2018, the primary uses 1.2 of 8
processors (1.0 to 1.1 without), writes 1.2 MB/s of change log, and the copies are 0.2 s behind. The heaviest minute the new collector can make, 2 million waiting changes at once after 20 minutes without a
database: 2.1 processors, 7.2 MB/s. At that load it keeps 15 minutes in memory, then it drops and counts what it drops; at the rate of these days, 40 to 60 changes a second, it is 9 to 14 hours [C].

## All limits

| Part | Limit | mean of the last year | 5x V1 | What to do then | How known |
|---|---|---|---|---|---|
| `landing`, disk | 130 GiB, of which 26 GB stay for the change log | 48 of 97 GB with 10 days | does not fit | the plan above | [C] |
| ... when S3 refuses the change log | what is free then, less 15 GB: then `wal-guard` gives the backups up and the database goes on | 96 hours with 10 days, and 24 more until it is full | none | an alert that reaches a person; `docs/runbooks/volume-full.md` | [C]; the stop itself [M] |
| `landing`, connections | 250 | 11 in use at most, 35 with Trino's | the same: they do not grow with the jobs | | [M] |
| `landing`, processors | 8, shared with the catalog and replicas | 0.11 as a mean, 0.43 in the busiest 5 minutes | 0.8 in peaks | | [M]; [C] |
| `landing`, memory | 20 GiB, `shared_buffers` 8 GB | 9 GiB in use, the rest is file cache | same | a node has 31 GiB | [M] |
| `landing`, transaction ids | every table is frozen again after 200 million | every 111 days | every 26 | what stops it is a transaction or a temporary table left open: `docs/runbooks/xid-wraparound.md` | [C] |
| Replica | 20 GB of change log wait for one that is away | 35 hours | 8 hours | then it catches up from S3 or is copied anew | [C] |
| Collector | two, each hears everything; 0.3 of 1.5 GiB, 0.2 processors | 48 changes a second | 207, in peaks 289; 2,180 tried | try more before it comes | [M] |
| Questions to CERN | 114 a second = 54 jobs a second. **Our own ceiling, not CERN's:** a mean of 120, 200 in peaks, 8 connections | 20 | 86; peaks of 120 | `Brake.MOST_REQUESTS`, `Jalien.MOST_CONNECTIONS` and `values.schema.json` in cern-jobs-collector, in steps, and tell CERN | [M] 114.3 a second, 48 ms an answer; 2.12 questions a job |
| Fetcher, memory | 2 GB heap, 3 GiB | 0.9 to 1.3 GiB | a day without CERN: 7 million entries; 5 million took 1.5 GB | larger heap | [M]; [C] |
| Nightly, time | 6 hours for all tries | 0.5; after a failover 1.0 | 2.2; 4.1 | `activeDeadlineSeconds.nightly` up to 36000: weekly maintenance starts on Sunday at 12:00 and gives way to a running nightly | [M] in full size; [C] |
| ... on a worker, when `avx2-0` is away | the same | 1.1; 1.9 | 4.4; 8.1: cut off, it goes on the next night | the same | [C] |
| Nightly, memory | 12 GiB | 1.6 | 3.2; 3.7 after a failover | | [M] |
| Archiving the change log | 20 to 26 MB a second; 26 to 39 with `maxParallel: 8` | 0.2 | 0.7 | | [M]; needed: [C] |
| Files in the backup bucket | none found up to 125,000 | 12,000 | 53,000 | | [M] |
| Restoring | 1.1 s to fetch a file of change log, 4 at a time | a day's log: 4 minutes, **without** the base backup and without replaying it | 17 minutes | not measured as a whole: try it before V2 counts | [M] per file, [C] |
| Backups on S3 | 2 TB for everything | 0.35 TB with 10 days | 1.5 TB with 10 days | fewer days; `backups.landing.retention` | [C] |
| Trino | 12 GiB, heap 8 (10 until 2 January 2027: killed twice on the 1st, by large questions and the clients in its container) | 8.9 at most on 28 December, 9.2 before it was killed; a load beside it changes nothing: 6 to 7 s for a consumer's question over three views, asked 141 times | | the limit further; the node has 31 | [M, 2026-12-28] |
| Trino, people reading | 8 processors | a question over 3.5 million JDLs: 3 s alone, 5 with 4 people at once, 10 with 8, 18 with 16 | | | [M] |
| Trino's compaction | 2.4 GB a query, portions of 2 million job ids | 0.83 GB | about 3 minutes for a day | | [M]; [C] |

"50,000 files per bucket" is a recommendation in Cyfronet's guide and no limit. Once the databases' backups move into locked
buckets, `landing`'s takes the place of "Backups on S3": `docs/runbooks/backup-vaults.md`, "How much is held".

Two traps with a new table. **Never index a column that is updated often:** PostgreSQL can then no longer overwrite in place
(94% of the updates of `job_info` do [M]). And the ingest does not pick a table up by itself: loading, retention, check and view need code.

### `landing`'s PostgreSQL settings

Measured on a copy on a machine of its own, 14 days of rows, up to five times the load of December 2026 (2026-12-24 to 26). The collector's writes were as fast under every setting tried: median 1.8 ms at that
load, 6.5 ms at five times [M]. So none of this is urgent for the collector; it decides how long the nightly takes and how much change log is written. The signs, as queries with thresholds: `docs/runbooks/first-month-right-sizing.md`, sections 2 to 4.

| Sign, on most days | Change | What restarts | What is known |
|---|---|---|---|
| read again from disk > 1 x the database's size a day | memory limit 20 to 24 GiB, `effective_cache_size` to 18GB with it | nothing, it changes in place | 8 to 20 GiB made the nightly's queries a third shorter after a restart: 438 to 296 s [M]. 24: not tried. A node has 31 GiB, so that is the last step; then fewer days ("the plan", above), or larger nodes |
| forced checkpoints > 0.1 of all | `max_wal_size` 4GB to 8GB | nothing, a reload | 1 to 4 GB saved 10% of the change log at five times the load, and half to three quarters of the pages checkpoints write [M]. 8: not tried. Price: 4 GB of the volume, and up to 4 instead of 2 GB to replay after a crash [C] |
| dead rows > 0.1 of the live ones | `autovacuum_vacuum_cost_limit` to 1000 | nothing, a reload | not tried; `job_info` stayed at 0.03 to 0.04 at five times the load [M] |
| temporary files > 1 GB a day | who writes them, first; then `work_mem` for that one, in its own connection | nothing | with 1 GB the nightly's went from 4.2 GB to 0 [M], so the ingest is to ask for that itself. The server's value stays at 64MB: 20 of Trino's joins at once take 2.2 GB with it, and with 1 GB each they got the database killed, 29 s without it [M] |
| connections > 200 of 250 | who holds them, first; then `max_connections` | **every instance**, the primary by hand while `primaryUpdateStrategy` is `supervised` | allowing 250 instead of 100 costs nothing [M]; 250 in use were not tried. A restore needs as many as the change log says, or it hangs |

`shared_buffers` is not on the list: 8 instead of 2 GB brought 9% once it was full and nothing right after a restart [M], and it restarts every instance.

### Later, for the nightly's speed

Parsing in four processes that also build the columns took 19 instead of 80 s for 50,000 JDLs, with 2.2 GB [M, 2026-12-23]. The prototype leaves
out dlt's own two columns. Not needed below ten times today.

## How you notice

| What | Signal that exists | Missing |
|---|---|---|
| `landing`'s disk | `DiskFullInThreeWeeks`; `cnpg_landing_tables_total_bytes` | |
| connections | `cnpg_backends_total` | an alert at 200 |
| dead or stuck session | `cnpg_backends_max_tx_duration_seconds` | an alert at 15 minutes |
| updates in place | `cnpg_landing_tables_n_dead_tup` shows the damage | the share itself: `n_tup_hot_upd` is not exported |
| change log | `cnpg_collector_wal_bytes`, `cnpg_collector_wal_fpi`; `WALArchivingFailing` | |
| replica | `cnpg_pg_replication_lag`; `CNPGClusterUnhealthy`; `cnpg_pg_replication_slots_pg_wal_lsn_diff` against 20 GB | |
| transaction ids | `LandingDBXidAgeHigh` at 1,000 million: 2 to 3 days after freezing has stopped, at 5x; 2 more to the standstill | |
| backups | `DatabaseBackupTooOld`, `OldBackupsNotDeleted`, `WALArchivingStopped`, `WALGuardNotWorking` | |
| S3 | `S3NearlyFull` at 80% and 95% of the grant's 2 TB, `S3FullInThirtyDays`; `s3_bucket_bytes` and `s3_bucket_objects` per bucket, old versions included | |
| job details | `JobDetailsLate`; `job_details_jobs_waiting`, `job_details_oldest_unasked_seconds`, `job_details_allowed_requests_per_second` | |
| collector | `JobsCollectorGone`, `JobsCollectorDeaf`, `JobsCollectorBehind`, `JobsCollectorJobInfo`, `JobsCollectorDrops` | |
| nightly | `WorkflowFailed`, `IcebergIngestStale`; `container_memory_working_set_bytes` | how long each step took against its 6 hours |
| weekly maintenance | `IcebergMaintenanceStale`, if it is not started | that it gave way to a nightly: it says so in its log only, and succeeds |
| Lakekeeper | requests, answer times, database pools (`docs/runbooks/`, its PodMonitor) | alerts |
| Trino | its container's memory and restarts | its own metrics (pull request 67, parked) |

## Two worked examples

**"20 more fields of 50 bytes in every job description"**: 1,000 bytes a job, `--add-field mon_jdls=1000 --days 10`. `landing` needs 59 instead of
48 GB of 65: it fits, but a nightly may then stand still for 1.4 days instead of 4.6. So 7 days: 41 GB and 5.3 days. Change log 16 instead of 15 GB a day. All [C].

**"A new table with 500 rows a second"** of 150 bytes, never changed: `--add-table samples=500,150`. That is 6.5 GB a day, nearly twice
everything `landing` takes for the jobs, and 10 days need 132 of 65 GB: does not fit, nor do 5 (66). So either volumes of 250 GiB first,
or a table like `job_status_changes`: a partition a day that is dropped after a few days, and the lake keeps all of them. It needs a loader, a
check and a view. Written a few hundred rows a statement. All [C].

For anything new, collect for an hour into a test table and measure
(`select count(*), pg_total_relation_size('t') / count(*) from t`). Rows a second and bytes per row decide everything.
**Texts that resemble each other** are packed with a dictionary before they are written: `trace_text` takes 1,121 bytes that way, 3,507 with
PostgreSQL's own lz4 [M]. At several times this load large texts belong into the object store, with a reference in the database.

## S3

One limit for all buckets of the grant: 2 TB (2,000 GiB) and 5 million files. On 2026-12-24 51 GB were used, 2.4%. What grows, and what can go when `S3NearlyFull` fires:

- **Closed directories** of the databases (`closed` in `envs/prod/storage/values.yaml`): Barman deletes only in the directory that is in use. When their `retention` has passed nobody needs them.
- **Change log of old timelines** after a failover: `hack/db-backups.sh old-wal <directory>`.
- **Deleted files** stay as old versions for 7 days (backups) and count until then.
- **Replaced files of the lake** stay up to 44 days since 2 January 2027 (28 before): 0.11 TB at the mean of the last year, 0.45 at 5x V1 [C]. Beside 5x V1's backups 2 TB are full with 30 days as they were with 14: ask for more before the load grows so far. The days: `OLD_VERSION_DAYS` in `hack/lake-versioning.sh`.
- **Fewer days**: `backups.landing.retention`; every day less saves one day of change log and one base backup.

## Lessons of the outage of 2026-12-23

Cyfronet shut down db-2 (from 10:44 UTC), workers-1 and db-1 (11:04 to 13:04), in the middle of the load test.

- **`landing` went on writing on its one remaining instance**, and no archiving failed during those hours [M]. The test database lost both instances and stood still for two hours.
- **A machine can come back with another kernel, and PostgreSQL then refuses to start** [M]. With 7.0.0-48 the containers got another AppArmor label, and their processes could not signal each other
  ("could not signal for checkpoint: Permission denied"). k3s v1.36.8 solved it. After every kernel update restart one database node on purpose, and wait until its instance is ready
  before the next one.
- **The operator starts no second instance while a pod hangs in `Terminating` on a dead node** [M]. db-1 was back, but landing-2 stayed away as long as db-2 did not answer. If a machine is only being repaired: wait. If it is gone for good:
  `docs/runbooks/landing-replica-lost.md`.
- **A client that dies with its machine goes on doing harm.** The nightly's session stayed "idle in transaction", with a cursor open, until it was ended by hand after 5 minutes; the system's default is about 2 hours. Meanwhile no old row version could be reused: updates in place
  fell to 5%, with 3,000 dead rows a second, and were back at 99.8% 20 seconds after its end. Repeated on purpose: from 99.5% to 4% and back [M]. With the settings of 23 December (`tcp_keepalives_*` 60/15/4, `tcp_user_timeout` 180 s, `idle_in_transaction_session_timeout` 10 min) such sessions were gone after about 3 minutes [M]: `tcp_user_timeout` decides, not the keepalives' two.
  A living client that keeps a cursor open and does nothing has 10 minutes. One that is only idle inside a transaction, without a cursor, did no harm [M].
- **After a failover, the old timeline's change log stays on S3 for good.** Barman's retention deletes only files of the timeline of the next backup [M, on made-up backups]. With 7 days of backups that is up to 0.3 TB per failover at 5x V1 [C].
  Seen with real backups on 2026-12-24, too; known and open in Barman ([#1245](https://github.com/EnterpriseDB/barman/issues/1245), [#1252](https://github.com/EnterpriseDB/barman/issues/1252)). `hack/db-backups.sh old-wal <directory>` lists what no base backup needs any more,
  `--delete` removes it: files numbered below the first one of the oldest usable base backup, on every timeline. The bucket keeps them for another week. Once `retention` days after a failover are enough; not by hand.

## How it is calculated

`model.yaml` holds the inputs with their origin; limits come from the charts. After a week of new load run `hack/capacity.py measure`, correct the file and its date, and compare.

- **Disk:** new bytes a day x days kept x 1.3 for space not reused yet, plus 14 days of `job_status_changes` and a year of `job_counts`. 26 GB (24 GiB) stay reserved for the change log.
- **Change log:** 1.5 times the new bytes, and 1,170 bytes for each row that is written over: together the 11.0 GB of the day measured.
- **Backups:** a base backup takes 0.16 of the database, the change log 0.46 of its size [M]; what is packed already (`trace_text`) counts whole. Eight days, and seven more in which the bucket keeps deleted files.
- **Lake, per year:** the new rows, each at `lake_bytes` [M: `job_info`, description, trace, the history of statuses,
  `trace_text` from 583 texts; `trace_usage` from made-up rows]; a table without it at 0.045 of its size in
  PostgreSQL [M]. No factor.
- **Lake, old versions**, an amount: a night writes anew every partition that holds a changed row (`rewritten_days`),
  and a replaced file is held up to 44 days: 7 before the maintenance may remove it, up to 7 until that Sunday, 30 as an
  old version in the bucket. It is that much only if the bucket's rule does remove them
  (`docs/runbooks/lake-versioning.md`, "If old versions are not removed"). Manifests and table metadata are not counted.
- Without ingest and retention `landing` only grows: full after about 28 days.

**Weakest:** the factor 1.3, because retention has not deleted anything yet (look on 13 January); `rewritten_days`, one
day of changes on a lake three days old; one day of measurement, a Sunday and a Monday over Christmas; the size of
`trace_text`, from 583 texts; the time retention takes for it, not tried. Raw data of the load tests: `research/load-test-2026-12-23/` and `research/landing-settings-2026-12-26/` in the project's private repository.
