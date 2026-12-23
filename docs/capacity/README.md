# Scaling: what happens when more data comes

For whoever plans to collect more, perhaps in half a year. **[M]** measured, **[C]** calculated from measurements, **[G]** guessed; dates are
2026-12-23 unless given. Two yardsticks, side by side:

| | new jobs a second | events a second |
|---|---|---|
| today, average (peaks) | 10.7 (15) [M] | 750 (1,050) [M] |
| **5x V1**, five times generation 1 | 40 (57) | 2,750 (3,850) |
| **5x today** | 55 (75) | 3,750 (5,250) |

**In one paragraph.** Neither yardstick fits today without changes; most of them are settings. The disk of `landing` fills first, at about
twice today's rate once every job gets its details [C]. Then come its 100 connections, when a second collector is needed (2.2 times today [C]), CERN's answers (55 jobs a second: enough for
5x V1, just the average of 5x today, not its peaks [C]) and the space for backups on S3 (5x today just fits [C]; step 1 helps there, too). The database itself took 5x V1 and the peaks of 5x today without
falling behind; it kept up to 7,800 events a second [M]. The nightly's time is enough up to about 7 times today [C], its memory needs a change before 5x.

```bash
hack/capacity.py --all-details                        # today, with the job details fetcher on
hack/capacity.py --v1x 5 --all-details                # five times V1
hack/capacity.py --today 5 --all-details              # five times today
hack/capacity.py --all-details --add-field mon_jdls=1000
hack/capacity.py --all-details --add-table samples=500,150
```

## Forecast without any change, details for every job

| | today | 3x V1 | 5x V1 | 5x today |
|---|---|---|---|---|
| `landing`, disk for 14 days of rows | 39 of 78 GB | 90 of 75 GB | 149 of 72 GB | 197 of 72 GB |
| full, after the nightly ingest stops | 18 days | 0 days | 0 days | 0 days |
| full, after S3 refuses the backups | 1.7 days | 0.1 days | 0.0 days | 0.0 days |
| `landing`, connections in peaks, of 100 | 76 | 119 | 119 | 162 |
| `landing`, processors in peaks, of 8 | 1.0 | 2.2 | 3.7 | 5.1 |
| change log a day | 36 GB | 79 GB | 131 GB | 178 GB |
| collectors | 1 | 2 | 2 | 3 |
| questions to CERN a second (peaks), of 114 | 22 (31) | 51 (71) | 84 (118) | 111 (156) |
| nightly with retention, of 6 hours | 0.8 | 1.8 | 3.0 | 3.9 |
| S3, files in the backup bucket | 30,000 | 66,000 | 109,000 | 149,000 |
| S3, database backups, of 2 TB for everything | 0.4 TB | 0.9 TB | 1.5 TB | 2.0 TB |
| S3, the lake, per year | 0.1 TB | 0.2 TB | 0.4 TB | 0.5 TB |

All [C], from `docs/capacity/model.yaml`. Sizes go by the average, processors, connections and questions by the peak.

## What each kind of growth hits

| More ... | Gives first, and when | Also grows | Has room |
|---|---|---|---|
| **jobs a second** | `landing`'s disk: 14 days of complete jobs fit up to about 20 a second [C]. Then connections, at a second collector: more than 2,300 events a second in peaks [C]. Then questions to CERN: 55 jobs a second [C] | everything, in proportion | the database's processors, archiving, the lake |
| **events per job** | the collector: one manages 2,300 to 3,000 a second [M, before its freezes were removed] | change log 500 bytes [C], CPU 1 ms per event [M] | disk and lake: an event overwrites a row |
| **fields in the JDL, or longer ones** | `landing`'s disk: JDLs are 85% of it [C] | backups, the nightly's memory | whatever counts events; questions to CERN |
| **a new kind of data** in its own table | rows a second x bytes decide: see the example below | change log, nightly, retention | |
| **longer history** | nothing for years: a job takes 105 bytes in the lake [M]; a year at 5x today is about 0.5 TB with old versions [C] | number of files | `landing`: it only holds `retentionDays` |
| **people reading** | Trino's 8 processors. A question over 3.5 million JDLs took 3 s alone, 5 s with 4 people at once, 10 s with 8, 18 s with 16 [M] | | Trino's memory, 0.2 GB per question [M] |

Two traps with a new table. **Never index a column that every event changes:** PostgreSQL can then no longer overwrite in place. And the ingest does not
pick a table up by itself: loading, retention and view need code.

## All limits

| Part | Limit | 5x V1 | 5x today | For the second yardstick | How known |
|---|---|---|---|---|---|
| Questions to CERN | 114 a second = 55 jobs a second; the program allows 120 and 8 connections | yes, 84; peaks of 118 wait a little | average 111: just, without room to catch up; peaks 156: no | a limit of 170 over 10 connections (step 5); the program and `values.schema.json` refuse more than 120 and 8 until they are changed. Its memory is enough: 1.5 GB with 5 million jobs waiting | [M] 114.3 a second, 48 ms per answer, 2.08 questions a job; [C] rest |
| Collector | 2,300 to 3,000 events a second each | two in peaks | three in peaks | nothing on the nodes: four fit, memory decides | [M] once, evening of 2026-12-22; [C] |
| `landing`, connections | 100 | no, 119 | no, 162 | `maxConnections: "200"` with the memory limit; the fetcher needs 3 at any rate | [C] |
| `landing`, transactions | at least 10,900 a second, of which 7,800 events, over 90 connections | yes, half | yes, two thirds | nothing; beyond that several events per statement: 100 rows per statement took 0.6 instead of 2.7 CPUs at 5x V1, and 88,000 events a second flat out [M] | [M] |
| `landing`, delay of a write | median / 99% | 1.7 / 17 ms | peaks 6 / 80 ms | | [M] at 2,860 and 5,700 events a second |
| `landing`, processors | 8 | 2.6 | 4.5 in peaks | | [M] |
| `landing`, disk | 72 GB for rows | 5 days, not 14 | 4 days, not 14 | larger volumes, see below | [C] |
| `landing`, memory | 8 GB | 0.3 GB used by processes | same | | [M] |
| Replica | | behind by 1 MB, 0.3 s | same | | [M] |
| Archiving the change log | 26 MB a second, 39 with `maxParallel: 8` | 6% | 8% | | [M]; needed: [C] |
| Files in the bucket | none found up to 125,000 (forecast: 109,000 and 149,000): writing, reading and looking up one take as long as with none | yes | yes | | [M] |
| Listing them, deleting | 0.42 ms and 0.1 s per file | a day's files: 13 minutes | 18 minutes | larger change-log files, in a new cluster only | [M] |
| Restoring | 1.1 s per file of change log, 4 at a time | a day's log: 36 minutes | 49 minutes | a base backup every day keeps it at that | [M] per file, [C] |
| Backups on S3 | 2 TB for everything | 1.5 TB; 1.0 with step 1 | 2.0 TB; 1.3 with step 1 | step 1 | [C] |
| Nightly, time | 6 hours, loading and retention | 3.0 | 3.9 | nothing; the first slice (step 3) before it grows | [M] loading 1.8 hours, retention 720 jobs a second; [C] sum |
| Nightly, memory | 8 GB | 2.8 GB; after a compaction 5.2; worst case 6.0: 50,000 jobs spread over seven compacted partitions | same; the last slice alone 4.3 GB [C] | step 3 | [M] |
| Trino's compaction | 10 GB, 100 open partitions per writer | a day: 2.5 minutes for all tables; JDLs alone 0.8 GB | about 3 minutes | see step 3 | [M]; [C] |

"50,000 files per bucket" is a recommendation in Cyfronet's guide and no limit.

## What to do, in this order

1. **Before the load doubles: `ingest.retentionDays` from `"14"` to `"5"`.** Today 14 days fit (39 of 78 GB [C]), and while V2 is in development they are the second copy of what the lake has. 5x V1 needs 53 of 72 GB with 5 days [C]; 5x today needs `"4"`. The price: a nightly that fails may
   stay unnoticed for 2.3 days (5x V1) or 1.4 days (5x today) [C], so an alert has to reach a person first.
2. **Done on `landing`, 2026-12-23: settings against dead sessions** (`tcp_keepalives_*` 60/15/4, `tcp_user_timeout: "180000"`, `idle_in_transaction_session_timeout: 10min`); see "Lessons".
   And `wal_compression: lz4` with `checkpoint_timeout: 30min`: 20% less change log than without, at 5x V1: 1,117 instead of
   1,388 KB/s, 18% fewer files, 14% fewer bytes on S3, no more CPU, no slower writes [M]. `lz4` alone saves 14% of the change log and nothing on S3.
3. **The ingest, before 5x** (domain agent; next section): lower and upper bound for the slices, narrower partitions.
4. **At twice today's rate: a second collector and `landingDb.maxConnections: "200"`.** Both together, and the memory limit checked by `hack/tests/test_postgres_sizing.py`.
5. **Before 50 jobs a second: 170 questions a second over 10 connections.** The ceilings are in the program (`Brake.MOST_REQUESTS`, `Jalien.MOST_CONNECTIONS`) and in `values.schema.json`. CERN's server answered 114 a second as fast as 15 (48 and 45 ms [M]); go up in
   steps as before and tell CERN. The owner decided on 2026-12-23 that trying does not wait for an answer.
6. **Larger volumes for `landing`** if 4 or 5 days are too few. 14 days at 5x today need 250 GB per instance [C]. The volume class cannot grow, so it means a new cluster, and the project has
   76 GB of volume quota left, against 450 GB more. Ask months ahead.
7. **Beyond 7 times today:** parse JDLs in several processes, and events in batches (a change in the collector): 100 rows per statement took 0.6 instead of 2.7 CPUs at 5x V1, and 88,000 events a second flat out [M].

### Three changes in the ingest, for whoever owns it

| Change | Where | Why [M] | What to watch |
|---|---|---|---|
| Lower bound for the first slice | `pipeline.py`, `_Pass.begin`: also ask for the lowest wanted `job_id` (as `_last_of_each_slice` does for the upper bounds) and give it to `_slice` as `after = lowest - 1` | The first slice walks through all JDLs and jobs that `landing` holds: reading it took 161, 166 and 357 s in three nightlies, the others 55 to 65, with one day of JDLs in the table. It grows with the days kept. PostgreSQL changes its plan with its statistics; `cursor_tuple_fraction` did not help in a paired test | Ask after the position is noted, not before: then a row that comes in below the bound has a later transaction and is read the next night. Do not store the bound in `unfinished` |
| No endless last slice | same place: `up_to` is `None` for the last one, so everything that arrived during the night comes at once | 223,000 JDLs in one slice, 2.8 GB; it grows with rate x length of the night | Cut again when the last slice has more than `SLICE_ROWS`. Rows left for the next night are fine as long as the noted position is the old one |
| Narrower partitions | `lake.py`, `PARTITION_WIDTH["mon_jdls_parsed"]` from 500,000 to 100,000; the existing table by hand (`docs/runbooks/ingestion-pipeline.md`, section 8) | rewriting one compacted partition: 5.2 GB in a nightly, seven one after the other 6.0. In a direct comparison 1.9 instead of 3.6 GB | 13,000 files a year at 5x V1 instead of 2,600 [C]. A week then has 245 partitions [C], and Trino allows 100 per writer: raise `iceberg.max-partitions-per-writer` first (not tried) |

Later, for speed: parsing in four processes that also build the columns took 19 instead of 80 s for 50,000 JDLs, with 2.2 GB [M]. The prototype leaves out dlt's own two columns.

## How you notice

| What | Signal that exists | Missing |
|---|---|---|
| `landing`'s disk | `DiskFullInThreeWeeks`; `cnpg_landing_tables_total_bytes` | |
| connections | `cnpg_backends_total` | an alert at 80 |
| dead or stuck session | `cnpg_backends_max_tx_duration_seconds` | an alert at 15 minutes |
| updates in place | `cnpg_landing_tables_n_dead_tup` shows the damage | the share itself: `n_tup_hot_upd` is not exported |
| change log | `cnpg_collector_wal_bytes`, `cnpg_collector_wal_fpi`; `WALArchivingFailing` | |
| replica | `cnpg_pg_replication_lag`; `CNPGClusterUnhealthy` | |
| backups | `DatabaseBackupTooOld`, `OldBackupsNotDeleted` | bytes and files in the buckets |
| job details | `JobDetailsLate`; `job_details_jobs_waiting`, `job_details_oldest_unasked_seconds`, `job_details_allowed_requests_per_second` | |
| collector | `LandingWritesStalled`; `cnpg_landing_collector_jobs_heard_of` | events it had to drop |
| nightly | `WorkflowFailed`, `IcebergIngestStale`; `container_memory_working_set_bytes` | how long each step took against its 6 hours |
| Trino, Lakekeeper | none: neither is scraped | everything |

## Two worked examples

**"20 more fields of 50 bytes in every job description"**: 1,000 bytes a job, `--add-field mon_jdls=1000`. Today: `landing` holds 56 instead of 39 GB for 14 days, still fits, but a broken nightly
fills it after 7 days instead of 18. The lake grows by 0.15 instead of 0.1 TB a year. Nothing else changes. At 5x today: 281 GB for 14 days; even 4 days need 80 of 72 GB. So: `retentionDays: "7"` today,
larger volumes before 5x. All [C].

**"A new table with 500 rows a second"** of 150 bytes, never changed: `--add-table samples=500,150`. That is 6.5 GB a day, three times everything `landing` takes today. 14 days need 157 of 78 GB: does not fit.
5 days need 56 GB and fit. The change log grows from 36 to 67 GB a day, backups to 1.2 TB, 0.6 with 5 days of rows. Written one row per statement it adds 500 of 10,900 possible transactions; better a few hundred rows
per statement. It needs a loader in the nightly, a rule in retention and a partition by time in the lake. All [C].

For anything new, collect for an hour into a test table and measure
(`select count(*), pg_total_relation_size('t') / count(*) from t`). Rows a second and bytes per row decide everything.

## Lessons of the outage of 2026-12-23

Cyfronet shut down db-2 (from 10:44 UTC), workers-1 and db-1 (11:04 to 13:04), in the middle of the load test.

- **`landing` went on writing on its one remaining instance**, and no archiving failed during those hours [M]. The test database lost both instances and stood still for two hours.
- **A machine can come back with another kernel, and PostgreSQL then refuses to start** [M]. With 7.0.0-48 the containers got another AppArmor label, and their processes could not signal each other
  ("could not signal for checkpoint: Permission denied"). k3s v1.36.8 solved it. After every kernel update restart one database node on purpose, and wait until its instance is ready
  before the next one.
- **The operator starts no second instance while a pod hangs in `Terminating` on a dead node** [M]. db-1 was back, but landing-2 stayed away as long as db-2 did not answer. If a machine is only being repaired: wait. If it is gone for good:
  `docs/runbooks/landing-replica-lost.md`.
- **A client that dies with its machine goes on doing harm.** The nightly's session stayed "idle in transaction" until it was ended by hand after 5 minutes; the system's default is about 2 hours. Meanwhile no old row version could be reused: updates in place
  fell from 99.8% to 5%, with 3,000 dead rows a second. 20 seconds after its end all was normal [M]. With the settings of step 2 such sessions were gone after about 3 minutes [M].
- **After a failover, the old timeline's change log stays on S3 for good.** Barman's retention deletes only files of the timeline of the next backup [M, on made-up backups]. With 7 days of backups that is up to 0.3 TB per failover at 5x V1 [C]. Delete it by hand
  when the old timeline's last backup has expired; no alert says so.

## How it is calculated

`model.yaml` holds the inputs with their origin; limits come from the charts. After a week of new load run `hack/capacity.py measure`, correct the file and its date, and compare.

- **Disk:** new bytes a day x days kept x 1.3 for space not reused yet, plus the collector's own tables. 24 GB stay reserved for the change log.
- **Change log:** 500 bytes per event, about 20 times the new data. It decides the size of the backups: retention plus one week in which the bucket keeps deleted files.
- **Lake:** 0.045 of the size in PostgreSQL [M], times 3 for old versions and small files [G].
- Without ingest and retention `landing` only grows: full after about 71 days with the collector's own loops, 36 with all details.

**Weakest:** the factors 1.3 and 3, the collector's 2,300 events a second, and `gzip_ratio` for base backups. The nightly was measured with the ingest image of that morning (Python 3.12), not with the one of the evening (3.14). The load test ran with made-up data on a table of 48 million jobs; per event it wrote a fifth less change log and used up to 10% less CPU than the real collector, so the forecast uses the real
database's averages over its first 21 hours.
