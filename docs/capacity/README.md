# Scaling: what happens when more data comes

**MLClient is switched off** (`docs/runbooks/mlclient.md`). What is said here of one "collector", with its 2,300 to 3,000 events a second, its connections, its memory and the `monitor_*` tables, was measured on MLClient, and `model.yaml`
still counts it: the forecast has not been redone without it. The first hour without it (27 December 2026, 12:40 to 13:45 UTC, a quiet Sunday) against that morning, on the primary of `landing` [M]: 15 transactions a second instead of 1,295, 0.19 processors instead of 1.00, 9 sessions instead of 35, and at most 10 GB of change log a day instead of 40. So there is more room than the forecast says. Of the new collector: "In full size", below.

For whoever plans to collect more, perhaps in half a year. **[M]** measured, **[C]** calculated from measurements, **[G]** guessed; dates are
2026-12-23 unless given. Three yardsticks, side by side:

| | new jobs a second | events a second |
|---|---|---|
| today, average (peaks) | 10.7 (15) [M] | 750 (1,050) [M] |
| **what ALICE has really had, plus 20%:** the busiest week since 2018 (19.5 in February 2020) | 23.4, the column "3x V1" below (24.3) | 1,650 [C] |
| **5x V1**, five times generation 1 | 40.5 (57) | 2,750 (3,850) |
| **5x today** | 53.5 (75) | 3,750 (5,250) |

**Which one counts for what.** ALICE's own statistics (alimonitor.cern.ch, jobs that ended, every year since 2018, read by the collector's agent on 2026-12-25) [M]: mean of the last year 9.5 a second,
busiest week 19.5, busiest day 25.6 (9 April 2026), busiest hour 41.9 (10 June 2026). December 2026 so far has 10.1, so "today" is an ordinary month. **A disk fills over weeks: it has to hold the busiest week plus 20%,
the column "3x V1".** Connections, processors and questions to CERN have to stand the busiest hour plus 20%: 50 a second, between the last two columns, for an hour. Five times V1 as a mean, all day
long, would be 1.6 times the busiest day of nine years: that is room for MORE DATA PER JOB (new fields, new tables), not for more jobs. The mean has grown by 16% a year since 2023, the lowest year.

**In one paragraph.** Neither of the two large yardsticks fits today without changes; most of them are settings. **The nightly's memory comes first, and not because of growth:** rewriting one JDL partition that Trino has
compacted takes most of the old limit, and compacted partitions exist from the first Sunday on, at today's rate. Then, as the load grows: the disk of `landing` at about 1.2 times today's rate (1.6 before `trace_usage` and 14 instead of 7 days of `job_status_changes`, 2026-12-27; without MLClient, which this still counts, 1.3), once every job gets its
details [C]; the time of a nightly after a failover (3.5 times today [C]); our own ceiling for questions to CERN (55 jobs a second: enough for 5x V1, just the
average of 5x today, not its peaks [C]); the space for backups on S3 (5x today does not fit without step 2 [C]). The database itself took 5x V1 and the peaks of 5x today without
falling behind; it kept up to 7,800 events a second [M].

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
| `landing`, disk for 14 days of rows | 53 of 65 GB | 119 of 43 GB | 199 of 19 GB | 263 of 8 GB |
| full, after the nightly ingest stops | 4 days | 0 days | 0 days | 0 days |
| S3 refuses the backups: `wal-guard` gives them up after | 13 hours | 0 hours | 0 hours | 0 hours |
| ... the 15 GB that are free then would last | 10 hours | 4 hours | 3 hours | 2 hours |
| ... full without `wal-guard`, after | 0.9 days | 0.0 days | 0.0 days | 0.0 days |
| `landing`, connections in peaks, of 250 | 76 | 119 | 119 | 162 |
| `landing`, processors in peaks, of 8 | 1.0 | 2.2 | 3.7 | 5.1 |
| change log a day | 36 GB | 81 GB | 134 GB | 182 GB |
| collectors | 1 | 2 | 2 | 3 |
| questions to CERN a second (peaks), of 114 | 22 (31) | 51 (71) | 84 (118) | 111 (156) |
| nightly with retention, of 6 hours (the first after a failover) | 0.9 (1.8) | 2.0 (4.1) | 3.4 (6.8) | 4.5 (9.0) |
| a replica that is away is lost after | 14 hours | 6 hours | 4 hours | 3 hours |
| S3, files in the backup bucket | 30,000 | 67,000 | 112,000 | 152,000 |
| S3, database backups, of 2 TB for everything | 0.5 TB | 1.2 TB | 2.0 TB | 2.7 TB |
| S3, the lake, per year | 0.4 TB | 0.9 TB | 1.5 TB | 2.0 TB |

All [C], from `docs/capacity/model.yaml`; `hack/capacity.py` with the options above adds what to do. Sizes and hours go by the average, processors and connections by the peak. Questions to CERN by both: in peaks jobs
wait, but an average above nine tenths of the ceiling leaves no room to catch up.

The lake's line counts `trace_usage` by its own 242 bytes a row (made-up, random numbers, so likely high) and, since the
history of every job's status is kept there for good, `job_status_changes` by 12 (made-up rows); the text below was
written without either.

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

## What each kind of growth hits

| More ... | Gives first, and when | Also grows | Has room |
|---|---|---|---|
| **jobs a second** | `landing`'s disk: 14 days of complete jobs fit up to about 13 a second [C]. Then connections, at a second collector: more than 2,300 events a second in peaks [C]. Then the nightly after a failover, and questions to CERN: 55 jobs a second [C] | everything, in proportion | the database's processors, archiving, the lake |
| **events per job** | the collector: one manages 2,300 to 3,000 a second [M, before its freezes were removed] | change log 480 bytes [C], CPU 1 ms per event [M] | disk and lake: an event overwrites a row |
| **fields in the JDL, or longer ones** | the nightly's memory, then `landing`'s disk: JDLs are 85% of it [C] | backups, time of the nightly | whatever counts events; questions to CERN |
| **a new kind of data** in its own table | rows a second x bytes decide: see the example below | change log, nightly, retention | |
| **longer history** | S3's 2 TB. A job takes 105 bytes in the lake [M], a year at 5x today about 0.5 TB with old versions [C]. Beside the backups that is 1.5 years with step 2, no room at all without it | number of files | `landing`: it only holds `retentionDays` |
| **people reading** | Trino's 8 processors. A question over 3.5 million JDLs took 3 s alone, 5 s with 4 people at once, 10 s with 8, 18 s with 16 [M] | | Trino's memory, 0.2 GB per question [M] |

Two traps with a new table. **Never index a column that every event changes:** PostgreSQL can then no longer overwrite in place. And the ingest does not
pick a table up by itself: loading, retention and view need code.

## All limits

| Part | Limit | 5x V1 | 5x today | For the second yardstick | How known |
|---|---|---|---|---|---|
| Nightly, memory | 12 GiB (16 around the lake's move; until 2026-12-23 8). With partitions of 200,000 ids 3.2 GiB, 3.7 after a failover [M, 2026-12-27] | 1.0 GiB without compacted partitions, 3.7 for a slice in one, 5.0 in a whole nightly, **5.9 for a slice spread over seven** (6.6 with file cache). With partitions of 100,000 ids 2.2 | same | step 1 | [M] |
| `landing`, disk | 19 or 8 GB for rows; the rest holds the change log, 14 days of the new collector's list and the `monitor_*` tables at their largest | 1 day, not 14; 3 without MLClient | none; 1 without MLClient | step 2; larger volumes, step 7 | [C] |
| ... when S3 refuses the change log | what is free then, less 15 GB: then `wal-guard` gives the backups up and the database goes on | **2.7 hours** with 4 days of rows | **1.8 hours** with 3 days | an alert that reaches a person; fewer days, larger volumes; `docs/runbooks/volume-full.md` | [C]; the stop itself [M] |
| `landing`, connections | 250, until 2026-12-27 100 | 119 | 162 | nothing | [C] |
| Nightly, time | 6 hours, loading and retention | 3.0 | 4.0 | step 5 | [M] loading 1.8 hours, retention 720 jobs a second; [C] sum |
| ... the first one after a failover | the same | 6.3: killed before retention | 8.4 | step 5: `activeDeadlineSeconds.nightly` up to 36000 | [C]: it reads three days of JDLs again |
| ... the first one after a restore or a new major version | the same | about 6 hours with 4 days of rows | about 6 with 3 days | plan it like that: the lake lags, nothing is lost, a run that is cut off goes on the next night | [C] from [M]: it reads everything, 1.47 ms a job, one CPU busy all the time. 2.0 million jobs took 52 minutes on 2026-12-25; 14 days of 0.76 million jobs are 4.3 hours |
| Questions to CERN | 114 a second = 55 jobs a second. **Our own ceiling, not CERN's:** the program allows 120 over 8 connections and keeps 5% below | average 84; peaks of 118 wait a little | average 111: no room to catch up; peaks 156: no | 170 over 10 connections, which makes 162 (step 6) | [M] 114.3 a second, 48 ms per answer, for 36 minutes; 2.08 questions a job from 3,777 questions; [C] rest |
| Fetcher, memory | 2 GB heap, 3 GiB | a day without CERN: 7 million entries | 9.2 million | larger heap; 5 million entries took 1.5 GB [M] | [C]: a job without JDL and trace is two entries |
| Collector | 2,300 to 3,000 events a second each | two in peaks | three in peaks | four fit on the two nodes, two on one. If a node fails, only two are left | [M] once, evening of 2026-12-22; [C] |
| Worker nodes, memory | 55 GiB each | two collectors, a nightly and the fetcher on one (the nightly's load prefers `avx2-0`, outside the workers, since 2026-12-27): about 35 as used so far (a collector 11 at most [M]), 52 with what collectors request | same | a third collector goes to the other node; if one node fails, it stays away | [C] |
| `landing`, transactions | at least 10,900 a second, of which 7,800 events, over 90 connections | yes, half | yes, two thirds | beyond that several events per statement: 100 rows per statement took 0.6 instead of 2.7 CPUs at 5x V1, and 88,000 events a second for three minutes [M] | [M], runs of 2 to 4 minutes at the ceiling |
| `landing`, transaction ids | every table has to be frozen again after 200 million | every 14 hours | every 10 hours | nothing: one worker froze 9 to 16 MB a second beside 5x load, a day brings 11 GB, so a quarter of an hour in every ten. What stops it is a transaction or a temporary table left open: `docs/runbooks/xid-wraparound.md` | [M] 1.46 ids per event on the real database, and the freezing; [C] |
| `landing`, delay of a write, median / 99% | | 1.8 / 18 ms | peaks 6 / 80 ms | | [M] at 2,850 and 5,700 events a second |
| `landing`, processors | 8, shared with the catalog and replicas | 2.7; peaks 3.7 [C] | 3.6 [C]; peaks 4.5 | | [M] at the same two rates |
| `landing`, memory | 20 GiB | `shared_buffers` and 0.6 GB for 95 processes; the rest is file cache, which fills whatever the limit leaves | same | a node has 31 GiB | [M] |
| Replica | keeps up; when it is away, 20 GB of change log wait for it | behind by 1 MB, 0.3 s. **Lost after 4 hours away** | lost after 3 hours | then it catches up from S3 or is copied anew | [M]; [C] |
| Archiving the change log | 20 to 26 MB a second, by content; 26 to 39 with `maxParallel: 8` | 1.5 | 2.0 | | [M]; needed: [C] |
| Files in the bucket | none found up to 125,000 (forecast: 105,000 and 143,000): writing, reading and looking up one take as long as with none | yes | yes | | [M] |
| Listing them, deleting | 0.42 ms and 0.1 s per file | a day's files: 13 minutes | 17 minutes | larger change-log files, in a new cluster only | [M] per file |
| Restoring | 1.1 s to fetch a file of change log, 4 at a time | a day's log: 35 minutes, **without** the base backup and without replaying it | 47 minutes | not measured as a whole: try it before V2 counts | [M] per file, [C] |
| Backups on S3 | 2 TB for everything | 1.5 TB; 1.0 with step 2 | 2.0 TB; 1.2 with step 2 | step 2 | [C] |
| Trino's compaction | 10 GB; 350 partitions at once worked, 700 did not | a day: 2.5 minutes for all tables; JDLs alone 0.8 GB | about 3 minutes | step 1 | [M]; [C] |

"50,000 files per bucket" is a recommendation in Cyfronet's guide and no limit.

## The locked vaults

Once the databases' backups are moved into buckets that nobody can empty before the locks end, `landing`'s vault holds
**280 GB at today's rate** (220 of them locked) once `landing` keeps 14 days of rows, 490 GB at 3x V1 with 7 days, 670 GB
at 5x V1 with 4 and 830 GB at 5x today with 3 [C]; the other vault about 15 GB. This takes the place of "S3, database
backups" above, which is the ordinary bucket: it keeps old versions for 7 days, the vault for one. The table by day and
what it assumes: `docs/runbooks/backup-vaults.md`, "How much is held".

## What to do, in this order

1. **Now, at today's rate: the nightly's memory.** Its limit is 12 GiB since 2026-12-23, against being killed. The cure is `PARTITION_WIDTH["mon_jdls_parsed"]`, 200,000 ids since 2026-12-25 (next section); a table made before keeps 500,000 until it is altered. A nightly that is killed for memory is killed again every
   night, and retention does not run either.
2. **Before the next busy weeks (in 2026 they were in April and June): `ingest.retentionDays` from `"14"` to `"7"`.** At the busiest week plus 20%, 14 days need 115 of 48 GB, 7 days 57, 5 days 41. Without MLClient there are 58 GB instead of 48, so 7 days just fit and 5 leave room for a nightly that breaks [C].
   **Before the load doubles for good: to `"5"`, and the new collector's list (`job_status_changes`) from 14 days to 2 (`KEEP_DAYS` in `cern-jobs-collector.collector.settings`).** Today 14 days fit (39 of 70 GB [C]), and while V2 is in development they are the second copy of what the lake has. 5x V1 needs `"4"` (43 of 51 GB [C]), 5x today `"3"` (42 of 49).
   The price: a nightly that fails may stay unnoticed for 1.0 day (5x V1) or 0.6 days (5x today), and an S3 that refuses the change log for 2.7 or 1.8 hours before the backups are given up [C]. **So an alert has to reach a person first**; today none does.
   **What the `monitor_*` tables cost while MLClient writes them** (it is off: they get no new rows, and what they hold can be dropped by hand): the CPU use of every job, written and dropped within hours, read by nobody. At five times the load they need 24 GB at their largest [C, if they grow with the jobs], as much as two days of rows. Without them 5x V1 has room for 5 days and 5x today for 4, and a broken nightly may stand for 2.6 and 1.5 days.
3. **Done on `landing`, 2026-12-23.** Settings against dead sessions (`tcp_keepalives_*` 60/15/4, `tcp_user_timeout: "180000"`, `idle_in_transaction_session_timeout: 10min`; "Lessons").
   `wal_compression: lz4` with `checkpoint_timeout: 30min`: 19% less change log than without both, at 5x V1 and in whole checkpoint intervals: 394 instead of 488 bytes an event, 13% fewer bytes on S3, no more CPU, no slower writes [M]. The rarer checkpoints do most of it:
   alone they bring 16%, `lz4` alone 12% and nothing on S3. At 5x V1 `max_wal_size` starts a checkpoint after 25 minutes already, at 5x today after 18 [C]. Price: up to 2 GB to replay after a crash, and a new replica first waits up to an hour for a checkpoint (a base backup no longer, since 2026-12-25: `immediateCheckpoint`).
4. **Only if MLClient runs again: at twice today's rate a second one.** Not `replicas: 2`: that would write everything twice. It takes a second Deployment, with the sites divided between them (`mlclient.sites` is `"*"`), its own restarter, network
   policy and alerts. The connections for it are there: 250 since 2026-12-27. The new collector's load on the database was measured at ten times the highest hour since 2018 ("In full size").
5. **Before 3 times today: more time for the nightly,** `activeDeadlineSeconds.nightly: 36000`. A failover makes the next one read three days of JDLs again, and if it is killed, retention never runs. Not more than 10 hours: weekly maintenance starts on Sunday at 12:00,
   and gives way to a running nightly without a word. Also the other two changes in the ingest.
6. **Before 50 jobs a second: 170 questions a second over 10 connections.** The ceilings are ours: `Brake.MOST_REQUESTS` and `Jalien.MOST_CONNECTIONS` in the program, and `values.schema.json`. What CERN's server can take we do not know; it answered 114 a second as fast as 15 (48 and 45 ms [M]). Go up in
   steps as before and tell CERN. The owner decided on 2026-12-23 that trying does not wait for an answer.
7. **Larger volumes for `landing`** if 3 or 4 days are too few. 14 days at 5x today need 250 GB per instance [C]. The volume class cannot grow, so it means a new cluster beside the old one: 750 GB more while both exist, and the project has
   86 GB of its volume quota left (2026-12-23). Ask months ahead.
8. **Beyond 7 times today:** parse JDLs in several processes, and events in batches (a change in the collector): 100 rows per statement took 0.6 instead of 2.7 CPUs at 5x V1, and 88,000 events a second for three minutes [M].

### `landing`'s PostgreSQL settings

Measured on a copy on a machine of its own, 14 days of rows, up to five times the load of December 2026 (2026-12-24 to 26). The collector's writes were as fast under every setting tried: median 1.8 ms at that
load, 6.5 ms at five times [M]. So none of this is urgent for the collector; it decides how long the nightly takes and how much change log is written. The signs, as queries with thresholds: `docs/runbooks/first-month-right-sizing.md`, sections 2 to 4.

| Sign, on most days | Change | What restarts | What is known |
|---|---|---|---|
| read again from disk > 1 x the database's size a day | memory limit 20 to 24 GiB, `effective_cache_size` to 18GB with it | nothing, it changes in place | 8 to 20 GiB made the nightly's queries a third shorter after a restart: 438 to 296 s [M]. 24: not tried. A node has 31 GiB, so that is the last step; then fewer days (step 2), or larger nodes |
| forced checkpoints > 0.1 of all | `max_wal_size` 4GB to 8GB | nothing, a reload | 1 to 4 GB saved 10% of the change log at five times the load, and half to three quarters of the pages checkpoints write [M]. 8: not tried. Price: 4 GB of the volume, and up to 4 instead of 2 GB to replay after a crash [C] |
| dead rows > 0.1 of the live ones | `autovacuum_vacuum_cost_limit` to 1000 | nothing, a reload | not tried; `job_info` stayed at 0.03 to 0.04 at five times the load [M] |
| temporary files > 1 GB a day | who writes them, first; then `work_mem` for that one, in its own connection | nothing | with 1 GB the nightly's went from 4.2 GB to 0 [M], so the ingest is to ask for that itself. The server's value stays at 64MB: 20 of Trino's joins at once take 2.2 GB with it, and with 1 GB each they got the database killed, 29 s without it [M] |
| connections > 200 of 250 | who holds them, first; then `max_connections` | **every instance**, the primary by hand while `primaryUpdateStrategy` is `supervised` | allowing 250 instead of 100 costs nothing [M]; 250 in use were not tried. A restore needs as many as the change log says, or it hangs |

`shared_buffers` is not on the list: 8 instead of 2 GB brought 9% once it was full and nothing right after a restart [M], and it restarts every instance.

### Three changes in the ingest, for whoever owns it

| Change | Where | Why [M] | What to watch |
|---|---|---|---|
| Lower bound for the first slice | `pipeline.py`, `_Pass.begin`: also ask for the lowest wanted `job_id` (as `_last_of_each_slice` does for the upper bounds) and give it to `_slice` as `after = lowest - 1` | The first slice walks through all JDLs and jobs that `landing` holds: reading it took 161, 166 and 357 s in three nightlies, the others 55 to 65, with one day of JDLs in the table. It grows with the days kept. PostgreSQL changes its plan with its statistics; `cursor_tuple_fraction` did not help in a paired test with one day of JDLs; with 14 days (2026-12-25) it made 77 s of some 50 minutes, so the ingest sets it. The bound helps on top, except in a night in which retention holds back an old row | Ask after the position is noted, not before: then a row that comes in below the bound has a later transaction and is read the next night. Do not store the bound in `unfinished` |
| No endless last slice | same place: `up_to` is `None` for the last one, so everything that arrived during the night comes at once | 223,000 JDLs in one slice took the process to 2.7 GiB; it grows with rate x length of the night | Cut again when the last slice has more than `SLICE_ROWS`. Rows left for the next night are fine as long as the noted position is the old one |
| Narrower partitions, **first** (the constant is changed) | `lake.py`, `PARTITION_WIDTH["mon_jdls_parsed"]` from 500,000 to 200,000 (2026-12-25); an existing table by hand (`docs/runbooks/ingestion-pipeline.md`, section 8). The figures of this row are for 100,000: 200,000 has nearly the whole gain with half the files, and stays below Trino's 100 partitions in a busy week (a slice spread over 2 million ids: 6.2 GiB at 500,000, 3.1 at 200,000, 2.1 at 100,000 [M, 2026-12-25]) | rewriting compacted partitions took the process to 5.9 GiB, with 100,000 ids to 2.1; retention 2.1 and 1.1. A slice spread over all of them took 131 instead of 78 s | 13,000 files a year at 5x V1 instead of 2,600 [C]. Trino opens 100 partitions per writer, and has several: writing and compacting 350 at once worked, 700 failed [M]. A week has 65 today, 245 at 5x V1, 324 at 5x today [C], so after a week without maintenance raise `iceberg.max-partitions-per-writer` first, in `envs/prod/compute/charts/lake-catalog/values.yaml` |

Later, for speed: parsing in four processes that also build the columns took 19 instead of 80 s for 50,000 JDLs, with 2.2 GB [M]. The prototype leaves out dlt's own two columns.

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
| Trino, Lakekeeper | none: neither is scraped | everything |

## Two worked examples

**"20 more fields of 50 bytes in every job description"**: 1,000 bytes a job, `--add-field mon_jdls=1000`. Today: `landing` needs 69 instead of 53 GB for 14 days and has 65: does not fit,
and `wal-guard` gives the backups up after 1 hour instead of 13. Backups take 0.6 instead of 0.5 TB. The nightly needs a quarter more memory for the same partition, and somewhat
more time [G]. At 5x today: 347 GB for 14 days; even 3 days need 74 of 8 GB. So: narrower partitions first, `retentionDays: "7"` today, larger volumes before 5x. All [C].

**"A new table with 500 rows a second"** of 150 bytes, never changed: `--add-table samples=500,150`. That is 6.5 GB a day, three times everything `landing` takes today. 14 days need 157 of 70 GB: does not fit.
5 days need 56 GB and fit. The change log grows from 35 to 66 GB a day, backups to 1.2 TB, 0.7 with 5 days of rows, the nightly from 0.8 to 1.2 hours. Written one row per statement it adds 500 of 10,900 possible transactions; better a few hundred rows
per statement. It needs a loader in the nightly, a rule in retention and a partition by time in the lake. All [C].

For anything new, collect for an hour into a test table and measure
(`select count(*), pg_total_relation_size('t') / count(*) from t`). Rows a second and bytes per row decide everything.

## S3

One limit for all buckets of the grant: 2 TB (2,000 GiB) and 5 million files. On 2026-12-24 51 GB were used, 2.4%. What grows, and what can go when `S3NearlyFull` fires:

- **Closed directories** of the databases (`closed` in `envs/prod/storage/values.yaml`): Barman deletes only in the directory that is in use. When their `retention` has passed nobody needs them.
- **Change log of old timelines** after a failover: `hack/db-backups.sh old-wal <directory>`.
- **Deleted files** stay as old versions for 7 days (backups) and count until then.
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
  fell to 5%, with 3,000 dead rows a second, and were back at 99.8% 20 seconds after its end. Repeated on purpose: from 99.5% to 4% and back [M]. With the settings of step 3 such sessions were gone after about 3 minutes [M]: `tcp_user_timeout` decides, not the keepalives' two.
  A living client that keeps a cursor open and does nothing has 10 minutes. One that is only idle inside a transaction, without a cursor, did no harm [M].
- **After a failover, the old timeline's change log stays on S3 for good.** Barman's retention deletes only files of the timeline of the next backup [M, on made-up backups]. With 7 days of backups that is up to 0.3 TB per failover at 5x V1 [C].
  Seen with real backups on 2026-12-24, too; known and open in Barman ([#1245](https://github.com/EnterpriseDB/barman/issues/1245), [#1252](https://github.com/EnterpriseDB/barman/issues/1252)). `hack/db-backups.sh old-wal <directory>` lists what no base backup needs any more,
  `--delete` removes it: files numbered below the first one of the oldest usable base backup, on every timeline. The bucket keeps them for another week. Once `retention` days after a failover are enough; not by hand.

## How it is calculated

`model.yaml` holds the inputs with their origin; limits come from the charts. After a week of new load run `hack/capacity.py measure`, correct the file and its date, and compare.

- **Disk:** new bytes a day x days kept x 1.3 for space not reused yet, plus the collector's own tables. 26 GB (24 GiB) stay reserved for the change log.
- **Change log:** 480 bytes per event, about 20 times the new data: the real database's 623 over its first 21 hours, less what new rows take, times what compression and rarer checkpoints left in the comparison. It decides the size of the backups: retention plus one week in which the bucket keeps deleted files.
- **Lake:** 0.045 of the size in PostgreSQL [M], times 3 for old versions and small files [G]. `trace_usage` is numbers that
  pack poorly and goes by its own bytes a row (`lake_bytes` in `model.yaml`).
- Without ingest and retention `landing` only grows: full after about 46 days with the collector's own loops, 23 with all details.

**Weakest:** the factors 1.3 and 3, the collector's 2,300 events a second, `gzip_ratio` for base backups, and 2.08 questions a job. The load test ran with made-up data on a table of 48 million jobs; per event it wrote a fifth less change log and used up to 10% less CPU than the real collector, so the
forecast uses the real database's averages over its first 21 hours. The levels ran 3 to 13 minutes each, without a base backup and mostly without a vacuum of `job_info`; 88,000 events a second in batches lasted 3 minutes and could not have gone on: the archiver was at its limit and the disk filled by 1 GB a minute.
A nightly was measured with the ingest image of that morning (Python 3.12), its memory again with the evening's (3.14). Raw data: `research/load-test-2026-12-23/` in the project's private repository.
