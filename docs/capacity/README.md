# Capacity: what fills up first, and when

For the day somebody says "we will also collect X from CERN". The calculator turns
that into dates; this page says what it knows, what it guesses and what to do.

```bash
hack/capacity.py --no-ingest                      # while nothing is deleted yet
hack/capacity.py                                  # today, with ingest and retention running
hack/capacity.py --v1x 5                          # the planning target: five times V1
hack/capacity.py --add-field mon_jdls=400         # one more field, 400 bytes, in every job description
hack/capacity.py --add-table samples=50,120       # new records: 50 a second, 120 bytes each
```

## Before new data is switched on

1. **Two numbers decide everything: records per second and bytes per record.** If nobody
   knows them, collect for one hour into a test table and measure
   (`select count(*), pg_total_relation_size('t') / count(*) from t`).
2. Run the calculator with them. Anything `tight` or `FULL` needs its step done first.
3. Look at `... if the nightly ingest stops`. Under 14 days, a holiday is enough to
   lose data: change something, or make sure somebody reads the alerts.
4. After a week, run `hack/capacity.py measure`, update `model.yaml` and its date, and
   compare with what was predicted. That is how the guesses in it become facts.

## What we expect (2026-12-22)

| | today | 3x V1 | 5x V1 |
|---|---|---|---|
| `landing`, disk for 14 days of rows | 20 of 78 GB | 37 of 75 GB | **61 of 72 GB** |
| full, after the nightly ingest stops | 53 days | 19 days | **3 days** |
| full, after S3 refuses the backups | **2.2 days** | **0.7 days** | **0.2 days** |
| `landing`, connections (limit 100) | 73 | **116** | **159** |
| collectors, as many details as today | 1 | 2 | 3 |
| collectors, details of every job | 2 | **5** | **7** |
| S3, files in the backup bucket (50,000 recommended) | 31,000 | **74,000** | **123,000** |
| S3, database backups | 0.3 TB | 0.6 TB | 1.0 TB |
| S3, the lake, per year | 0.16 TB | 0.3 TB | 0.5 TB |

"Details" are the job descriptions and traces. One collector fetches fewer than there are
new jobs, so it works through a queue that grows; at V1's rate that would have been so,
too, and V1 has details for about four jobs in ten.

Four collectors fit on the two worker nodes. Memory decides: each requests 20 GiB, two to a
node; by their 4 CPUs there would be room for six. That is room on the nodes only:
`landing`'s connections (up to 43 a collector) run out first.

Without ingest and retention, `landing` only grows: 1.1 GB a day, full after about 70 days.

## What gives way first, and the way out

| Limit | Why it is a limit | Way out, cheapest first |
|---|---|---|
| `landing` disk | 100Gi per instance, and the volume class cannot grow | `ingest.retentionDays` from 14 to 7 halves it at once; a new cluster with larger volumes (needs OpenStack quota: three times the size) |
| `landing` connections | a collector opens up to 43 | `landingDb.maxConnections` with the memory limit |
| collectors | one JAliEn connection each: 6 job descriptions a second | ask CERN; split the sites; another worker, or less than 20 GiB requested each (memory runs out first) |
| files in the backup bucket | the change log is cut into 16 MB files, and deleted ones stay a week | shorter `backups.landing.retention`; a higher limit from Cyfronet |
| an outage of S3 | PostgreSQL keeps every change it cannot archive | `WALArchivingFailing` fires after 15 minutes; `hack/db-backups.sh stop` (`docs/runbooks/bootstrap-cyfronet.md`, 8.4) |
| nightly run | 6 hours at most | not modelled yet |

## How it is calculated

`docs/capacity/model.yaml` holds the inputs; each says whether it was measured or
assumed. The limits come from the charts, so changing a chart changes the answer.

- **Disk:** new bytes a day x days kept x 1.3 for space not reused yet, plus the
  collector's own tables. 24 GB stay reserved for the change log.
- **Change log:** every job event writes about 600 bytes, although it takes no space in
  the tables. It is 20 to 30 times the new data and decides the size of the backups.
  Measured before `wal_compression` and the 30 minute checkpoints of 2026-12-23.
- **Backups:** the retention window plus one week, in which the bucket keeps deleted files.
- **Lake:** a seventh of the size in PostgreSQL, times 3 for snapshots and small files.

**Weakest guesses:** the factor 3 for the lake, the 1.3 for the tables, and that V1 loads
the database per job as V2 does. **Not covered:** how long the nightly takes, its and Trino's
memory, many students reading at once, the `catalog` database. The S3 itself was measured
and is not the bottleneck: 150 to 290 MB/s per reading machine, 546 MB/s for three.

## The alarm

`DiskFullInThreeWeeks` extends the last two days of growth of both databases' volumes by
three weeks, once a fifth of a volume is used. It does not know the plans, only the trend:
the calculator is for before, the alarm for after.
