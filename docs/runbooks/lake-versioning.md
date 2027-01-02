# Versioning of the lake

With versioning, a file of the lake that is deleted or written over is only hidden: the earlier version stays for 30 days
(14 until 2 January 2027) and can be brought back. It protects against a wrong command or a fault of a program. It is not a second copy.

## Switching it on

From a checkout of current `main`, with `kubectl` on the cluster:

```bash
hack/lake-versioning.sh status   # changes nothing: versioning, the rules that are there, how much lies there
hack/lake-versioning.sh on
```

`on` adds the rule `old-versions` first, then switches versioning on, and reads both back.

- Check: `versioning Enabled`; the rule `old-versions` **and `abort-uploads-7d`, which was there before**; Trino reads a
  table (`SELECT count(*) FROM lake.alice.job_info`).
- Back: `hack/lake-versioning.sh suspend`. Versioning cannot be taken off again, only suspended; old versions stay until
  the rule removes them. **Not in a bucket with object lock** (made by `hack/lake-versioning.sh create`): S3 refuses it there
  with 409, `versioning cannot be disabled on buckets with object lock enabled`, also when nothing is locked.

## Something is wrong with the lake: what to do

You need a checkout of `main` and `kubectl` on the cluster. No S3 key: the scripts fetch it inside the cluster. Every
command prints what it did and ends with `OK` or with `FAIL` and the reason. All times are **UTC**.

**First, stop what may still be doing damage**, and note the time.

```bash
date -u
kubectl -n datalake-orchestration patch cronworkflow ingest-nightly ingest-maintenance --type merge -p '{"spec":{"suspend":true}}'
kubectl -n datalake-orchestration get workflows          # is one running? Let it end, unless it is the cause
```

Look again ten minutes later, and once more when the repair is done (`kubectl -n datalake-orchestration get cronworkflows`):
Argo CD may have set them back. While a Workflow of the ingest or a `try-ingest` pod runs, `files` and `table` refuse to work.

**Which case is it?**

| What you see | Do |
|---|---|
| Trino says a file does not exist, or cannot be read (`404`, `NoSuchKey`, `not a Parquet file`) | A |
| a table reads well, but its contents are wrong since some time (a wrong DELETE, a bad load) | B |
| a table is gone, `SHOW TABLES FROM lake.alice` does not list it | C |
| somebody has the S3 key who should not | D, before anything else |

**Not sure whether anything is missing?** These three ask it, in Trino (`AGENTS.md`, "Look at the data"). They go by the clock:
what the last scheduled load had to bring by now (02:00 UTC, over by 08:00; before 08:00 the one of the day before).

```sql
-- 1. jobs: missing, with another status, or older than in landing
WITH due AS (SELECT date_trunc('day', CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp(6)) - INTERVAL '8' HOUR) + INTERVAL '105' MINUTE AS began)
SELECT count(*) AS quiet, count_if(l.job_id IS NULL) AS missing, count_if(l.job_id IS NOT NULL AND l.status IS DISTINCT FROM p.status) AS other_status, count_if(l.last_update < p.last_update) AS lake_older
FROM landing.public.job_info p CROSS JOIN due LEFT JOIN lake.alice.job_info l ON l.job_id = p.job_id WHERE p.last_update < due.began;
-- 2. traces of jobs that ended a day before that load
WITH due AS (SELECT date_trunc('day', CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp(6)) - INTERVAL '8' HOUR) + INTERVAL '105' MINUTE AS began)
SELECT count(*) AS a_day_old, count_if(l.job_id IS NULL) AS missing FROM landing.public.trace p CROSS JOIN due LEFT JOIN lake.alice.trace l ON l.job_id = p.job_id WHERE p.laststatuschangetimestamp < to_unixtime(with_timezone(due.began, 'UTC') - INTERVAL '1' DAY) * 1000;
-- 3. descriptions of jobs quiet since a day before that load
WITH due AS (SELECT date_trunc('day', CAST(current_timestamp AT TIME ZONE 'UTC' AS timestamp(6)) - INTERVAL '8' HOUR) + INTERVAL '105' MINUTE AS began)
SELECT count(*) AS a_day_old, count_if(l.job_id IS NULL) AS missing FROM landing.public.mon_jdls p JOIN landing.public.job_info j ON j.job_id = p.job_id CROSS JOIN due LEFT JOIN lake.alice.mon_jdls_parsed l ON l.job_id = p.job_id WHERE j.last_update < due.began - INTERVAL '1' DAY;
```

All is well when `missing` and `lake_older` are 0. A few hundred with `other_status` are ordinary. On 25 December: 0 missing of
1,968,856 jobs, 1,330,475 traces and 1,326,631 descriptions. (A query that goes by the lake's own last commit would say 0 after
a restore, too: that commit is then the old one.)

### A. Files were deleted or written over

1. When did it happen? This lists every deletion and every overwriting that S3 still knows, in the order of time, hour by
   hour with the first and the last minute:

   ```bash
   hack/lake-restore.sh look
   ```

   Ordinary are: a few files at 02:00 to 04:00 (the nightly) and many on Sundays from 12:00 (the weekly maintenance).
   Ordinary work writes no file a second time (none in the trials with the ingest, Trino and Lakekeeper), so take `written
   over` for damage. The time is that of the last thing done to a file.
2. Take a time just **before** the damage, and see what would come back. This changes nothing:

   ```bash
   hack/lake-restore.sh look 2027-01-03T11:00
   ```

3. Bring it back. It can be repeated: what is right already is left alone.

   ```bash
   hack/lake-restore.sh files 2027-01-03T11:00
   ```

   It says `LEFT ALONE` and ends with `FAIL`? Then files were not deleted but written over: next section, then go on here.

4. Check: `hack/lake-restore.sh look 2027-01-03T11:00` says `would be brought back: 0 files`. Then in Trino (`AGENTS.md`,
   "Look at the data"), for each table: `SELECT count(*), count(job_id) FROM lake.alice.job_info`.

> **WARNING: right answers from Trino prove nothing about the files.** It keeps small files in its memory for a while, and
> went on answering rightly from there when half the files of a lake had been deleted or written over (2026-12-25). That
> goes for the damage as for the repair. What counts is `look`. To have Trino read the files themselves, restart it first:
> `kubectl -n datalake-compute rollout restart deployment/trino-coordinator`.

#### Files that were written over

What was only deleted has one content, and that comes back. Of a file that was written over there are several, and the script
cannot know which one is right: usually the oldest, but the oldest runs out first, after 30 days, and then the oldest that is
left may be a bad one. So it leaves these files alone and names them. The oldest version is the right one if **both** are true:

- the damage began less than 30 days ago. `look` without a time shows all there is; when in doubt compare with the time of the
  oldest version, which stands beside each name;
- nobody has repaired these files by other means (rclone, by hand) since.

Then say so:

```bash
hack/lake-restore.sh files 2027-01-03T11:00 --written-over
```

If you are not sure of one of them, ask for help and touch nothing: the versions stay until 30 days after they were replaced.
A file repaired this way carries a mark (`x-amz-meta-restored-from`), and from then on the script knows what is right.

#### After it

Nothing has to be loaded again: the catalog has stayed where it was, and so has the ingest's note of how far it has read
(dlt takes the one with the highest load number in its name, whatever was deleted or brought back beside it).

Files written after that time stay. If the time was too early, files that a maintenance had removed come back, too: that
does no harm, the next maintenances remove them again.

### B. One table back to an earlier time

**How long ago is the time you want?** Two limits, and the second is the shorter one:

- **30 days:** so long are old versions of the files kept. Older than that the table cannot go back.
- **The days that `landing` holds** (`ingest.retentionDays` in `envs/prod/orchestration/values.yaml`; 14, and to be 12 and then 10 in
  January 2027): only these can be loaded again into the hole of step 2. **Is the time longer ago than that, stop here and ask for
  help:** since 6 January 2027 nobody but the lake has the older jobs, and those loaded between that time and the first day of
  `landing` would be missing for good.

**The table is protected against being dropped** (`hack/lake-protect.sh` shows which are; the four large ones since 2 January 2027)?
Then the catalog refuses step 1 with 409. Take the protection off this one table first, and **put it on again when step 4 is done**:

```bash
hack/lake-protect.sh --off job_info --yes     # before step 1
hack/lake-protect.sh --yes job_info           # after step 4
```

1. The table back. The script brings back the files that were deleted since, finds the table's metadata file of that time,
   and lets the catalog point to it. The other tables stay as they are.

   ```bash
   hack/lake-restore.sh table alice.job_info 2027-01-03T11:00
   ```

   It stops before it touches the catalog if a file of the table was written over: "Files that were written over" in A first.

2. **Now the table has a hole: what was loaded since that time. Nobody will notice by himself.** How far the ingest has read
   stands in the bucket, not in the table, so the next nightly goes on behind the hole and ends well. This shows the whole of
   it, in Trino (for the other two put `trace` or `mon_jdls_parsed` for the second `job_info`, and leave the third count out):

   ```sql
   SELECT count(*) AS jobs, count_if(l.job_id IS NULL) AS missing, count_if(l.last_update < p.last_update) AS older_in_the_lake
   FROM landing.public.job_info p LEFT JOIN lake.alice.job_info l ON l.job_id = p.job_id
   WHERE p.last_update < localtimestamp - INTERVAL '1' HOUR;
   ```

   **It also counts what merely waits for the next load,** in a lake that is well: 289,532 missing and 42,510 older on 25
   December at 16:14, ten hours after the last load. So a large number here is no damage by itself. For that question take the
   three queries at the beginning.

3. Close it. The script has printed this command, with the time you gave less one day:

   ```bash
   hack/try-ingest.sh -e INGEST_REREAD_SINCE=2027-01-02T11:00 run-nightly   # for `trace_text`: run-texts
   hack/try-ingest.sh apply-views
   ```

   It takes as long as a nightly that reads those days again (`docs/runbooks/backfill.md`, section 2); for many days add
   `--detach`.
   For `job_status_changes`: `hack/try-ingest.sh run-events` compares each day that `landing` still has and needs no
   time given.
4. The query of step 2 again: `missing` and `older_in_the_lake` are both 0, or nearly (what came while step 3 ran), because step 3
   has also loaded what was waiting. Then the three queries at the beginning.

If only the last few commits were wrong, Trino can do it alone, without this script:
`ALTER TABLE lake.alice.job_info EXECUTE rollback_to_snapshot(<id>)`, with the ids in `lake.alice."job_info$snapshots"`
(kept 7 days; [Trino 484, Iceberg connector](https://trino.io/docs/484/connector/iceberg.html)). It leaves the same hole:
steps 2 to 4.

### C. A table is gone

- Dropped (the usual case): `hack/lake-warehouse.sh undrop` brings back everything that was dropped in the last 30 days.
- `undrop` says there is nothing to bring back: it was purged. Then as B, all four steps, with a time before that. The script
  finds the files where the ingest puts them and registers the table anew.

### D. Somebody has the S3 key

Versioning does **not** help against that: with the key, old versions can be deleted, too. Change the key first
(`hack/s3-key.sh put lake-s3`, then `hack/lake-warehouse.sh rotate-keys`), then look what is left, as in A. A table's state
should then come from a backup of the catalog, not from B: whoever has the key can also have written a newer metadata file.
**A catalog that goes back leaves the hole of B in every table:** steps 2 to 4 of B, with the time of the backup.

### At the end

```bash
kubectl -n datalake-orchestration patch cronworkflow ingest-nightly ingest-maintenance --type merge -p '{"spec":{"suspend":null}}'
```

Write down what happened, with the output of `look`.

## How it works

A file of the lake is written once and never changed, so a name has one right content. `hack/lake_restore.py` takes it for
certain when all versions of the name have the same content, or when one of them carries the mark of an earlier repair, and
otherwise asks a person. It goes by the order in which S3 lists the versions and never by their times: on this S3 the time of a
version moves when the lock of a locked object is extended (measured 2026-12-25), so tools that go by time, such as
`rclone --s3-version-at`, can miss files in a bucket with locks. In today's lake nothing is locked.

Where a table's files are: `SHOW CREATE TABLE lake.alice.job_info` shows its `location`. The ingest's state is in
`warehouse/alice/_dlt_pipeline_state/`.

## If old versions are not removed

`status` prints the date of the oldest deletion still held. With the rule working it is at most about 31 days old. That this S3
removes old versions by such a rule was seen on 2 January 2027 in the databases' backup bucket, whose rule has 7 days: of 27
names deleted longer ago than that no version was left. In the lake's own bucket it can be seen from 27 January 2027 on. If it
does not:

```bash
rclone backend cleanup-hidden s3:alice-datalake-v2-lake --dry-run
rclone backend cleanup-hidden s3:alice-datalake-v2-lake
```

This removes **every** old version and deletion mark, whatever its age, also what was deleted a minute ago. Current files
stay. Run it only after the tables have been read and nothing has to come back.

## What it costs

Old versions count against the grant like any file, and the alert `S3NearlyFull` sees them. What the weekly maintenance
removes is held 30 days longer: some 105 GB in all at the mean of the last year (`hack/capacity.py`).

## What has been tried, and what has not

2026-12-25, on trial buckets on the real S3:

- the Jobs of `hack/lake-versioning.sh` ran `status`, `on`, `status` in a trial namespace with the sidecar image; the
  bucket had the lake's rule `abort-uploads-7d`, which stayed. Since 14:28 UTC versioning is on for the real lake;
- **`hack/lake_restore.py` as it is now**, in a bucket made by `create` and in one that got versioning after its files: a file of
  11 MB in two parts written over (left alone and named), repaired with `--written-over`, deleted, brought back, written over
  again, repaired, all byte for byte; its first version removed, as the rule would do it, and the repaired file left as it was;
  a name with a deletion older than its only version;
- **an earlier form of it**, which took the oldest version without asking, in a `kind` cluster with production's versions of
  Lakekeeper, PostgreSQL and the ingest, by the steps above: A with a quarter of the files deleted and a quarter written over;
  B after a wrong DELETE and a compaction; C with a dropped and a purged table. What has changed since is which files it takes
  for certain; `register` and the steps are the same;
- the hole of case B, with that form: a table that went back lacked 500 of 2,500 jobs and had 200 at an earlier state. An
  ordinary nightly after it ended well and closed neither; the printed command closed both (tried with `job_info` only);
- the ingest's own notes deleted and brought back: the nightly after it went on from the newest. No nightly ran while they were
  gone;
- `cleanup-hidden` removed old versions and deletion marks and kept the current files.

Not tried: any of it on the real bucket (run `look` first, it changes nothing); the present form in a cluster; case D; more than
2,744 files at once (24 seconds, with a prototype).
