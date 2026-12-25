# Versioning of the lake

With versioning, a file of the lake that is deleted or written over is only hidden: the earlier version stays for 14 days
and can be brought back. It protects against a wrong command or a fault of a program. It is not a second copy.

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
  the rule removes them.

## Where a table's files are

`SHOW CREATE TABLE lake.alice.job_info` in Trino shows the table's `location`. Today: `warehouse/alice/<table>/`
(`job_info`, `mon_jdls_parsed`, `trace`), and the ingest's state in `warehouse/alice/_dlt_pipeline_state/`.

## Bringing back files that were deleted or written over

Within 14 days, with the S3 key (from whoever holds it):

```bash
export RCLONE_CONFIG_S3_TYPE=s3 RCLONE_CONFIG_S3_PROVIDER=Ceph RCLONE_CONFIG_S3_ENDPOINT=https://s3p.cloud.cyfronet.pl
export RCLONE_CONFIG_S3_ACCESS_KEY_ID=... RCLONE_CONFIG_S3_SECRET_ACCESS_KEY=...
dir=alice-datalake-v2-lake/warehouse/alice/job_info/
```

1. **Find when it happened.** Every line is something that was written, with when it was written; the newest are at the
   end.

   ```bash
   rclone lsf -R --files-only --s3-versions --s3-version-deleted --use-server-modtime --format tsp "s3:$dir" | sort | tail -30
   ```

   A line of size 0 with `-v<time>` in its name is a deletion. A line with a size and `-v<time>` is an earlier version,
   no longer current; the time is when it was written, not when it was replaced. A file written over has a newer line
   without `-v`. Take a time just **before** the deletions, or the newer lines, that did the damage. (The listing prints
   the local time, the `-v` in a name is UTC.)

2. **Copy the files as they were just before, onto the same place.** Look first, then copy. Leave no `/` out.

   ```bash
   at=2027-01-03T11:00:00Z
   rclone copy --checksum --dry-run "s3,version_at='$at':$dir" "s3:$dir"
   rclone copy --checksum -v "s3,version_at='$at':$dir" "s3:$dir"
   ```

   What was deleted or changed since `at` comes back. Files written after `at` stay. Files that the weekly maintenance
   removed since `at` come back too; a later maintenance removes them again.

3. Check: Trino reads the table.

**This brings files back, it does not roll a table back:** the catalog points where it pointed. A wrong load is undone
with the table's Iceberg snapshots instead ([Trino's Iceberg connector](https://trino.io/docs/current/connector/iceberg.html),
`rollback_to_snapshot`).

**A table that was dropped** keeps its files for 30 days: `hack/lake-warehouse.sh undrop` (brings back everything that
was dropped; `docs/runbooks/backfill.md`, section 5). **A purged table** has lost its
files and its place in the catalog: the files can be brought back as above within 14 days, but it then has to be
registered again with its newest metadata file (the catalog's REST call `register`), for which there is no command here.

## If old versions are not removed

`status` prints the date of the oldest deletion still held. With the rule working it is at most about 15 days old. That
this S3 removes anything by such a rule **has not been seen yet** (the first look at a trial bucket is due 26 December).
If it does not:

```bash
rclone backend cleanup-hidden s3:alice-datalake-v2-lake --dry-run
rclone backend cleanup-hidden s3:alice-datalake-v2-lake
```

This removes **every** old version and deletion mark, whatever its age, also what was deleted a minute ago. Current files
stay. Run it only after the tables have been read and nothing has to come back.

## What it costs

Old versions count against the grant like any file, and the alert `S3NearlyFull` sees them. What the weekly maintenance
removes is held 14 days longer.

## What has been tried, and what has not

2026-12-25, on trial buckets with files laid out like the lake's:

- the Jobs the script prints ran `status`, `on`, `status` in a trial namespace with the sidecar image; the bucket had the
  lake's rule `abort-uploads-7d`, which stayed;
- files written **before** versioning was switched on, as all of the lake's: one deleted and one written over afterwards,
  both brought back byte for byte by the commands above (rclone 1.76.0);
- with versioning on from the start: the same, and a file written after `at` stayed;
- `cleanup-hidden` removed old versions and deletion marks and kept the current files.

Not tried: the real bucket; the script's own run in the cluster with the key `lake-s3` of the `datalake` store (so run
`status` first); that the rule expires anything on this S3.
