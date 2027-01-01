# Runbook: re-reading rows from the landing database

When the lake should be brought up to date from the landing PostgreSQL beyond
what the nightly does by itself. Read `docs/runbooks/ingestion-pipeline.md`
first (architecture, env-var contract, where the watermark is kept).

**What the landing database can give back is the last 14 days.** Retention
deletes older rows once the lake has them, so for everything older the lake
holds the only copy in this system. Re-reading can refresh or repair the lake.
It can never rebuild it. (Older history can only come from gen-1, which is
Plan 4's migration, a separate procedure.)

## 1. When it is needed

Usually it is not. Every nightly reads all rows written since the last nightly
that succeeded, however long ago that was (`pipeline.py`'s module docstring), so
skipped or failed nights need nothing. Rows that retention has refused to delete
for two days are also read again by every nightly.

A failover, a planned switchover or a restore from a backup needs nothing either.
The nightly notices it (a new PostgreSQL timeline) and re-reads, once, every job
active since two days before its last load. That one run has about three days
of rows to load instead of one, about 35 minutes instead of 13. If the landing
database is replaced by a different one, the nightly reads all of it.

A nightly that is killed, by its 6-hour limit (`ingest.activeDeadlineSeconds.nightly`)
or by anything else, does not start again from the beginning. Each table is
loaded in slices, and the next run goes on after the last one that was recorded.
So the very first run may simply take several nights: four weeks of rows need
about five hours. Its log names the point: `a run has stopped after job ..., going on there`.

**Before a reload or a repair, give it a line in `docs/data/faults.yaml`** (the days, the tables, what changes):
readers keep checksums, and learn from the list which days will differ.

Do it by hand in these cases:

- **Retention reports `unverified` rows** and you do not want to wait for the
  nightly to repair them (`ingestion-pipeline.md` section 5b).
- **A bug in the parsing was fixed** and the rows still in the landing database
  should be parsed again.

## 2. How: `INGEST_REREAD_SINCE`

One nightly run with this variable set also reads every row (`job_info`, `trace`
and `mon_jdls`) of every job whose `job_info.last_update` is at or after the
given time. It works on a running pipeline. Nothing is reset, and the next
scheduled nightly carries on as usual.

The value is an ISO date or date-time **without a UTC offset**, for example
`2026-12-15` or `2026-12-15T06:00:00`. `last_update` is `timestamp WITHOUT time
zone`, and a value with an offset would be shifted silently, so it is refused.

```bash
hack/try-ingest.sh -e INGEST_REREAD_SINCE=2026-12-15 run-nightly
hack/try-ingest.sh -e INGEST_REREAD_SINCE=2026-12-15 run-texts    # `trace_text` has a step of its own
```

This runs the source of your checkout: be on the commit that is deployed, unless you mean
to try another. (A Workflow written by hand also needs the two `AWS_..._CHECKSUM_...`
variables from `templates/ingest-cronworkflows.yaml`: Cyfronet's S3 refuses uploads
without them.)

It refuses to start while another nightly or a retention is running (a lock in
the landing database, released when that run ends, however it ends); `run-texts`
while another `run-texts` is.

Choose the shortest window that covers the problem. JDLs are the slow part:
about 900 a second (`ingestion-pipeline.md` section 8).

(The `INGEST_INITIAL_*` variables this replaces are gone, and a run that sets
one refuses to start. They only had an effect on a pipeline's very first run.)

## 3. Why reading rows again is harmless

`job_info`, `trace` and `mon_jdls_parsed` are upserted by `job_id`, so a row read
twice replaces itself. Two things to know:

- A row read again is rewritten even if nothing changed. So a window of many days
  rewrites most of the lake's files for those days, once.
- `site_sonar` is not part of this: it comes from CERN's files, not from `landing`. `run-sitesonar` reads the files
  from `SITESONAR_SINCE` on that the lake lacks (`ingestion-pipeline.md`, 5e).

## 4. A full reset is NOT a backfill: kind only

`hack/reset-pipeline.sh` deletes every table of the `alice` namespace, their
files, and the pipeline's state. The next nightly then loads what the landing
database still has: **about the last 14 days. Everything older would be gone for
good**, because retention deletes it from PostgreSQL on the strength of the
lake having it. So the script refuses every context but kind's, and
`job_status_changes`, `job_info`, `mon_jdls_parsed` and `trace` are not wiped in
production any more (the owner, 1 January 2027).

If the tables really have to be rebuilt (a frozen column type that is wrong,
`ingestion-pipeline.md` section 5a), **copy the existing tables first**, outside
the `alice` namespace and outside its bucket prefix, check the row counts of the
copy, and merge the older rows back afterwards. Suspend `ingest-nightly` for the
whole time, so that no retention runs in between. This needs its own reviewed
plan and the owner's consent; there is no script for it.

## 5. A table was dropped by mistake

```bash
hack/lake-warehouse.sh undrop
```

Lakekeeper keeps what is dropped for 30 days, files included, and this brings back every
table and view it still has. Then run the nightly, for what has arrived since. Tried on
2026-12-22 with all tables and views: they were back within seconds.

While a dropped table is kept, its name cannot be used: the nightly fails with "Tabular
with the same name already exists". `hack/reset-pipeline.sh` does not leave that behind,
because it deletes for good.

## Snapshot retention vs migration (Plan 4)

The weekly `ingest-maintenance` CronWorkflow (`0 12 * * 0`,
`ingest/src/alice_ingest/maintenance.py`) expires Iceberg snapshots older
than **7 days** on both its pyiceberg pass (`MAINTENANCE_OLDER_THAN_DAYS`,
default `7`) and its Trino physical pass (`TRINO_MAINTENANCE_RETENTION_
THRESHOLD`, default `7d` -- `expire_snapshots`/`remove_orphan_files`). Once
a snapshot expires, Iceberg time-travel (`FOR VERSION AS OF` / `FOR
TIMESTAMP AS OF` queries, or a direct `catalog.load_table(...).scan(
snapshot_id=...)`) can no longer read it -- expiry is metadata deletion
(pyiceberg pass) followed by physical file GC (Trino's `remove_orphan_
files`), not a soft delete.

**This matters for Plan 4's dual-run comparison.** If the migration's
gen-1-vs-gen-2 comparison needs to time-travel across a window longer than
7 days (e.g. comparing gen-2's state as of the cutover date against an
earlier gen-2 snapshot from before the cutover, once more than a week has
elapsed), the routine weekly expiry will have already removed the
snapshots that comparison needs. Two supported options, pick one **before**
starting the dual-run window:

- **Pause the maintenance CronWorkflow for the migration period.** Suspend
  `ingest-maintenance` (`kubectl -n datalake-orchestration patch cronworkflow
  ingest-maintenance --type merge -p '{"spec":{"suspend":true}}'`, unsuspend
  the same way when the comparison window closes) -- simplest, no config
  drift to remember to revert, but also means NO maintenance runs at all
  during the pause (snapshot accumulation, not just the ones Plan 4 cares
  about, continues unbounded for the pause's duration -- fine for a bounded
  migration window, not for an indefinite pause).
- **Raise `TRINO_MAINTENANCE_RETENTION_THRESHOLD` beforehand** (env var,
  already supported by `maintenance.py`'s `run_trino()` -- see
  `docs/runbooks/ingestion-pipeline.md`'s env-var table) to a value that
  comfortably covers the comparison window, e.g. `30d`: as `env` of both steps of
  `ingest-maintenance` in `templates/ingest-cronworkflows.yaml`, by pull request, before
  the window opens, and taken out after. Not in the Secret `ingest-env`: External Secrets
  overwrites what it does not find in the store. This keeps
  maintenance running on its normal schedule while simply expiring less
  aggressively -- preferable to a full pause if the migration window is
  long or its exact end date is uncertain. Note this env var only
  overrides the TRINO-side `TRINO_MAINTENANCE_RETENTION_THRESHOLD` argument
  passed to `expire_snapshots`/`remove_orphan_files` -- it does not touch
  the PYICEBERG-side `MAINTENANCE_OLDER_THAN_DAYS` cutoff, which has its own
  separate env var and defaults to the same `7` if not also raised. Raise
  both together if the pyiceberg-side expiry pass also needs to preserve
  the longer window.

**Going the other direction never applies here, but is worth knowing
about.** `TRINO_MAINTENANCE_RETENTION_THRESHOLD` can only be raised freely
-- Trino's Iceberg connector enforces a SERVER-SIDE minimum retention floor
via two connector config properties, `iceberg.expire-snapshots.min-
retention` and `iceberg.remove-orphan-files.min-retention`, both defaulting
to `7d` on this cluster's pinned Trino 476 (verified live: `retention_
threshold => '0s'` fails with `INVALID_PROCEDURE_ARGUMENT`, `'7d'` -- 
exactly at the floor -- succeeds; see `maintenance.py`'s module docstring,
"Retention floor" section, for the full verification trail). Production's
default `7d` threshold already sits exactly at that floor, so this doesn't
affect either option above. It would only matter if some future need went
BELOW 7 days: that requires a matching catalog-config bump (raising the
connector properties, a Trino chart/values change, not an env var this
codebase exposes) alongside a per-session override for a one-off run
(`SET SESSION lake.expire_snapshots_min_retention = '<duration>'` and `SET
SESSION lake.remove_orphan_files_min_retention = '<duration>'` --
catalog-scoped session properties, property name prefixed with the
CATALOG name `lake`, not the connector name `iceberg`; proven live during
Plan 3 Task 3's physical-GC verification, not wired into any code path).
Not needed for Plan 4's dual-run comparison (which only ever needs to
RAISE retention, never lower it), documented here only because raising and
lowering the floor look symmetric at first glance and are not.
