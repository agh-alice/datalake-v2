# The locked vaults: copies that our own S3 key cannot delete

One S3 key reaches every bucket of the grant and can delete every object and every version in them. A vault is a bucket
with **object lock**: what is written there cannot be removed, by anybody, before its time is over.

| Vault | Lock (COMPLIANCE) | What goes in | By |
|---|---|---|---|
| `alice-platform-vault` | 30 days | the catalog database's backups (and the platform's own) | Barman Cloud plugin |
| `alice-datalake-v2-vault-landing` | 7 days | `landing`'s change log and base backups | Barman Cloud plugin |
| `alice-datalake-v2-vault-lake` | 30 days, extended by every run | a copy of the lake, dumps of the catalog | CronJob `lake-copy` |

The buckets are made in the platform repository (`make s3-vault VAULT=... APPLY=1`, `scripts/s3-vault.sh` there).

**What cannot be undone.** A bucket made as a vault keeps object lock for good. From its first object on, everything
written there stays for the whole lock, mistakes included. Job descriptions hold users' CERN names: nothing in a vault
can be removed on request before its lock ends.

A lock is not everything. What it does not stop, and what that means for a restore, is written in the platform
repository's `docs/BACKUP-VAULT.md`: read it before a restore after a leaked key. The grant's end (2027-05-27, then 30
days) removes all of it, locked or not.

## How much is held that nobody can free

GB, calculated **[C]** with `hack/capacity.py` and `docs/capacity/model.yaml` as of 2026-12-25 and their assumptions
**[G]** (a base backup compresses like the change log, to 0.37; the lake takes three times its bytes for old snapshots
and small files). "Locked" is what nobody can free; "held" counts against the grant's 2 TB. The two columns at five
times the load assume the days of rows that fit `landing`'s disk then (`docs/capacity/README.md`, step 2).

| | today, 14 days of rows (from about 8 January) | 5x V1, 4 days of rows | 5x today, 3 days of rows |
|---|---|---|---|
| `vault-landing`: a day adds (base backup + change log) | 31 (18 + 13) | 75 (26 + 48) | 92 (27 + 65) |
| `vault-landing`: locked (7 days) | 220 | 520 | 650 |
| `vault-landing`: held (9 days: Barman's window keeps 8 base backups, one more day until removed) | 280 | 670 | 830 |
| `vault-lake`: 30 days after its first copy | 20 | 70 | 90 |
| `vault-lake`: 90 days after | 35 | 135 | 175 |
| `alice-platform-vault`: etcd snapshots (71 MB, six a day) [M], hub, states, catalog | 15 | 15 | 15 |
| **held together, after 90 days** | **330** | **820** | **1,020** |

Measured today **[M]**: `landing`'s base backup is 1.2 GB only because the database is young; its change log is about
15 GB a day. The lake is 2.2 GB, and 1.0 GB was written into it in the last 24 hours, three times what the model gives
for a day: the `vault-lake` rows may be off by that much. The lake bucket's own old versions (14 days) come on top: up to
4, 16 and 20 GB.

**If this S3 does not remove hidden versions by the lifecycle rules** (not seen yet), `vault-landing` grows by what a day
adds, for good: the grant would be full in about two months today, three weeks at 5x today. Versions whose lock has ended
can then be removed by hand (`rclone backend cleanup-hidden`, `--dry-run` first; not tried on a locked bucket). Never
after a suspected leak: then the hidden versions are the good ones.

While the copy refuses, nothing leaves the lake's vault and everything in it stays locked: what is held there grows for
as long as the refusal lasts.

A program that writes much more than it should, for instance a nightly that rewrites the whole lake again and again, has
no ceiling here but the grant: the alerts `S3NearlyFull` and `S3FullInThirtyDays` are what notices.

## Switching on, one step at a time

Each step is a change of its own. Nothing of this is on when `lakeCopy.enabled` is false, no database has a `bucket` of
its own, and versioning was never switched on.

### 1. Versioning of the lake

A delete or an overwrite in the lake then only hides what was there; the rule removes it 14 days later. It protects
against a wrong command or a fault of a program.

```bash
hack/lake-versioning.sh status      # before: "never switched on", and the rules that are there
hack/lake-versioning.sh on
```

- Check: `versioning Enabled`, the rule `old-versions` **and the rules that were there before**; Trino reads a table.
- Back: `hack/lake-versioning.sh suspend`. It cannot be taken off again, only suspended.
- Not yet seen on this S3: that the rule really removes anything. Look at `status` again 15 days later.

### 2. The copy of the lake

1. Make the vault: `make s3-vault VAULT=alice-datalake-v2-vault-lake APPLY=1` (platform repository). **Irreversible from
   the first object written into it.**
2. Merge `lakeCopy.enabled: true`.
3. `hack/lake-copy.sh run`. The log ends with `"ok": true`, how many files the vault holds and `min_lock_days` near 30.
4. Proof, on the real vault, before anybody calls the lake protected:
   - lock read back from the newest object of each kind (the job does it; its `min_lock_days` covers all);
   - a restore, on a small table made for it, never on a table that matters: delete one of its data files,
     `hack/lake-restore.sh table <moment> alice.<table>` copies it back, and Trino reads the table.

It runs every day at 09:00 UTC, after the nightly and before the Sunday maintenance. One run extends every lock in the
vault, copies what is new, hides what has left the lake (unless it refuses to: "When the copy was refused"), and records
the moment: the catalog's dump, each table's metadata file and the list of the files.

- Back: `lakeCopy.enabled: false`. What was written stays until its lock ends.

### 3. The catalog's backups into the platform's vault

A move is a new chain of backups: a new directory, a first base backup in the vault, the old directory closed with its
`until`.

```bash
now=$(date -u +%Y-%m-%dT%H:%MZ)
python3 hack/next_directory.py catalog "$(yq -r .backups.catalog.directory envs/prod/storage/values.yaml)" \
  "$now" "moves to the platform's vault" <new-directory> --bucket alice-platform-vault
```

Merge the diff, then `hack/db-backups.sh verify catalog`. Proof, both:

- the newest base backup read back locked in COMPLIANCE (the alert `VaultBackupNotLocked` stays quiet,
  `s3_newest_object_lock_days`);
- that backup restored **beside** the running database, looked at and deleted: `bootstrap-cyfronet.md`, "Restore once",
  with `barmanObjectName: backup-<new-directory>` and `serverName: <new-directory>`. For `landing` the same with its
  image, a volume of its size, its own name (`landing-restore`) and database `mon_data`. Nothing of the running database
  changes. Not `recover_database.py`: that replaces the running Cluster.

- The old directory stays in the old bucket. Nothing removes its files any more: that is a person's decision later.
- Back: the same with `--bucket alice-datalake-v2-db-backups` and another new directory.

### 4. `landing`'s backups into their vault

As step 3, with `make s3-vault VAULT=alice-datalake-v2-vault-landing APPLY=1` first and `landing` /
`alice-datalake-v2-vault-landing`. A base backup is 1.2 GB today and about 18 GB once `landing` holds 14 days of rows; the
change log is about 15 GB a day (2026-12-25). "How much is held", above. This move stands on its own: switching page checksums on needs no new directory, so it may come before
or after. After the checksums are on, a base backup is taken at once, and only a restore from that one or a later one has
them; if the move comes after that, its first base backup in the vault is such a one.

## Restoring

**First resorts, without any vault.** A dropped table: `hack/lake-warehouse.sh undrop` (kept 30 days). A file deleted or
overwritten in the versioned lake, within 14 days: an earlier version is there.

```bash
# RCLONE_CONFIG_S3_* as for the platform's vault: docs/UPGRADES-HUB.md there. The time goes on the SOURCE only.
rclone copy "s3,version_at='2027-01-03T12:00:00Z':alice-datalake-v2-lake/warehouse/<table>/" s3:alice-datalake-v2-lake/warehouse/<table>/
```

### From the lake's vault

**Not by time in a vault** (`rclone --s3-version-at`): there it leaves files out without an error on this S3. These go by
the versions:

```bash
hack/lake-restore.sh list                               # the moments: one per run
hack/lake-restore.sh table <moment> alice.<table>       # one table, while the rest of the catalog lives on
hack/lake-restore.sh files <moment>                     # every file of that moment
hack/lake-restore.sh dump <moment>                      # the catalog's dump of it, into the lake bucket
```

`list` marks a moment that is not a good one:

- `NOT WHOLE: <tables>`: the vault did not have all the files of those tables; `table` does not offer them then.
- `TABLES UNKNOWN`: the catalog did not answer that run. `NO DUMP`: there is no dump of it.
- `THE COPY HAD ERRORS`: a file could not be copied.
- `HELD`: the copy refused to hide anything that day, so the list of that moment still has files the lake had already
  dropped (a purged table's, say). **`files <moment>` puts those back into the lake, too**; `list` says how many. `table`
  brings only the directory of its table.

Take an unmarked moment when there is a choice; after a leaked key, one from before the leak. The copy need not be stopped
first: it hides nothing by itself when the lake is damaged.

`table` copies back the files the table had then and, when the catalog no longer has it, registers it again with its
metadata file of that moment. When the catalog still has it at a LATER metadata file, it is left as it is: if the data
itself is wrong (not only missing), drop it without purge and run the command again, so that the earlier one is
registered. Rows loaded since that moment come again from `landing` (14 days): `docs/runbooks/backfill.md`.

**Everything lost, the catalog too:** `files <moment>`, then `dump <moment>`, fetch the dump
(`rclone copyto s3:alice-datalake-v2-lake/recovered/catalog-<moment>.dump catalog.dump`), and `pg_restore --clean
--if-exists` it into the catalog's database with Lakekeeper stopped, with the same `lakekeeper-pg-encryption` as before
(`secrets/escrow/` of the platform repository).

### A database from a vault, when what is there now cannot be used

**Do this soon:** in `vault-landing` what is no longer current goes 7 days after it was written.

Barman reads only what is current. Take every file as Barman left it (the first version written; of `backup.info`, which
it writes twice, the first that says `DONE`) into a new directory of the ordinary bucket, and recover from there:

```bash
hack/db-backups.sh originals <directory> <directory>-recovered   # run again if it stops before it says it has all
```

Add `- {directory: <directory>-recovered, until: "<time before the damage>", why: "copied out of the vault"}` to the
database's `closed`, then `hack/recover_database.py <database> --source <directory>-recovered`
(`bootstrap-cyfronet.md`, 8.6). Then look where the restored database ends: a recovery can stop early at a bad
change-log file and report success.

`originals` may take hours (its Job gets 12 hours): run it where the session survives, since closing it removes the Job.

**After a leaked key or a wrong write, recover to a moment before it:** add `--target-time 2027-01-03T11:00:00Z` (UTC) to
`recover_database.py`. Without it the recovery replays every change-log file it finds, those written after the damage
too. The time has to lie before the last change the log has, or PostgreSQL ends the recovery with an error
([CloudNativePG, recovery targets](https://github.com/cloudnative-pg/cloudnative-pg/blob/main/docs/src/recovery.md#recovery-targets)).

## When the copy was refused

Alert `LakeCopyRefused`. New files are still copied and the locks go on; nothing is hidden. The job's log says why:

- `table ...: N files that its current snapshot needs are not in the lake`, or `table ... cannot be read`: the lake is
  damaged. Restore it (above) before anything else.
- `table ... is gone from the catalog, and its files from the lake`: it was purged. On purpose? Then accept.
- `N of the M files the last run that hid had left would be hidden, more than 75%`: more went than expected of a weekly
  maintenance. Find out what removed it.
- `the catalog cannot be asked`: Lakekeeper does not answer. It goes away with that.
- `the record of the last run that hid cannot be read`: somebody wrote into the vault (below), then accept.
- `the vault holds files but there is no record of a run that hid`: the first run did not end well, or the record was
  removed. Find out which, then accept (after a first run with errors: `hack/lake-copy.sh accept 0`, once).
- `the lake lists nothing`: nothing is copied either, and it is never accepted.
- After `hack/reset-pipeline.sh` the reason is that: once the next ingest has filled the lake again, accept.

It stays refused until what it refused is gone (the files are back, the catalog answers) or somebody accepts:
`hack/lake-copy.sh accept <number>` runs once and hides what is gone, when you know why it is gone. What it hides stays in
the vault, locked, for up to 30 days, and the restore still finds it.

**A run says `immutable file modified`, or that one of its own records cannot be read:** somebody wrote into the vault.
Nothing is lost, and the locks of what is current go on. What was written over stays locked but is no longer extended: at
least 29 days to restore or to copy out. Restore first if the lake needs it. Then hide what was written over, so that the
next run writes the lake's files anew: `rclone delete s3:alice-datalake-v2-vault-lake/warehouse` (a delete without a
version: the versions stay).

## What has been tried, and what has not

Tried on 2026-12-25, on trial buckets (GOVERNANCE, one day) and a `kind` cluster with the images production pins
(PostgreSQL 19.0, Lakekeeper 0.15.3, rclone 1.76.1, the ingest image, the plugin's sidecar):

- versioning switched on for a lake that already held tables;
- the copy: a first run and a second (every lock moved forward); a changed file; the share limit (lowered to 1% for the
  trial), with new files copied while refused, and `accept`; half of the lake gone and all of it; a purged table; a table
  whose files the vault does not have whole; no catalog, and no dump; files in the vault written over;
- restores: half the files; everything to an earlier moment, with the catalog; one purged table while the catalog lived
  on; `undrop`; everything out of a lake vault whose objects had all been hidden or written over, and a database out of
  such a vault (`db-backups.sh originals` and Barman, 60,000 rows equal).

Not tried: anything on the real buckets and clusters; COMPLIANCE on the two new vaults (the trials used GOVERNANCE); that
lifecycle rules expire anything here; the shell scripts' own run and their key (the Jobs they print were applied in a
trial namespace); `hack/lake-copy.sh`; CloudNativePG and its plugin writing into a vault or recovering from one (Barman's
programs were run directly); what a move does to running clusters; Trino; `maintenance.py`, the nightly ingest and
`reset-pipeline.sh` beside the versioning and the copy; the share limit against a real maintenance; the copy at the size
of the real lake; an object over 5 GB.
