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

**What a lock does not stop.** With the key somebody can still hide or overwrite everything (the older versions stay for
the lock's time), take the default retention away (an alert: `VaultWithoutDefaultLock`), extend a lock (which breaks recovery by time: below), and fill the grant with data
nobody can delete. The grant's end (2027-05-27, then 30 days) removes all of it, locked or not.

## How much is held that nobody can free

GB locked so many days after a vault's first object. **[M]** from measurements of 2026-12-25, **[C]** calculated, **[G]**
guessed. The grant has 2 TB for everything.

| Vault | today: 7 days | 30 days | 90 days | five times the load: 7 | 30 | 90 |
|---|---|---|---|---|---|---|
| `vault-landing`: 14 GB of change log and 1.2 GB of base backup a day [M], 7 days [C] | 110 | 110 | 110 | 550 | 550 | 550 |
| `vault-lake`: the lake and what left it in the last 30 days [G, may be off by two] | 6 | 25 | 30 | 25 | 110 | 150 |
| `alice-platform-vault`: etcd snapshots of 69 MB, six a day [M], hub, states, catalog | 3 | 14 | 14 | 3 | 14 | 14 |
| **together** | **120** | **150** | **155** | **580** | **675** | **715** |

A program that writes much more than it should, for instance a nightly that rewrites the whole lake again and again, has
no ceiling here but the grant: the alerts `S3NearlyFull` and `S3FullInThirtyDays` are what notices.

## Switching on, one step at a time

Each step is a change of its own. Nothing of this is on when `lakeCopy.enabled` is false, no database has a `bucket` of
its own, and versioning was never switched on.

### 1. Versioning of the lake

A delete or an overwrite in the lake then only hides what was there; the rule removes it 14 days later. It protects
against a wrong command or a fault of a program, not against somebody with the key.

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

It runs every day at 09:00 UTC, after the nightly and before the Sunday maintenance.

- Back: `lakeCopy.enabled: false`. What was written stays until its lock ends.

### 3. The catalog's backups into the platform's vault

A move is a new chain of backups: a new directory, a first base backup in the vault, the old directory closed with its
`until`.

```bash
now=$(date -u +%Y-%m-%dT%H:%MZ)
python3 hack/next_directory.py catalog "$(yq -r .backups.catalog.directory envs/prod/storage/values.yaml)" \
  "$now" "moves to the platform's vault" <new-directory> --bucket alice-platform-vault
```

Merge the diff, then `hack/db-backups.sh verify catalog`. Proof: the newest base backup read back locked (the alert
`VaultBackupNotLocked` stays quiet, `s3_newest_object_lock_days`), and a restore as below.

- The old directory stays in the old bucket. Nothing removes its files any more: that is a person's decision later.
- Back: the same with `--bucket alice-datalake-v2-db-backups` and another new directory.

### 4. `landing`'s backups into their vault

As step 3, with `make s3-vault VAULT=alice-datalake-v2-vault-landing APPLY=1` first and `landing` /
`alice-datalake-v2-vault-landing`. Every base backup is 1.2 GB and the change log about 14 GB a day (2026-12-25), all of
it held for 7 days. This move stands on its own: switching page checksums on needs no new directory, so it may come before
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

**Do not go by time in a vault.** `rclone --s3-version-at` can be defeated with our key without deleting anything: a lock
extended by one second (which anybody with the key may do, also under COMPLIANCE) gives the object a new time, and if it is
then deleted or overwritten, a copy "as of before the attack" silently leaves it out (seen on 2026-12-25). The daily
extension of the lake's vault does the same without any attacker. Both restores below go by the versions themselves.

```bash
hack/lake-restore.sh list                               # the moments: one per run
hack/lake-restore.sh table <moment> alice.<table>       # one table, while the rest of the catalog lives on
hack/lake-restore.sh files <moment>                     # every file of that moment
hack/lake-restore.sh dump <moment>                      # the catalog's dump of it, into the lake bucket
```

They read each run's lists as first written, so hiding them or writing over them does not stop a restore. Suspend nothing
first: the copy refuses by itself when the lake is damaged.

**The first version is the job's, or Barman's, only for what was written before anybody else had the key.** Names can be
guessed (a run's time, the next change-log file), and somebody with the key can write one first; theirs is then the first.
After a leak, use what is from before it: a moment from before the leak, a recovery target before it. Nothing in a file
proves who wrote it. A recovery can also end early at a bad change-log file and report success: look where the restored
database ends.

`table` copies back the files the table had then and, when the catalog no longer has it, registers it again with its
metadata file of that moment. When the catalog still has it at a LATER metadata file, it is left as it is: if the data
itself is wrong (not only missing), drop it without purge and run the command again, so that the earlier one is
registered. Rows loaded since that moment come again from `landing` (14 days): `docs/runbooks/backfill.md`.

**Everything lost, the catalog too:** `files <moment>`, then `dump <moment>`, fetch the dump
(`rclone copyto s3:alice-datalake-v2-lake/recovered/catalog-<moment>.dump catalog.dump`), and `pg_restore --clean
--if-exists` it into the catalog's database with Lakekeeper stopped, with the same `lakekeeper-pg-encryption` as before
(`secrets/escrow/` of the platform repository).

### A database from a vault, after somebody used our key on it

**Do this at once.** A version that was written over or hidden goes when its lock ends, and in `vault-landing` that is 7
days after it was WRITTEN, not after the attack: the oldest base backup may have a day left, the newest about six.

Barman reads only what is current. Take every file as Barman left it (the first version written; of `backup.info`, which
it writes twice, the first that says `DONE`) into a new directory of the ordinary bucket, and recover from there:

```bash
hack/db-backups.sh originals <directory> <directory>-recovered   # run again if it stops before it says it has all
```

Add `- {directory: <directory>-recovered, until: "<time before the damage>", why: "copied out of the vault"}` to the
database's `closed`, then `hack/recover_database.py <database> --source <directory>-recovered`
(`bootstrap-cyfronet.md`, 8.6).

## When the copy was refused

Alert `LakeCopyRefused`. Nothing was hidden, and the locks in the vault went on as usual. The job's log says why:

- `a file that the current snapshot needs is not in the lake`, or `table ... cannot be read`: the lake is damaged.
  Restore it (above) before anything else.
- `table ... is gone from the catalog, and its files from the lake`: it was purged. On purpose? Then accept.
- `... files would be hidden, more than 75%`: more went than a weekly maintenance removes. Find out what removed it.
- `the lake lists nothing`: never accepted.
- After `hack/reset-pipeline.sh` the reason is that: once the next ingest has filled the lake again, accept.

**Somebody wrote into the vault itself** (the log: `immutable file modified`, or the last status cannot be read). Nothing
is lost, and the locks of what is current go on. What was written over stays locked but is no longer extended: at least
29 days to restore or to copy out. Restore first if the lake needs it. Then hide what was written over, so that the next
run writes the lake's files anew: `rclone delete s3:alice-datalake-v2-vault-lake/warehouse` (a delete without a version:
the versions stay). Nothing notices a vault whose files were only hidden: the next run copies them again and says `ok`.

`hack/lake-copy.sh accept <number>` runs once and hides what is gone, when you know why it is gone. What it hides stays
in the vault, locked, for up to 30 days, and the restore still finds it.

## What has been tried, and what has not

Tried on 2026-12-25, on trial buckets (GOVERNANCE, one day) and a `kind` cluster with the images production pins
(PostgreSQL 19.0, Lakekeeper 0.15.3, rclone 1.76.1, the ingest image, the plugin's sidecar):

- versioning switched on for a lake that already held tables;
- the copy: a first run and a second (every lock moved forward), a changed file, half of the lake and all of it deleted
  (refused), the share limit (lowered to 1% for the trial) and `accept`;
- restores: half the files; everything to an earlier moment, with the catalog; one purged table while the catalog lived
  on; `undrop`;
- both kinds of vault after an attack with the full key (every lock extended, objects hidden or overwritten, the default
  removed): the lake by `lake-restore.sh` (294 files; rows and contents equal), a database by `db-backups.sh originals`
  and Barman (60,000 rows equal);
- junk written over the job's status and over files in the vault: every lock extended first, the run failed, and it
  passed after the written-over files were hidden.

Not tried: anything on the real buckets and clusters; COMPLIANCE on the two new vaults (the trials used GOVERNANCE, which
the key can bypass when asked to); that lifecycle rules expire anything here; the shell scripts' own run and their key
(the Jobs they print were applied in a trial namespace); `hack/lake-copy.sh`; CloudNativePG and its plugin writing into a
vault or recovering from one (Barman's programs were run directly); what a move does to running clusters; Trino;
`maintenance.py`, the nightly ingest and `reset-pipeline.sh` beside the versioning and the copy; the copy at the size of
the real lake; an object over 5 GB.
