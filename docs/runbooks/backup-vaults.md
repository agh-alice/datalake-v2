# The database vaults: backups that our own S3 key cannot delete

One S3 key reaches every bucket of the grant and can delete every object and every version in them. A vault is a bucket
with **object lock**: what is written there cannot be removed, by anybody, before its time is over.

| Vault | Lock (COMPLIANCE) | What goes in | By |
|---|---|---|---|
| `alice-platform-vault` | 30 days | the catalog database's backups (and the platform's own) | Barman Cloud plugin |
| `alice-datalake-v2-vault-landing` | 7 days | `landing`'s change log and base backups | Barman Cloud plugin |

The buckets are made in the platform repository (`make s3-vault VAULT=... APPLY=1`, `scripts/s3-vault.sh` there). The
lake is not covered here (`docs/runbooks/lake-versioning.md`).

**What cannot be undone.** A bucket made as a vault keeps object lock for good. From its first object on, everything
written there stays for the whole lock, mistakes included. Job descriptions in `landing` hold users' CERN names: nothing
in a vault can be removed on request before its lock ends.

A lock is not everything. What it does not stop, and what that means for a restore, is written in the platform
repository's `docs/BACKUP-VAULT.md`: read it before a restore after a leaked key. The grant's end (2027-05-27, then 30
days) removes all of it, locked or not.

## How much is held

GB, calculated **[C]** with `hack/capacity.py` and `docs/capacity/model.yaml` as of 2026-12-28, from measured sizes: a base
backup takes 0.16 of the database, the change log 0.46 of its size, the packed texts of the traces are not made smaller.
"Locked" is what nobody can free; "held" counts against the grant's 2 TB.

| | mean of the last year, 10 days of rows | busiest week plus 20%, 5 days | the same, 10 days (larger volumes) | 5x V1, 10 days (larger volumes) |
|---|---|---|---|---|
| `vault-landing`: a day adds (base backup + change log) | 25 (17 + 8) | 42 (23 + 19) | 60 (42 + 19) | 104 (72 + 32) |
| `vault-landing`: locked (7 days) | 170 | 290 | 420 | 730 |
| `vault-landing`: held (9 days) | 220 | 380 | 540 | 940 |
| `alice-platform-vault`: etcd snapshots (71 MB, six a day) [M], hub, states, catalog | 15 | 15 | 15 | 15 |
| **held together** | **240** | **390** | **560** | **950** |

Nine days: Barman's window of 7 days keeps 8 base backups and their change log, and what it then removes stays one day
more. The capacity guide's figure for database backups is the ordinary bucket, which keeps old versions for 7 days, not
one. Measured on 28 December 2026 **[M]**: `landing`'s base backup 1.7 GB, for 6 days of rows; its change log 11 GB a day, 5 on S3.

**If this S3 did not remove hidden versions by the lifecycle rules** (it did in a trial bucket on 26 December 2026; the real lake's
first ones are due on 11 January 2027), `vault-landing` would grow by what a day adds, for good: the grant would be full in under three months. Versions whose lock has ended
can then be removed by hand (`rclone backend cleanup-hidden`, `--dry-run` first; not tried on a locked bucket). Never
after a suspected leak: then the hidden versions are the good ones.

## Before the first move

Nothing here is on while no database has a `bucket` of its own (`backups.<database>.bucket` in
`envs/prod/storage/values.yaml`). Before one gets one:

- this S3 has been seen to remove an expired version by a lifecycle rule;
- an alert reaches a person (today Alertmanager has no receiver);
- for `landing`: the owner has said that user names may stay for 7 days that nobody can shorten.

## Moving a database's backups into its vault

A move is a new chain of backups: a new directory, a first base backup in the vault, the old directory closed with its
`until`. The catalog first:

```bash
now=$(date -u +%Y-%m-%dT%H:%MZ)
python3 hack/next_directory.py catalog "$(yq -r .backups.catalog.directory envs/prod/storage/values.yaml)" \
  "$now" "moves to the platform's vault" <new-directory> --bucket alice-platform-vault
```

The same pull request changes the pin `test_no_database_is_in_a_vault_yet` (`hack/tests/test_backups.py`): a database
moves into a vault on purpose only. Merge the diff, then `hack/db-backups.sh verify catalog`, and let it finish. **It is not optional.** The first base backups
after a move are made on a standby and begin at its last restartpoint, which can lie before the first change-log file
the vault has: such a backup cannot be restored from the vault, though Barman calls it `DONE` and it is locked. `verify`
asks for up to three newer ones, each after a checkpoint, and fails if none of them can: run it again then. Until then the vault holds nothing to restore from, the old directory covers the time
up to the move, and the unusable backups stay in the vault until their lock ends. The vault alone never reaches a moment
before its first usable backup.

**Proof, both:**

- the newest base backup read back locked in COMPLIANCE: the alert `VaultBackupNotLocked` stays quiet
  (`s3_newest_object_lock_days{mode="COMPLIANCE"}`). It says locked, not restorable;
- that backup restored **beside** the running database, looked at and deleted: below.

For `landing` the same with `landing` and `alice-datalake-v2-vault-landing` (make it first:
`make s3-vault VAULT=alice-datalake-v2-vault-landing APPLY=1`). This move stands on its own: switching page checksums on
needs no new directory, so it may come before or after. After the checksums are on, a base backup is taken at once, and
only a restore from that one or a later one has them; if the move comes after that, its first base backup in the vault is
such a one.

- The old directory stays in the old bucket, readable through its own ObjectStore `restore-<directory>` while
  `restoreFrom` names it. Nothing removes its files any more: that is a person's decision later.
- Back: the same with `--bucket alice-datalake-v2-db-backups` and another new directory.

## Restoring beside the running database

This is the proof of a move, the yearly drill, and the way to look before anything is replaced. It changes nothing in the
running database. Apply the manifest of `bootstrap-cyfronet.md`, "Restore once" (`catalog-restore`), with:

- `barmanObjectName: backup-<directory>` and `serverName: <directory>`, as
  `kubectl -n datalake-storage get objectstore` shows them;
- to a moment instead of to the end of the log:
  `bootstrap: {recovery: {source: origin, recoveryTarget: {targetTime: "2027-01-03T11:00:00Z"}}}`;
- for `landing`: the name `landing-restore` (in both objects), the image, storage size and resources of the `landing`
  Cluster, and database `mon_data` in the check.

`recover_database.py` is not for this: it replaces the running Cluster.

## Recovering a database

`hack/recover_database.py <database>` as in `bootstrap-cyfronet.md`, 8.6; it reads a closed directory where it lies,
vault or not.

**After a recovery of `catalog` there is one step more, for the ingest:** the tables lack what was loaded since the moment
recovered to, and nothing says so (`bootstrap-cyfronet.md`, 8.6, "After every recovery of `catalog`").

**After a leaked key or a wrong write, recover to a moment before it:** add `--target-time 2027-01-03T11:00:00Z` (UTC).
Without it the recovery replays every change-log file it finds, those written after the damage too. The time has to lie
before the last change the log has, or PostgreSQL ends the recovery with an error
([CloudNativePG, recovery targets](https://github.com/cloudnative-pg/cloudnative-pg/blob/main/docs/src/recovery.md#recovery-targets)).

### When what is current in a vault cannot be used

Somebody with the key wrote over files or hid them. **Do this soon:** in `vault-landing` what is no longer current goes
7 days after it was written.

Barman reads only what is current. Take every file as Barman left it (the first version written; of `backup.info`, which
it writes twice, the first that says `DONE`) into a new directory of the ordinary bucket, and recover from there:

```bash
hack/db-backups.sh originals <directory> <directory>-recovered   # run again if it stops before it says it has all
```

It may take hours (its Job gets 12): run it where the session survives, since closing it removes the Job. Add
`- {directory: <directory>-recovered, until: "<time before the damage>", why: "copied out of the vault"}` to the
database's `closed`, then `hack/recover_database.py <database> --source <directory>-recovered`. Then look where the
restored database ends: a recovery can stop early at a bad change-log file and report success.

## What has been tried, and what has not

Tried on 2026-12-25 in `kind`, with CloudNativePG 1.31.0, the Barman Cloud plugin 0.16.0, its sidecar and PostgreSQL
19.0 at production's digests, and a trial vault made by `scripts/s3-vault.sh` (GOVERNANCE, one day). `catalog` only, a
few thousand rows:

- a running database moved to the vault (`next_directory.py --bucket`, the chart's render applied): its two pods were
  not restarted, and the old directory was read through `restore-<directory>`;
- the plugin wrote base backups and change log into the vault, each locked by the bucket's default; a delete of a locked
  version with our own key was refused;
- the first three base backups after the move were unusable, as above; after a checkpoint a newer one was usable;
- pruning: with the older backups dated back, the plugin removed three base backups and the change log before the
  fourth. It hid them, without an error; every earlier version stayed, locked;
- a restore beside the running database, with the manifest of `bootstrap-cyfronet.md`, to the end of the log: every row;
- `recover_database.py --target-time` from the pruned vault: every row written before the moment, none after it; the
  recovered database then wrote a usable backup into a new directory of the vault.

The same day, `landing` as the chart renders it (one small instance): the database deleted, its trial vault attacked with
the full key (every lock moved, every file written over or hidden, the default retention removed; no earlier version could
be deleted), `db-backups.sh originals` as the script prints its Job, a `closed` entry and `recover_database.py --source`,
recovered by the plugin: the same 1500 rows by checksum, the same rights on the database, `landing_ro` connects.

Not tried: anything on the real buckets and clusters; COMPLIANCE (Barman 3.20.1 has nothing that asks to bypass a lock,
so GOVERNANCE refuses it what COMPLIANCE would); that lifecycle rules remove anything here; a move of
`landing`, its restore beside and its sizes (hours for a backup, for `originals`); `db-backups.sh verify` as it is (its
steps were run by hand); either script in the cluster's own namespace, with the key from its store, and through Argo CD;
the alerts firing on a live Prometheus.
