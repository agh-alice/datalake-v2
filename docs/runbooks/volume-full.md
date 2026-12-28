# Runbook: S3 refuses writes, or a database's volume is full

PostgreSQL keeps every file of change log (WAL) that it could not archive. When S3 refuses
writes the volume fills, and at the end the database stops. **Do not delete anything under
`pg_wal`, do not delete the Cluster, a pod or a volume claim.** What PostgreSQL has written
to its WAL is still there. (On `landing` commits are asynchronous, `synchronous_commit: off`:
as in every crash the last second of them can be missing.)

`<db>` is `landing` or `catalog`. Everything needs the cluster's kubectl context and a
checkout of the current `main`.

## Which case is it?

```bash
hack/db-backups.sh status
kubectl -n datalake-storage get cluster
```

| What you see | Go to |
|---|---|
| Cluster: `Not enough disk space`. Alert `CNPGClusterUnhealthy`; `WALArchivingFailing` may have gone quiet, a stopped database reports nothing | 1 |
| `WAL files waiting` grows, alert `WALArchivingFailing` | 2 |
| `STOPPED`, alert `WALArchivingStopped` | 3 |
| `STOPPED`, and files go on waiting | a new or restored Cluster that has never reached S3: `wal-guard` cannot stop that one. Now: `hack/db-backups.sh stop <db> "why"`, then 3 |

## 1. The volume is full and the database has stopped

```bash
hack/db-backups.sh try              # does S3 take files?
```

**S3 takes files** (`OK`): the backups stay whole, too.

```bash
hack/db-backups.sh unblock <db>
hack/db-backups.sh status           # until no WAL file is waiting any more
hack/db-backups.sh verify <db>
```

**S3 refuses**, and you cannot repair it now: the data is kept, the backups end here.

```bash
hack/db-backups.sh stop <db> "why"  # warnings about SQL are normal, PostgreSQL is down
hack/db-backups.sh unblock <db>
```

Then 3, as soon as S3 is back.

`unblock` needs up to 5 minutes to get into the pod (Kubernetes waits before it restarts a
container that keeps failing). Then it makes a tenth of the volume free: with S3 half a
second per file, 5 minutes on `landing`; without, seconds. PostgreSQL archives the rest while
it is running again, some 5,000 files in 40 minutes. `unblock` may be interrupted and started
again at any point.

S3 working again does not bring the database back by itself: the archiver runs only while
PostgreSQL does. The operator does not fail over either, although the replicas are healthy.

## 2. S3 refuses, the database still runs

Why does it refuse?

```bash
kubectl -n datalake-storage logs <primary> -c plugin-barman-cloud --tail=50
```

An expired grant, a changed key (`bootstrap-cyfronet.md`, 8.5), a full bucket
(`S3NearlyFull`), or Cyfronet is down. **Repaired in time, nothing is lost**: the waiting
files go to S3 by themselves.

How much time there is, with 14 days of rows in `landing` and nothing else wrong:

| | mean of the last year, 10 days of rows | the same, 14 days | busiest week since 2018 plus 20%, 5 days |
|---|---|---|---|
| `landing`: `wal-guard` gives the backups up after | 38 hours | 7 hours | at once |
| free at that moment, and how long that would last | 15 GB, 24 hours | 15 GB, 24 hours | less than 15 GB, 10 hours at most |
| `catalog`: `wal-guard` gives the backups up after | 39 hours or more, 8 GB waiting | the same, while it writes less than 16 MB in 5 minutes | the same |
| free at that moment | 2 GB, 10 hours | | |

(`hack/capacity.py --days 10`, 2026-12-28, with the texts of the traces, once the days are full. Only fewer days of rows or a larger
volume give more time: `docs/capacity/README.md`, "`landing`'s disk: the plan".)

**`wal-guard`** looks every five minutes. Below the mark (`backups.<db>.stopBelowGB`), and
only if files are really waiting, it does what `hack/db-backups.sh stop <db> "why"` does,
which you can also do yourself at any time. If it does not work, `WALGuardNotWorking` says
so; `WALArchivingFailing` does not depend on it.

## 3. The backups were given up

The database runs and accepts writes, and its WAL is thrown away. Nothing written since the
moment in the alert `WALArchivingStopped` can be restored. Argo CD leaves this alone, nothing
has to be done on the hub or in Git. When S3 takes files again:

```bash
hack/db-backups.sh start <db>       # tries S3, then writes a new directory into values.yaml
git diff; make lint                 # then a pull request, and merge it
hack/db-backups.sh verify <db>      # base backup, proof without a gap, and the alert ends
```

Nothing restarts. The old directory can still be restored up to the moment noted beside it.

## What is behind it

- **Why giving up the backups is right:** the same choice as pgBackRest's
  [`archive-push-queue-max`](https://pgbackrest.org/configuration.html): "Better to lose the
  backup than have PostgreSQL go down." The Barman Cloud plugin has no such setting (v0.16.0;
  its issue [#941](https://github.com/cloudnative-pg/plugin-barman-cloud/issues/941) is
  about the same pile-up), hence `envs/prod/storage/files/wal_guard.py`.
- **Why a new directory, where pgBackRest goes on in the old one:** until the first base
  backup after the gap is complete, a restore ends at the gap and calls itself healthy.
  Tried: 222 of 285 rows, no error. Afterwards the same directory would do: the newest
  state came back complete, and a moment inside the gap failed loudly.
- **What `unblock` does:** it fences the instance (annotation `cnpg.io/fencedInstances`: the pod
  and its volume stay, PostgreSQL is down), hands the oldest waiting files to the operator's
  own archiver, or after a stop marks all as archived, removes with `pg_archivecleanup` what
  is older than the last checkpoint, every replica's position and the first file that still
  waits, and lifts the fence.
- **The trap, if you must do it by hand:** never delete a WAL file whose marker
  `pg_wal/archive_status/<file>.ready` is still there. The plugin takes several files at a
  time and fails on the missing ones; archiving then never starts again, and the volume fills
  a second time. If it has happened: remove the markers that have no file.
- **Not possible here:** a larger volume. `cinder-perf` is not expandable.
- **A volume that is full of rows**, not of WAL: `wal-guard` does nothing, on purpose.
  `DiskFullInThreeWeeks` and `docs/capacity/README.md` are about that.

Tried on 2026-12-24 on throwaway Clusters (1Gi, PostgreSQL 19, CloudNativePG 1.31, plugin
0.16.0), under an Argo CD Application with the settings of `datalake-storage`: the stop by
`wal-guard` and by hand survived a self-heal, a change in Git of other fields of the same
objects, and a hard refresh; 2.3 GB of WAL went through the 1Gi volume after S3 had begun
to refuse, without a restart.
