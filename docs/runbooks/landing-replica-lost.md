# Runbook: a database replica that cannot catch up

**Alert:** `CNPGClusterUnhealthy` (fewer streaming replicas than expected for 15 minutes).

First give it time: a restarted or moved replica catches up by itself. If it was down so
long that the primary discarded the WAL it still needed (`max_slot_wal_keep_size`: 20GB on
`landing`, 1GB on `catalog`), it fetches that from the backups on S3, as long as there was
no gap in the archiving (`hack/db-backups.sh status`).

```bash
PRIMARY=$(kubectl -n datalake-storage get cluster landing -o jsonpath='{.status.currentPrimary}')
kubectl -n datalake-storage exec "$PRIMARY" -c postgres -- psql -U postgres -c \
  "select slot_name, active, wal_status from pg_replication_slots"
```

`wal_status = lost` means that the primary cannot help it any more. Look whether it is
catching up from S3 before you delete anything: its log then says `restored log file` again
and again, and this number falls:

```bash
kubectl -n datalake-storage exec landing-N -c postgres -- psql -U postgres -Atc \
  "select now() - pg_last_xact_replay_timestamp()"
```

Only if it does not, it has to be built anew. Two things to know:

- **Its pod may still look Ready and answer reads with old data.** Trino reads
  `landing-rw` (the primary), so it is not affected; anything using `landing-ro`
  or `landing-r` is.
- **CloudNativePG does not re-clone it by itself**, and deleting only the pod
  brings back the same volume.

To re-clone, delete the replica's volume claim and pod together; the operator
then builds a new instance from the primary. **Check twice that it is not the
primary.** The new copy needs its full volume size free in the Cinder quota (100 GB for
`landing`; 86 were free on 2026-12-23), because the old volume is kept (`Retain`) until
someone deletes it: delete that one first if there is no room.

The copy starts only after a checkpoint on the primary: the one that is running and then
one of its own, on `landing` up to an hour in all (`checkpoint_timeout` 30min).
`psql -U postgres -c checkpoint` on the primary, while it waits, cuts that short.

```bash
kubectl -n datalake-storage get pods -l cnpg.io/cluster=landing -L cnpg.io/instanceRole
kubectl -n datalake-storage delete pvc/landing-N pod/landing-N     # N = the lost REPLICA
```
