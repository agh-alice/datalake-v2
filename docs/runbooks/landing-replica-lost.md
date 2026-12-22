# Runbook: a database replica that cannot catch up

**Alert:** `CNPGClusterUnhealthy` (fewer streaming replicas than expected for 15 minutes).

First give it time: a restarted or moved replica catches up by itself. It is
lost for good only if it was down so long that the primary discarded the WAL it
still needed (`max_slot_wal_keep_size`: 20GB on `landing`, 1GB on `catalog`).

```bash
PRIMARY=$(kubectl -n datalake-storage get cluster landing -o jsonpath='{.status.currentPrimary}')
kubectl -n datalake-storage exec "$PRIMARY" -c postgres -- psql -U postgres -c \
  "select slot_name, active, wal_status from pg_replication_slots"
```

`wal_status = lost` means it can never catch up; there is no WAL archive yet.
Two things to know:

- **Its pod may still look Ready and answer reads with old data.** Trino reads
  `landing-rw` (the primary), so it is not affected; anything using `landing-ro`
  or `landing-r` is.
- **CloudNativePG does not re-clone it by itself**, and deleting only the pod
  brings back the same volume.

To re-clone, delete the replica's volume claim and pod together; the operator
then builds a new instance from the primary. **Check twice that it is not the
primary.** The new copy needs its full volume size free in the Cinder quota,
because the old volume is kept (`Retain`) until someone deletes it.

```bash
kubectl -n datalake-storage get pods -l cnpg.io/cluster=landing -L cnpg.io/instanceRole
kubectl -n datalake-storage delete pvc/landing-N pod/landing-N     # N = the lost REPLICA
```
