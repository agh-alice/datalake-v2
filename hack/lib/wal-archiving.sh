# shellcheck shell=bash
# Sourced by hack/s3-key.sh and hack/check-backup-store.sh.

# The names of the two databases, from the storage chart.
wal_clusters() { yq -r '.landingDb.name, .lakekeeperDb.name' envs/prod/storage/values.yaml; }

# Prove that a database archives NOW: finish the current WAL file and wait until
# that very file is in S3. The Cluster's ContinuousArchiving condition is no proof,
# it keeps saying True until the next file fails, which on a quiet database can take
# a long time.
prove_wal_archiving() { # prove_wal_archiving <cluster>
  local ns=datalake-storage primary wal archived i
  primary="$(kubectl -n "$ns" get cluster.postgresql.cnpg.io "$1" -o jsonpath='{.status.currentPrimary}')"
  [ -n "$primary" ] || { echo "FAIL: $1 has no primary" >&2; return 1; }
  # With the emergency stop on, PostgreSQL also counts every file as archived.
  if kubectl -n "$ns" get objectstore.barmancloud.cnpg.io "$1-backup" -o yaml | grep -q -e '- --version'; then
    echo "FAIL: the archiving of $1 is switched OFF, its WAL is thrown away (runbook, section 8.4)" >&2
    return 1
  fi
  wal_psql() { kubectl -n "$ns" exec "$primary" -c postgres -- psql -XAtqc "$1"; }
  # The restore point is there to have something in the file: PostgreSQL does not
  # finish an empty one.
  wal_psql "select pg_create_restore_point('prove_wal_archiving')" >/dev/null
  wal="$(wal_psql "select pg_walfile_name(pg_switch_wal())")"
  [[ "$wal" =~ ^[0-9A-F]{24}$ ]] || { echo "FAIL: $1: no WAL file name but: $wal" >&2; return 1; }
  for ((i = 0; i < 60; i++)); do
    archived="$(wal_psql "select left(last_archived_wal, 24) >= '$wal' from pg_stat_archiver")"
    [ "$archived" = t ] && { echo "$1: WAL file $wal, finished just now, is archived"; return 0; }
    sleep 5
  done
  echo "FAIL: $1: WAL file $wal is not archived after 5 minutes. The reason:" >&2
  echo "  kubectl -n $ns logs $primary -c plugin-barman-cloud --tail=50" >&2
  return 1
}
