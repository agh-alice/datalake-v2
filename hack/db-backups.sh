#!/usr/bin/env bash
# The backups of the two databases. When to use which: docs/runbooks/
# bootstrap-cyfronet.md, sections 8.3 to 8.6.
#
#   hack/db-backups.sh try                    BEFORE `backups.enabled`: write, read and
#                                             delete in the bucket, with the plugin's own
#                                             image and key. Touches no database.
#   hack/db-backups.sh status                 what both databases do right now
#   hack/db-backups.sh verify <database>      after the merge that gave it a directory:
#                                             proves that it can be restored from there.
#                                             Until it says OK there is no backup.
#   hack/db-backups.sh stop <database> <why>  THE EMERGENCY STOP: S3 refuses writes and
#                                             the disk is filling. Restarts nothing.
#   hack/db-backups.sh chain [<directory>]    what is in the bucket, and up to where each
#                                             base backup can be restored
#
# <database>: landing or catalog. Uses the current kubectl context; what should be is
# `backups` in envs/prod/storage/values.yaml of this checkout, so be on current main.
# `try`, `verify` and `chain` look into the bucket from a pod (hack/lib/s3-pod.sh,
# hack/db_backups.py) with the key `db-backup-s3`; `--print` after `try` or `chain`
# shows the manifests instead of applying them.
set -euo pipefail
cd "$(dirname "$0")/.."

# ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar:v0.16.0, the index digest from the
# registry's manifest endpoint, 2026-12-22. Keep it at the version the platform runs:
# another Barman or botocore could behave differently.
SIDECAR="ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar@sha256:c669259e20ed1e11fad821f735c396c19d929985aa05b9544b13ecc8b5a386d0"
VALUES=envs/prod/storage/values.yaml
NS=datalake-storage
STORE=objectstore.barmancloud.cnpg.io

usage() { sed -n '5,18s/^# \{0,3\}//p' "$0" >&2; exit 2; }
fail() { echo "FAIL: $*" >&2; exit 1; }
k() { kubectl -n "$NS" "$@"; }

command="${1:-}" database="" cluster="" directory="" why="" print=""
case "$command" in
  try) [ "$#" -le 2 ] || usage; [ "${2:-}" = "" ] || [ "$2" = --print ] || usage; print="${2:-}" ;;
  status) [ "$#" -eq 1 ] || usage ;;
  chain) [ "$#" -le 3 ] || usage; for a in "${@:2}"; do if [ "$a" = --print ]; then print=1; else directory="$a"; fi; done ;;
  verify) [ "$#" -eq 2 ] || usage; database="$2" ;;
  stop) [ "$#" -eq 3 ] && [ -n "$3" ] || usage; database="$2" why="$3" ;;
  *) usage ;;
esac
case "$database" in ""|landing|catalog) ;; *) usage ;; esac

cluster_of() { case "$1" in landing) yq -r .landingDb.name "$VALUES" ;; catalog) yq -r .lakekeeperDb.name "$VALUES" ;; esac; }
[ -z "$database" ] || cluster="$(cluster_of "$database")"

setting() { # setting <name> <allowed characters>
  local value
  value="$(yq -r ".backups.$1" "$VALUES")"
  [[ "$value" != null && "$value" =~ ^[$2]+$ ]] || fail "backups.$1 in $VALUES is unset or strange: '$value'"
  printf '%s' "$value"
}

# -- the running databases ----------------------------------------------------

primary_of() {
  local pod
  pod="$(k get cluster.postgresql.cnpg.io "$1" -o jsonpath='{.status.currentPrimary}')"
  [ -n "$pod" ] || fail "$1 has no primary"
  printf '%s' "$pod"
}
sql() { k exec "$(primary_of "$1")" -c postgres -- psql -XAtqc "$2"; } # sql <cluster> <statement>
parameter() { k get cluster.postgresql.cnpg.io "$1" -o jsonpath="{.spec.plugins[0].parameters.$2}"; }
is_stopped() { # is_stopped <store>
  k get "$STORE" "$1" -o jsonpath='{.spec.configuration.wal.archiveAdditionalCommandArgs}' | grep -q -e --version
}
last_backup() { k get "$STORE" "$1" -o jsonpath="{.status.serverRecoveryWindow['$2'].lastSuccessfulBackupTime}" 2>/dev/null || true; }
waiting_files() { sql "$1" "select count(*) from pg_ls_archive_statusdir() where name like '%.ready'"; }

# Finish the current WAL file and wait until PostgreSQL has got rid of it; prints its
# name. NO proof that it is in S3: PostgreSQL cannot tell that from thrown away.
finish_wal_file() { # finish_wal_file <cluster>
  local wal i
  # The restore point is there to have something in the file: PostgreSQL does not
  # finish an empty one.
  sql "$1" "select pg_create_restore_point('db-backups.sh')" >/dev/null
  wal="$(sql "$1" "select pg_walfile_name(pg_switch_wal())")"
  [[ "$wal" =~ ^[0-9A-F]{24}$ ]] || fail "$1: no WAL file name but: $wal"
  for ((i = 0; i < 60; i++)); do
    [ "$(sql "$1" "select left(last_archived_wal, 24) >= '$wal' from pg_stat_archiver")" = t ] && { printf '%s' "$wal"; return 0; }
    sleep 5
  done
  fail "$1: WAL file $wal is not archived after 5 minutes. The reason: kubectl -n $NS logs $(primary_of "$1") -c plugin-barman-cloud --tail=50"
}

status() {
  local db store used
  for db in landing catalog; do
    cluster="$(cluster_of "$db")" store="$(parameter "$cluster" barmanObjectName)" used="$(parameter "$cluster" serverName)"
    echo "$db (Cluster $cluster)"
    [ -n "$store" ] || { echo "  no backups: \`backups.enabled\` is false or not deployed yet"; continue; }
    if [[ "$store" == backup-off-* ]]; then
      echo "  OFF: its WAL is thrown away"
    elif is_stopped "$store"; then
      echo "  STOPPED BY HAND: its WAL is thrown away although Git says directory $used. Next: put the stop into Git"
    else
      echo "  archives to directory $used; last base backup there: $(last_backup "$store" "$used" | grep . || echo "NONE YET")"
    fi
    echo "  WAL files waiting: $(waiting_files "$cluster")"
    k exec "$(primary_of "$cluster")" -c postgres -- df -h /var/lib/postgresql/data | tail -1 | awk '{print "  disk: " $3 " used, " $4 " free, " $5}'
  done
}

# -- stop ---------------------------------------------------------------------

stop() {
  local store used at i left alert="wal-archiving-stopped-$cluster"
  store="$(parameter "$cluster" barmanObjectName)" used="$(parameter "$cluster" serverName)"
  [ -n "$store" ] || fail "$cluster has no backups to stop"
  if [[ "$store" == backup-off-* ]]; then echo "$cluster is off already, in Git too"; return 0; fi
  # Up to when the directory is good: the last file that arrived, not now. The files
  # that are waiting will be thrown away too. Kept in the alert for a second run on the
  # same directory.
  at="$(k get prometheusrule "$alert" -o jsonpath='{.metadata.annotations.directory} {.metadata.annotations.good-until}' 2>/dev/null || true)"
  case "$at" in "$used "?*) at="${at#* }" ;; *) at="" ;; esac
  at="${at:-$(sql "$cluster" "select to_char(coalesce(last_archived_time, now()) at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI\"Z\"') from pg_stat_archiver" || true)}"
  # Nothing before the stop itself may keep it from happening: the disk is filling.
  at="${at:-unknown}"

  # 1. An alert for as long as this lasts, first of all: from here on the database
  #    looks healthy to everybody else. `verify` removes it.
  k apply -f - >/dev/null <<YAML || echo "WARNING: no alert says that the backups are off. Put the stop into Git at once" >&2
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: $alert
  namespace: $NS
  labels: {release: monitoring}
  annotations: {directory: "$used", good-until: "$at"}
spec:
  groups:
    - name: $alert
      rules:
        - alert: WALArchivingOff
          expr: vector(1)
          labels: {severity: warning, cluster: $cluster, namespace: $NS, stopped: by-hand}
          annotations:
            summary: Database $cluster is not being backed up, stopped by hand
            description: >-
              Its WAL is thrown away. Nothing written since $at can be restored. How to
              go on: docs/runbooks/bootstrap-cyfronet.md, section 8.4.
YAML
  # 2. No base backup from now on: one without its WAL is worthless but looks complete.
  k patch scheduledbackup.postgresql.cnpg.io "$used" --type=merge -p '{"spec":{"suspend":true}}' >/dev/null ||
    echo "WARNING: ScheduledBackup $used is not suspended (not there?). A base backup made from now on is worthless" >&2
  # 3. A database that has never archived anything asks S3 first whether the directory
  #    is empty, and would go on failing there.
  if k exec "$(primary_of "$cluster")" -c postgres -- test -e /var/lib/postgresql/data/pgdata/.check-empty-wal-archive 2>/dev/null; then
    k annotate cluster.postgresql.cnpg.io "$cluster" cnpg.io/skipEmptyWalArchiveCheck=enabled --overwrite >/dev/null ||
      echo "WARNING: the annotation cnpg.io/skipEmptyWalArchiveCheck could not be set; the archiving may go on failing" >&2
  fi
  # 4. The stop. Part of no pod, so nothing restarts (templates/db-backups.yaml).
  k patch "$STORE" "$store" --type=merge \
    -p '{"spec":{"configuration":{"wal":{"archiveAdditionalCommandArgs":["--version"]}}}}' >/dev/null
  echo "stopped; $used is good until $at. Waiting for PostgreSQL to notice, which can take minutes"
  for ((i = 0; i < 120; i++)); do
    left="$(waiting_files "$cluster" || true)"
    [ "$left" != 0 ] || break
    sleep 5
  done
  cat <<TEXT

PUT IT INTO GIT NOW, in $VALUES, and merge:

  $database:
    directory: ""
    closed:   # add to what is there
      - {directory: $used, until: "$at", why: "$why"}

TEXT
  is_stopped "$store" || fail "the stop is gone again, somebody or something has undone it. Look at the disk, and start this again"
  [ "$left" = 0 ] || fail "${left:-unknown how many} WAL files are still waiting after 10 minutes: kubectl -n $NS logs $(primary_of "$cluster") -c plugin-barman-cloud --tail=50"
  # Files that are done with go at the next checkpoint.
  sql "$cluster" checkpoint >/dev/null
  status_disk="$(k exec "$(primary_of "$cluster")" -c postgres -- df -h /var/lib/postgresql/data | tail -1 | awk '{print $4 " free, " $5 " used"}')"
  echo "no WAL file is waiting any more; disk: $status_disk"
  k get backup.postgresql.cnpg.io -o jsonpath='{range .items[?(@.spec.cluster.name=="'"$cluster"'")]}{.metadata.name} {.status.phase}{"\n"}{end}' |
    awk '$2 != "completed" && $2 != "failed" && NF {print "a base backup is running and will be worthless, whatever it says: " $1}'
}

# -- pods that look into the bucket -------------------------------------------

endpoint="" region="" bucket=""
bucket_pod() { # bucket_pod {try|chain} [<directory> [<WAL file it has to reach>]]
  endpoint="$(setting endpoint 'a-z0-9:/.-')" region="$(setting region 'a-z0-9-')" bucket="$(setting bucket 'a-z0-9.-')"
  # shellcheck disable=SC2034 # read by hack/lib/s3-pod.sh
  S3_POD_TITLE=db-backups S3_POD_KEY=db-backup-s3
  pod_command="$1" pod_directory="${2:-}" pod_reaches="${3:-}"
  # shellcheck source=lib/s3-pod.sh
  . hack/lib/s3-pod.sh
  if [ -n "$print" ]; then s3_pod_manifests; return 0; fi
  s3_pod_run
}
s3_pod_files() { echo hack/db_backups.py hack/s3_keys.py; }
s3_pod_container() {
  cat <<YAML
          image: "$SIDECAR"
          command: [/venv/bin/python3, /script/db_backups.py, $pod_command]
          env:
            - {name: BACKUP_ENDPOINT, value: "$endpoint"}
            - {name: BACKUP_BUCKET, value: "$bucket"}
            - {name: BACKUP_KEYS_DIR, value: /keys}
            - {name: DIRECTORY, value: "$pod_directory"}
            - {name: REACHES, value: "$pod_reaches"}
            # The same three as in templates/db-backups.yaml.
            - {name: AWS_DEFAULT_REGION, value: "$region"}
            - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
            - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
          resources:
            requests: {cpu: 100m, memory: 256Mi}
            limits: {memory: 1Gi}
YAML
}

# -- verify -------------------------------------------------------------------

ask_for_base_backup() { # ask_for_base_backup <cluster> <directory>
  k create -o name -f - <<YAML
apiVersion: postgresql.cnpg.io/v1
kind: Backup
metadata: {generateName: $2-verify-, namespace: $NS}
spec:
  cluster: {name: $1}
  method: plugin
  pluginConfiguration: {name: barman-cloud.cloudnative-pg.io}
YAML
}

verify() {
  local used store i round wal phases asked=""
  used="$(yq -r ".backups.$database.directory" "$VALUES")" store="backup-$used"
  [ -n "$used" ] || fail "$VALUES gives $database no directory: there is nothing to verify"
  echo "$database: directory $used"
  # 1. What Git says has to have arrived.
  for ((i = 0; i < 120; i++)); do
    [ "$(parameter "$cluster" barmanObjectName)/$(parameter "$cluster" serverName)" = "$store/$used" ] && k get "$STORE" "$store" >/dev/null 2>&1 && break
    [ "$i" -ne 0 ] || echo "waiting for Argo CD: the Cluster still uses $(parameter "$cluster" barmanObjectName)"
    [ "$i" -lt 119 ] || fail "not after 10 minutes. Is it merged, and is this checkout the current main? Otherwise: Sync of the Application datalake-storage on the hub"
    sleep 5
  done
  ! is_stopped "$store" || fail "$used was stopped by hand. It has a gap now and must not be used again: put the stop into Git, then give a new directory"
  # 2. A base backup. The ScheduledBackup makes one at once.
  finish_wal_file "$cluster" >/dev/null
  echo "waiting for a base backup in $used (the size of the database decides how long; it is safe to start this again)"
  for ((i = 0; ; i++)); do
    [ -z "$(last_backup "$store" "$used")" ] || break
    phases="$(k get backup.postgresql.cnpg.io -o jsonpath='{range .items[?(@.spec.cluster.name=="'"$cluster"'")]}{.status.phase}{"\n"}{end}')"
    # After 2 minutes, unless one is on its way. "completed" is none of them: it may
    # be from an older directory.
    if [ "$i" -ge 12 ] && [ -z "$asked" ] && ! grep -q -v -x -e completed -e failed -e '' <<<"$phases"; then
      asked="$(ask_for_base_backup "$cluster" "$used")"
      echo "asked for one: $asked"
    fi
    if [ -n "$asked" ] && [ "$(k get "$asked" -o jsonpath='{.status.phase}')" = failed ]; then
      fail "$asked failed: $(k get "$asked" -o jsonpath='{.status.error}')"
    fi
    [ "$i" -lt "${BASE_BACKUP_TRIES:-2160}" ] || fail "none after 6 hours: kubectl -n $NS get backup"
    sleep 10
  done
  echo "base backup complete: $(last_backup "$store" "$used")"
  # 3. A WAL file finished after it, and the way from the one to the other without a
  #    gap: looked up in the bucket, because nobody else would notice.
  #    The first base backups after the switch usually fail this: they are made on a
  #    replica and begin at its last checkpoint, which can be from before the
  #    archive's first file (seen on both databases, 2026-12-22). So ask for newer
  #    ones, each after a checkpoint: landing's own are 30 minutes apart.
  for ((round = 1; ; round++)); do
    wal="$(finish_wal_file "$cluster")"
    if ( bucket_pod chain "$used" "$wal" ); then break; fi
    [ "$round" -lt 4 ] || return 1
    sql "$cluster" checkpoint >/dev/null
    asked="$(ask_for_base_backup "$cluster" "$used")"
    echo "asked for a newer base backup ($round of 3): $asked"
    for ((i = 0; ; i++)); do
      case "$(k get "$asked" -o jsonpath='{.status.phase}')" in
        completed) break ;;
        failed) fail "$asked failed: $(k get "$asked" -o jsonpath='{.status.error}')" ;;
      esac
      [ "$i" -lt "${BASE_BACKUP_TRIES:-2160}" ] || fail "$asked is not complete after 6 hours"
      sleep 10
    done
  done
  # 4. What a stop by hand has left behind.
  k delete prometheusrule "wal-archiving-stopped-$cluster" --ignore-not-found >/dev/null
  k annotate cluster.postgresql.cnpg.io "$cluster" cnpg.io/skipEmptyWalArchiveCheck- >/dev/null
  echo "$database can be restored from $used, up to $wal and whatever follows"
}

case "$command" in
  try) bucket_pod try ;;
  chain) bucket_pod chain "$directory" ;;
  status) status ;;
  stop) stop ;;
  verify) verify ;;
esac
