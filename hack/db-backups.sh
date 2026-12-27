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
#                                             the disk is filling. Restarts nothing. The
#                                             CronJob wal-guard does the same by itself.
#   hack/db-backups.sh unblock <database>     the volume IS full and PostgreSQL has stopped:
#                                             gets it going again, nothing written is lost
#                                             (docs/runbooks/volume-full.md)
#   hack/db-backups.sh start <database> [<new directory>]
#                                             after a stop, when S3 takes files again:
#                                             writes the new directory into values.yaml.
#                                             Merge that, then `verify`.
#   hack/db-backups.sh old-wal <directory> [--delete]
#                                             WAL that no base backup needs any more but
#                                             Barman leaves there after a failover
#   hack/db-backups.sh chain [<directory>]    what is in the bucket, and up to where each
#                                             base backup can be restored
#   hack/db-backups.sh originals <directory> <new-directory>
#                                             a vault whose current files cannot be used: every
#                                             file as Barman left it, into a new directory
#                                             of `backups.bucket` (docs/runbooks/
#                                             backup-vaults.md)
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

usage() { sed -n '5,34s/^# \{0,3\}//p' "$0" >&2; exit 2; }
fail() { echo "FAIL: $*" >&2; exit 1; }
k() { kubectl -n "$NS" "$@"; }

command="${1:-}" database="" cluster="" directory="" why="" print="" delete="" into=""
case "$command" in
  try) [ "$#" -le 2 ] || usage; [ "${2:-}" = "" ] || [ "$2" = --print ] || usage; print="${2:-}" ;;
  status) [ "$#" -eq 1 ] || usage ;;
  chain) [ "$#" -le 3 ] || usage; for a in "${@:2}"; do if [ "$a" = --print ]; then print=1; else directory="$a"; fi; done ;;
  verify|unblock) [ "$#" -eq 2 ] || usage; database="$2" ;;
  stop) [ "$#" -eq 3 ] && [ -n "$3" ] || usage; database="$2" why="$3" ;;
  start) [ "$#" -eq 2 ] || [ "$#" -eq 3 ] || usage; database="$2" directory="${3:-}" ;;
  old-wal) [ "$#" -ge 2 ] && [ "$#" -le 3 ] || usage; [ "${3:-}" = "" ] || [ "$3" = --delete ] || usage; directory="$2" delete="${3:-}" ;;
  originals) [ "$#" -ge 3 ] && [ "$#" -le 4 ] || usage; [ "${4:-}" = "" ] || [ "$4" = --print ] || usage; directory="$2" into="$3" print="${4:-}" ;;
  *) usage ;;
esac
case "$database" in ""|landing|catalog) ;; *) usage ;; esac

cluster_of() { case "$1" in landing) yq -r .landingDb.name "$VALUES" ;; catalog) yq -r .lakekeeperDb.name "$VALUES" ;; esac; }
case "$command" in verify|stop|start|unblock) [ -n "$database" ] || usage ;; esac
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
# What the stop has noted on the alert it switched on (templates/wal-guard.yaml).
note() { k get prometheusrule "wal-archiving-stopped-$1" -o jsonpath="{.metadata.annotations.$2}" 2>/dev/null || true; }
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
      echo "  STOPPED $(note "$cluster" stopped-at): its WAL is thrown away, $used is good until $(note "$cluster" good-until). When S3 is back: hack/db-backups.sh start $db"
    else
      echo "  archives to directory $used; last base backup there: $(last_backup "$store" "$used" | grep . || echo "NONE YET")"
    fi
    echo "  WAL files waiting: $(waiting_files "$cluster")"
    k exec "$(primary_of "$cluster")" -c postgres -- df -h /var/lib/postgresql/data | tail -1 | awk '{print "  disk: " $3 " used, " $4 " free, " $5}'
  done
}

# -- stop ---------------------------------------------------------------------

stop() {
  local store used at now i left alert="wal-archiving-stopped-$cluster"
  store="$(parameter "$cluster" barmanObjectName)" used="$(parameter "$cluster" serverName)"
  [ -n "$store" ] || fail "$cluster has no backups to stop"
  if [[ "$store" == backup-off-* ]]; then echo "$cluster is off already, in Git too"; return 0; fi
  # Up to when the directory is good: the last file that arrived, not now. The files
  # that are waiting will be thrown away too. Kept in the alert for a second run on the
  # same directory.
  at="" now="$(date -u +%Y-%m-%dT%H:%MZ)"
  [ "$(note "$cluster" directory)" != "$used" ] || at="$(note "$cluster" good-until)"
  at="${at:-$(sql "$cluster" "select to_char(coalesce(last_archived_time, now()) at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI\"Z\"') from pg_stat_archiver" || true)}"
  # Nothing before the stop itself may keep it from happening: the disk is filling.
  at="${at:-unknown}"

  # 1. An alert for as long as this lasts, first of all: from here on the database
  #    looks healthy to everybody else. The object is there, empty, and Argo CD leaves
  #    alone what is put in; `verify` empties it. The same as in files/wal_guard.py.
  k patch prometheusrule "$alert" --type=merge -p "$(cat <<YAML
metadata:
  annotations: {directory: "$used", good-until: "$at", stopped-at: "$now", why: "${why//[\"\\]/ }"}
spec:
  groups:
    - name: $alert
      rules:
        - alert: WALArchivingStopped
          expr: vector(1)
          labels: {severity: critical, cluster: $cluster, namespace: $NS, stopped: by-hand}
          annotations:
            summary: Archiving of $cluster was stopped at $now; there is no backup since
            description: >-
              Stopped by hand. Its WAL is thrown away and the database goes on. Nothing
              written since $at can be restored. When S3 takes files again:
              hack/db-backups.sh start $database. This alert ends when a new base backup is proven.
            runbook_url: docs/runbooks/volume-full.md
YAML
)" >/dev/null || echo "WARNING: no alert says that the backups are off. Tell the others yourself" >&2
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
  if ! sql "$cluster" "select 1" >/dev/null 2>&1; then
    is_stopped "$store" || fail "the stop is gone again, somebody or something has undone it"
    echo "stopped, but PostgreSQL is not running. If its volume is full: hack/db-backups.sh unblock $database"
    return 0
  fi
  echo "stopped; $used is good until $at. Waiting for PostgreSQL to notice, which can take minutes"
  for ((i = 0; i < 120; i++)); do
    left="$(waiting_files "$cluster" || true)"
    [ "$left" != 0 ] || break
    sleep 5
  done
  is_stopped "$store" || fail "the stop is gone again, somebody or something has undone it. Look at the disk, and start this again"
  [ "$left" = 0 ] || fail "${left:-unknown how many} WAL files are still waiting after 10 minutes: kubectl -n $NS logs $(primary_of "$cluster") -c plugin-barman-cloud --tail=50"
  # Files that are done with go at the next checkpoint.
  sql "$cluster" checkpoint >/dev/null
  status_disk="$(k exec "$(primary_of "$cluster")" -c postgres -- df -h /var/lib/postgresql/data | tail -1 | awk '{print $4 " free, " $5 " used"}')"
  echo "no WAL file is waiting any more; disk: $status_disk"
  k get backup.postgresql.cnpg.io -o jsonpath='{range .items[?(@.spec.cluster.name=="'"$cluster"'")]}{.metadata.name} {.status.phase}{"\n"}{end}' |
    awk '$2 != "completed" && $2 != "failed" && NF {print "a base backup is running and will be worthless, whatever it says: " $1}'
  echo "Nothing has to go into Git now. When S3 takes files again: hack/db-backups.sh start $database"
}

# -- unblock ------------------------------------------------------------------

# In the pod of the fenced instance, PostgreSQL down. Make a tenth of the volume free, which
# is enough to start; PostgreSQL then archives the rest itself (0.4 s a file, so 5,000
# files would be 40 minutes of standstill). "archive": the oldest waiting files go through
# the operator's own archiver to S3. "discard", after a stop: all are marked as archived,
# as the archiver would now do without looking at them.
# Then remove what is older than the last checkpoint, every replica AND the first file that
# still waits. Never one that waits: the archiver fails on a marker without its file for
# good (seen 2026-12-24). Safe to start again at any point.
# shellcheck disable=SC2016 # expanded in the pod
UNBLOCK='
set -euo pipefail
cd "$PGDATA"
mode="$1"; shift
if pgrep -x postgres >/dev/null; then echo "PostgreSQL is running here"; exit 1; fi
archive="$(sed -n "s/^archive_command = .\(.*\) %p.$/\1/p" custom.conf)"
[ -n "$archive" ] || { echo "no archive_command in custom.conf"; exit 1; }
enough=$(($(df -B16M --output=size . | tail -1) / 10)); [ "$enough" -ge 8 ] || enough=8
waiting() { find pg_wal/archive_status -name "*.ready" -printf "%f\n" | sort; }
list="$(waiting)" n=0
echo "$(wc -w <<<"$list") files are waiting"
for marker in $list; do
  file="${marker%.ready}"
  if [ "$mode" = archive ]; then
    [ "$n" -lt "$enough" ] || break
    $archive "pg_wal/$file" >/dev/null 2>&1 || { echo "REFUSED: $file, after $n files"; exit 3; }
  fi
  mv "pg_wal/archive_status/$marker" "pg_wal/archive_status/$file.done"
  n=$((n + 1)); [ $((n % 100)) -ne 0 ] || echo "$n done"
done
keep="$(pg_controldata -D . | sed -n "s/^Latest checkpoint.s REDO WAL file: *//p")"
[[ "$keep" =~ ^[0-9A-F]{24}$ ]] || { echo "pg_controldata names no file: $keep"; exit 1; }
for lsn in "$@"; do
  file="$(printf "%s%08X%08X" "${keep:0:8}" "0x${lsn%/*}" "$((0x${lsn#*/} >> 24))")"
  [[ "$file" > "$keep" ]] || keep="$file"
done
first="$(waiting | grep -m 1 -oE "^[0-9A-F]{24}" || true)"
[ -z "$first" ] || [[ "$first" > "$keep" ]] || keep="$first"
echo "$n files dealt with ($mode), $(waiting | wc -l) still wait; removing what is older than $keep"
pg_archivecleanup pg_wal "$keep"
df -h . | tail -1 | awk "{print \"disk: \" \$4 \" free, \" \$5 \" used\"}"
'

fence() { # fence <annotation>; without the operator's warning about synchronous replication, which is not about this
  k annotate cluster.postgresql.cnpg.io "$cluster" "$1" --overwrite 2>&1 >/dev/null | grep -v '^Warning: This cluster has no synchronous' >&2 || true
}

unblock() {
  local pod fenced phase store other lsn i mode=archive code=0 positions=()
  pod="$(primary_of "$cluster")" store="$(parameter "$cluster" barmanObjectName)"
  fenced="$(k get cluster.postgresql.cnpg.io "$cluster" -o jsonpath='{.metadata.annotations.cnpg\.io/fencedInstances}')"
  phase="$(k get cluster.postgresql.cnpg.io "$cluster" -o jsonpath='{.status.phase}')"
  case "$fenced" in
    "[\"$pod\"]") echo "$pod is fenced already: going on" ;;
    ""|"[]") [ "$phase" = "Not enough disk space" ] || fail "$cluster has not stopped on a full volume, it says: $phase" ;;
    *) fail "instances are fenced that this does not know about: $fenced" ;;
  esac
  if is_stopped "$store"; then mode=discard; echo "archiving is stopped: the waiting files will be THROWN AWAY"
  else echo "archiving is on: the waiting files go to S3, and nothing is lost"; fi
  # How far the replicas are: what they have not fetched yet has to stay.
  for other in $(k get pods -l "cnpg.io/cluster=$cluster,cnpg.io/podRole=instance" -o jsonpath='{.items[*].metadata.name}'); do
    [ "$other" != "$pod" ] || continue
    lsn="$(k exec "$other" -c postgres -- psql -XAtqc 'select pg_last_wal_receive_lsn()' 2>/dev/null || true)"
    if [[ "$lsn" =~ ^[0-9A-F]+/[0-9A-F]+$ ]]; then positions+=("$lsn")
    else echo "WARNING: $other does not answer; it may have to be made anew afterwards: docs/runbooks/landing-replica-lost.md"; fi
  done
  # A fenced instance keeps its pod and its volume, with PostgreSQL down.
  fence "cnpg.io/fencedInstances=[\"$pod\"]"
  echo "$pod is fenced; waiting for its container, which Kubernetes may restart only after 5 minutes"
  for ((i = 0; ; i++)); do
    # shellcheck disable=SC2016
    if k exec "$pod" -c postgres -- bash -c '! pgrep -x postgres >/dev/null' 2>/dev/null; then break; fi
    [ "$i" -lt 120 ] || fail "no shell in $pod after 10 minutes. It stays fenced; start this again"
    sleep 5
  done
  k exec "$pod" -c postgres -- bash -c "$UNBLOCK" unblock "$mode" "${positions[@]}" || code=$?
  [ "$code" -ne 3 ] || fail "S3 does not take the files. Nothing was deleted, and $pod stays fenced. Why:
  kubectl -n $NS logs $pod -c plugin-barman-cloud --tail=20
Repair S3, or give the backups up with
  hack/db-backups.sh stop $database \"why\"
and start this again"
  [ "$code" -eq 0 ] || fail "nothing was finished (exit $code); $pod stays fenced. It is safe to start this again"
  fence cnpg.io/fencedInstances-
  for ((i = 0; i < 60; i++)); do
    [ "$(k get cluster.postgresql.cnpg.io "$cluster" -o jsonpath='{.status.phase}')" != "Cluster in healthy state" ] || break
    sleep 5
  done
  [ "$i" -lt 60 ] || fail "$cluster is not healthy after 5 minutes: kubectl -n $NS get cluster.postgresql.cnpg.io $cluster"
  echo "$cluster is running again. Next:"
  if is_stopped "$store"; then echo "  when S3 takes files again: hack/db-backups.sh start $database"
  else echo "  hack/db-backups.sh status             until no WAL file is waiting any more (2 a second), then
  hack/db-backups.sh verify $database   proves that the backups have no gap"; fi
}

# -- start --------------------------------------------------------------------

start() {
  local store used until reason new
  store="$(parameter "$cluster" barmanObjectName)" used="$(parameter "$cluster" serverName)"
  is_stopped "$store" || fail "$cluster is not stopped: it uses $store. To see what it does: hack/db-backups.sh status"
  until="$(note "$cluster" good-until)" reason="$(note "$cluster" why)"
  # Before anything is changed: does S3 really take files, with the key of the backups?
  local where
  where="$(bucket_of_database "$database")"
  ( bucket_pod try "" "" "$where" ) ||
    fail "S3 does not take files yet. The stop stays, and the database goes on"
  new="$(python3 hack/next_directory.py "$database" "$used" "${until:-unknown}" "${reason:-S3 refused writes}" "$directory")"
  cat <<TEXT
$VALUES now closes $used and gives $database the directory $new. Next:
  git diff; make lint; a pull request; merge
  hack/db-backups.sh verify $database     waits for Argo CD, makes the base backup, proves the chain, ends the alert
TEXT
}

# -- pods that look into the bucket -------------------------------------------

endpoint="" region="" bucket=""
# Each database has its bucket (backups.<database>.bucket, or backups.bucket), and a closed directory the one it was
# written to (its entry's `bucket`, or backups.bucket).
bucket_of_database() { # bucket_of_database <landing|catalog>
  local own
  own="$(yq -r ".backups.$1.bucket // \"\"" "$VALUES")"
  if [ -n "$own" ]; then printf '%s' "$own"; else setting bucket 'a-z0-9.-'; fi
}
bucket_of_directory() { # bucket_of_directory <directory>
  local database noted
  [[ "$1" =~ ^[a-z0-9-]+$ ]] || fail "no directory: $1"
  for database in landing catalog; do
    [ "$(yq -r ".backups.$database.directory" "$VALUES")" != "$1" ] || { bucket_of_database "$database"; return; }
    noted="$(yq -r "(.backups.$database.closed // [])[] | select(.directory == \"$1\") | .bucket // \"\"" "$VALUES")"
    [ -z "$noted" ] || { printf '%s' "$noted"; return; }
  done
  setting bucket 'a-z0-9.-'
}
bucket_pod() { # bucket_pod {try|chain|old-wal|originals} [<directory> [<WAL file it has to reach> [<bucket>]]]
  endpoint="$(setting endpoint 'a-z0-9:/.-')" region="$(setting region 'a-z0-9-')"
  if [ -n "${4:-}" ]; then bucket="$4"
  elif [ -n "${2:-}" ]; then bucket="$(bucket_of_directory "$2")"
  else bucket="$(setting bucket 'a-z0-9.-')"; fi
  [[ "$bucket" =~ ^[a-z0-9.-]+$ ]] || fail "no bucket for ${2:-the backups}"
  target="$(setting bucket 'a-z0-9.-')"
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
            - {name: DELETE, value: "$delete"}
            - {name: TARGET_BUCKET, value: "$target"}
            - {name: INTO, value: "$into"}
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
  ! is_stopped "$store" || fail "$used was stopped. It has a gap now and must not be used again: hack/db-backups.sh start $database gives a new directory"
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
  # 4. What a stop has left behind.
  k patch prometheusrule "wal-archiving-stopped-$cluster" --type=merge \
    -p '{"metadata":{"annotations":{"directory":null,"good-until":null,"stopped-at":null,"why":null}},"spec":{"groups":null}}' >/dev/null
  k annotate cluster.postgresql.cnpg.io "$cluster" cnpg.io/skipEmptyWalArchiveCheck- >/dev/null
  echo "$database can be restored from $used, up to $wal and whatever follows"
}

case "$command" in
  try) # every bucket a database writes to, each once
    first="$(bucket_of_database landing)" second="$(bucket_of_database catalog)"
    ( bucket_pod try "" "" "$first" )
    [ "$second" = "$first" ] || ( bucket_pod try "" "" "$second" ) ;;
  chain)
    if [ -n "$directory" ]; then bucket_pod chain "$directory"
    else
      ( bucket_pod chain ) # everything in backups.bucket
      for database in landing catalog; do # and what a database writes to a bucket of its own
        used="$(yq -r ".backups.$database.directory" "$VALUES")"
        if [ -n "$used" ] && [ "$(bucket_of_directory "$used")" != "$(setting bucket 'a-z0-9.-')" ]; then
          ( bucket_pod chain "$used" )
        fi
      done
    fi ;;
  status) status ;;
  stop) stop ;;
  start) start ;;
  unblock) unblock ;;
  old-wal) bucket_pod old-wal "$directory" ;;
  originals)
    [[ "$into" =~ ^[a-z0-9-]+$ ]] || fail "no directory: $into"
    # Read first, look second. Piped into `grep -q` under pipefail, yq can die of a broken pipe after grep has found the
    # name, and the check then passes; a yq that fails must not pass it either.
    taken="$(yq -r '.backups.landing.directory, .backups.catalog.directory, ((.backups.landing.closed // [])[] | .directory), ((.backups.catalog.closed // [])[] | .directory)' "$VALUES")" || fail "cannot read $VALUES"
    ! grep -qx -- "$into" <<<"$taken" || fail "$into is a directory a database has or had: take a new name"
    # Every file of every base backup and the change log is copied: hundreds of GB take longer than the usual 15 minutes.
    S3_POD_DEADLINE=43200
    bucket_pod originals "$directory" ;;
  verify) verify ;;
esac
