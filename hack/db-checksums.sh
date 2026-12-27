#!/usr/bin/env bash
# Checksums for a database that has none, in one interruption: docs/runbooks/
# bootstrap-cyfronet.md, 8.11, which says when not to begin and what comes before.
#
#   hack/db-checksums.sh look <database> <primary>      changes nothing: would it begin?
#   hack/db-checksums.sh enable <database> <primary>    e.g. enable landing landing-1
#   hack/db-checksums.sh disable <database> <primary>   the way back, a few seconds
#
# Stops all instances (fence), runs pg_checksums on each, looks, and starts them. What
# waits for a restart (shared_buffers, max_connections) is taken over with it.
# <primary> is the one you have written down BEFORE: after a failover this refuses.
#
# If anything is not as it should be it stops and LEAVES THE DATABASE DOWN, fenced: that
# is the safe state, nothing is written in it. Start it again with the same words: it
# goes on where it was. pg_checksums must never run beside PostgreSQL or twice at once
# (its documentation: "data loss may occur"), and it does not notice by itself.
#
# <database>: landing or catalog. Uses the current kubectl context. With EXPECT_SERVER set
# (https://address:6443) it refuses any other before it asks that one anything.
set -euo pipefail
cd "$(dirname "$0")/.."

VALUES=envs/prod/storage/values.yaml
NS=datalake-storage
DATA=/var/lib/postgresql/data/pgdata
STOP_SECONDS="${STOP_SECONDS:-180}" START_SECONDS="${START_SECONDS:-90}"

usage() { sed -n '5,20s/^# \{0,3\}//p' "$0" >&2; exit 2; }
k() { kubectl -n "$NS" "$@"; }
[ "$#" -eq 3 ] || usage
command="$1" expected="$3"
case "$command" in enable|look) want=1 ;; disable) want=0 ;; *) usage ;; esac
case "$2" in
  landing) cluster="$(yq -r .landingDb.name "$VALUES")" ;;
  catalog) cluster="$(yq -r .lakekeeperDb.name "$VALUES")" ;;
  *) usage ;;
esac

object="cluster.postgresql.cnpg.io/$cluster"
field() { k get "$object" -o jsonpath="$1"; }
in_pod() { local pod="$1"; shift; k exec "$pod" -c postgres -- "$@"; }
sql() { in_pod "$1" psql -XAtqc "$2"; }
fence_is() { field '{.metadata.annotations.cnpg\.io/fencedInstances}'; }
# What is going on in a pod, asked at once: "<postgres runs> <pg_checksums runs> <checksum
# version> <state>", for example "no no 0 shut down". Nothing if the pod gave no answer:
# that must never count as a "no".
# shellcheck disable=SC2016 # expanded in the pod
FACTS='
runs() { if pgrep -x "$1" >/dev/null; then printf "yes "; else printf "no "; fi; }
runs postgres; runs pg_checksums
pg_controldata -D "$1" | sed -n "s/^Data page checksum version: *//p" | tr "\n" " "
pg_controldata -D "$1" | sed -n "s/^Database cluster state: *//p"'
facts() { in_pod "$1" bash -c "$FACTS" _ "$DATA" 2>/dev/null || true; }
show() { echo "  $1: data_checksums $(sql "$1" 'show data_checksums'), shared_buffers $(sql "$1" 'show shared_buffers'), max_connections $(sql "$1" 'show max_connections'), running since $(sql "$1" "select to_char(pg_postmaster_start_time() at time zone 'UTC', 'HH24:MI:SS')")"; }
say() { echo "$(date -u +%H:%M:%S) $*"; }
again="hack/db-checksums.sh $command $2 $expected"
fail() { echo "FAIL: $*" >&2; exit 1; }
fail_down() {
  echo "FAIL: $*" >&2
  local pod
  echo "  runs PostgreSQL? runs pg_checksums? checksum version, state:" >&2
  for pod in $pods; do echo "  $pod: $(facts "$pod" | grep . || echo "no answer")" >&2; done
  cat >&2 <<TEXT
The database is DOWN and fenced, which is safe: nothing is written.
  Go on, when the cause is gone:   $again
  Give up and start it as it is, only if every instance says "no no" and the same version:
    kubectl -n $NS annotate cluster.postgresql.cnpg.io $cluster cnpg.io/fencedInstances-
TEXT
  exit 1
}

# -- before: nothing is changed yet -------------------------------------------

# Which cluster is this? Two can have a Cluster of the same name. First of all, and without
# a question: whoever runs it reads it, or finds it in the log.
server="$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')"
[ -n "$server" ] || fail "the current kubectl context names no server"
[ -z "${EXPECT_SERVER:-}" ] || [ "$server" = "$EXPECT_SERVER" ] || fail "the current kubectl context is $server, not $EXPECT_SERVER. Nothing was asked or done"
say "$command: Cluster $cluster in $NS, primary $expected, on $server"

instances="$(field '{.spec.instances}')" primary="$(field '{.status.currentPrimary}')" fence="$(fence_is)"
pods="$(k get pods -l "cnpg.io/cluster=$cluster,cnpg.io/podRole=instance" --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}')"
[ "$(wc -w <<<"$pods")" = "$instances" ] || fail "$cluster should have $instances instances, running are: ${pods:-none}"
[ "$primary" = "$expected" ] && [ "$(field '{.status.targetPrimary}')" = "$expected" ] ||
  fail "the primary is ${primary:-unknown}, not $expected. A failover? Then look first why, and whether the settings are still those you expect"
case "$fence" in
  ""|"[]")
    [ "$(field '{.status.readyInstances}')" = "$instances" ] || fail "not all $instances instances are ready"
    [ "$(sql "$primary" "select count(*) from pg_stat_replication where state = 'streaming'")" = "$((instances - 1))" ] || fail "not every copy is streaming"
    # Into a variable first: a kubectl that fails ends this here, and does not count as "none".
    pending="$(k get pods -l "cnpg.io/cluster=$cluster" -o jsonpath='{.items[*].status.conditions[?(@.type=="PodResizePending")].message}')"
    [ -z "$pending" ] || fail "a pod still waits for its new memory: $pending"
    backup="$(k get backup.postgresql.cnpg.io -o jsonpath='{range .items[?(@.spec.cluster.name=="'"$cluster"'")]}{.metadata.name} {.status.phase}{"\n"}{end}' | awk 'NF && $2 != "completed" && $2 != "failed" {print $1}')"
    [ -z "$backup" ] || fail "a base backup is running: $backup"
    work="$(kubectl -n datalake-orchestration get workflows.argoproj.io -l 'workflows.argoproj.io/completed!=true' -o name)"
    [ -z "$work" ] || fail "a nightly or other work is running: $work"
    for pod in $pods; do show "$pod"; done
    states="$(for pod in $pods; do sql "$pod" 'show data_checksums'; done | sort -u | tr '\n' ' ')"
    case "$command/$states" in
      "enable/on "|"look/on "|"disable/off ") echo "$cluster has that already on every instance: nothing to do"; exit 0 ;;
      "enable/off "|"look/"*|"disable/on ") ;;
      *) echo "WARNING: the instances differ, data_checksums is: $states. Going on makes them equal" >&2 ;;
    esac
    ;;
  '["*"]') say "$cluster is fenced already: going on" ;;
  *) fail "instances are fenced that this does not know about: $fence" ;;
esac

if [ "$command" = look ]; then echo "it would begin; the primary is $primary"; exit 0; fi

# -- down ---------------------------------------------------------------------

began=$SECONDS
if [ "$fence" != '["*"]' ]; then
  sql "$primary" checkpoint
  # The operator warns about synchronous replication each time, which is not about this.
  k annotate "$object" 'cnpg.io/fencedInstances=["*"]' --overwrite 2>&1 >/dev/null | grep -v '^Warning: This cluster has no synchronous' >&2 || true
  say "fenced: $cluster is going down"
fi
[ "$(fence_is)" = '["*"]' ] || fail "the fence did not arrive: $(fence_is). Nothing else was done"
until=$((SECONDS + STOP_SECONDS))
for pod in $pods; do
  while now="$(facts "$pod")"; [[ "$now" != "no "* ]]; do
    [ "$SECONDS" -lt "$until" ] || fail_down "$pod has not stopped within $STOP_SECONDS seconds, or does not answer"
    sleep 0.5
  done
  [[ "$now" == "no "*" shut down"* ]] || fail_down "$pod was not shut down cleanly"
  # Cutting the connection does not end it in the pod: one may be left from a run before.
  [[ "$now" == "no no "* ]] || fail_down "pg_checksums is still running in $pod. Wait until it has ended"
  say "$pod is down"
  if [[ "$now" == "no no $want "* ]]; then done_already="${done_already:-} $pod"; fi
done

# -- pg_checksums -------------------------------------------------------------

logs="$(mktemp -d)"
trap 'rm -rf "$logs"' EXIT
running=()
for pod in $pods; do
  if [[ " ${done_already:-} " == *" $pod "* ]]; then say "$pod has it already"; continue; fi
  in_pod "$pod" pg_checksums "--$command" -D "$DATA" >"$logs/$pod" 2>&1 &
  running+=("$pod=$!")
done
broken=""
for one in ${running[@]+"${running[@]}"}; do
  pod="${one%=*}"
  if wait "${one#*=}"; then say "$pod: $(grep -E '^(Blocks written|Checksums)' "$logs/$pod" | tr -s ' ' | paste -sd ' ' -)"
  else broken="$broken $pod"; sed "s/^/  $pod: /" "$logs/$pod" >&2; fi
done
[ -z "$broken" ] || fail_down "pg_checksums did not finish on:$broken"

# -- the last look before it starts -------------------------------------------

gone="THE FENCE IS GONE: somebody or something has lifted it, and PostgreSQL has run beside
  pg_checksums. IT MAY BE RUNNING NOW, on volumes that nobody should trust. What to do:
  docs/runbooks/bootstrap-cyfronet.md, 8.11, \"If the fence disappears\". Do not start this again before"
[ "$(fence_is)" = '["*"]' ] || fail "$gone"
for pod in $pods; do
  now="$(facts "$pod")"
  [[ "$now" != "yes "* ]] || fail "$gone"
  [[ "$now" == "no no $want shut down"* ]] || fail_down "$pod is not as it should be before the start"
done

# -- up -----------------------------------------------------------------------

k annotate "$object" cnpg.io/fencedInstances- 2>&1 >/dev/null | grep -v '^Warning: This cluster has no synchronous' >&2 || true
say "the fence is lifted"
until=$((SECONDS + START_SECONDS))
# Not the phase: it says "Cluster in healthy state" all the time, also with nothing running.
answer() { local pod; for pod in $pods; do [ "$(sql "$pod" 'select 1' 2>/dev/null)" = 1 ] || return 1; done; }
while ! answer || [ "$(field '{.status.readyInstances}')" != "$instances" ]; do
  [ "$SECONDS" -lt "$until" ] || fail "after $START_SECONDS seconds $(field '{.status.readyInstances}') of $instances instances are ready.
  NOTHING WILL HAPPEN BY ITSELF, whatever the phase says. Why it does not start:
    kubectl -n $NS logs <pod> -c postgres --tail=50
  Remove the cause, then delete that pod. The primary's pod: a copy takes over (runbook 8.11)"
  sleep 1
done
say "all $instances instances are ready, $((SECONDS - began)) seconds after the start of this run"
bad=""
for pod in $pods; do
  show "$pod"
  sums="$(sql "$pod" 'show data_checksums')" buffers="$(sql "$pod" 'show shared_buffers')" connections="$(sql "$pod" 'show max_connections')"
  [ "$sums" = "$([ "$want" = 1 ] && echo on || echo off)" ] || bad="$bad $pod(data_checksums)"
  wanted="$(field '{.spec.postgresql.parameters.max_connections}')"
  [ -z "$wanted" ] || [ "$connections" = "$wanted" ] || bad="$bad $pod(max_connections)"
  wanted="$(field '{.spec.postgresql.parameters.shared_buffers}')"
  [ -z "$wanted" ] || [ "$buffers" = "$wanted" ] || bad="$bad $pod(shared_buffers)"
done
[ -z "$bad" ] || fail "running, but not as the Cluster says:$bad"
echo "  streaming copies: $(sql "$primary" "select count(*) from pg_stat_replication where state = 'streaming'") of $((instances - 1))"
[ "$command" = disable ] || echo "Next: a new base backup, runbook 8.11. Restores from older ones have no checksums"
