#!/usr/bin/env bash
# A run of the lake's copy by hand (the CronJob lake-copy; docs/runbooks/backup-vaults.md).
#
#   hack/lake-copy.sh run            one run now
#   hack/lake-copy.sh accept <n>     one run that hides <n> files although the job refuses to: only when you know why
#                                    they are gone from the lake. <n> is the number the refused run printed; with any
#                                    other number, or an empty lake, it is refused again
#   add --print to see the Job instead of creating it
#
# Uses the current kubectl context.
set -euo pipefail

usage() { echo "usage: $0 {run | accept <number>} [--print]" >&2; exit 2; }
print="" args=()
for arg in "$@"; do case "$arg" in --print) print=1 ;; *) args+=("$arg") ;; esac; done
accept=""
case "${args[0]:-}:${#args[@]}" in
  run:1) ;;
  accept:2) accept="${args[1]}"; [[ "$accept" =~ ^[0-9]+$ ]] || usage ;;
  *) usage ;;
esac

name="lake-copy-hand-$(date -u +%Y%m%d%H%M%S)"
job="$(kubectl -n datalake-storage create job "$name" --from=cronjob/lake-copy --dry-run=client -o json |
  python3 -c '
import json, sys
job = json.load(sys.stdin)
env = job["spec"]["template"]["spec"]["containers"][0]["env"]
next(e for e in env if e["name"] == "ACCEPT")["value"] = sys.argv[1]
job["spec"]["ttlSecondsAfterFinished"] = 86400
print(json.dumps(job))' "$accept")"
if [ -n "$print" ]; then
  echo "$job"
  exit 0
fi
kubectl -n datalake-storage create -f - <<<"$job"
kubectl -n datalake-storage wait --for=condition=Ready pod -l "job-name=$name" --timeout=600s >/dev/null 2>&1 || true
kubectl -n datalake-storage logs -f "job/$name" -c copy
