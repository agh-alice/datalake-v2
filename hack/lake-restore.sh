#!/usr/bin/env bash
# Files of the lake that were deleted or written over, and a table at an earlier moment: runs hack/lake_restore.py (what
# each command does is described there) in a pod. What to do when: docs/runbooks/lake-versioning.md.
#
#   hack/lake-restore.sh look                                     when was something deleted or written over?
#   hack/lake-restore.sh look 2027-01-03T11:00                    what would come back. Changes nothing
#   hack/lake-restore.sh files 2027-01-03T11:00                   undo it, in the whole lake
#   hack/lake-restore.sh files 2027-01-03T11:00 --written-over    ... also where files were written over: read the runbook first
#   hack/lake-restore.sh table alice.job_info 2027-01-03T11:00    one table as it was then
#   add --print to see the manifests instead of applying them
#
# Times are UTC. Uses the current kubectl context, and the lake that this checkout names (hack/lib/lake-settings.sh).
set -euo pipefail
cd "$(dirname "$0")/.."

usage() { sed -n '5,10p' "$0" | cut -c3- >&2; exit 2; }
words=() print=""
for arg in "$@"; do
  case "$arg" in
    --print) print=1 ;;
    *) [[ "$arg" =~ ^[A-Za-z0-9_.:-]+$ ]] || usage; words+=("$arg") ;; # they go into a manifest
  esac
done
[[ "${words[1]:-}" != -* ]] || usage
case "${words[0]:-}/${#words[@]}" in
  look/1|look/2|files/2|table/3) ;;
  files/3) [ "${words[2]}" = --written-over ] || usage ;;
  *) usage ;;
esac

# shellcheck source=lib/lake-settings.sh
. hack/lib/lake-settings.sh
# the image of the backups' sidecar: it has boto3, and hack/db-backups.sh pins the same one (a test compares them)
image="$(yq -r .backups.toolsImage envs/prod/storage/values.yaml)"

# shellcheck disable=SC2034 # read by hack/lib/s3-pod.sh
S3_POD_TITLE=lake-restore S3_POD_KEY=lake-s3
# shellcheck source=lib/s3-pod.sh
. hack/lib/s3-pod.sh

s3_pod_files() { echo hack/lake_restore.py hack/lake_warehouse.py hack/s3_keys.py; }

s3_pod_container() {
  cat <<YAML
          image: "$image"
          command: [/venv/bin/python3, /script/lake_restore.py$(printf ', "%s"' "${words[@]}")]
          env:
            - {name: LAKEKEEPER_URI, value: "http://lakekeeper.datalake-storage.svc:8181"}
            - {name: LAKE_ENDPOINT, value: "$endpoint"}
            - {name: LAKE_REGION, value: "$region"}
            - {name: LAKE_BUCKET, value: "$bucket"}
            - {name: LAKE_KEY_PREFIX, value: "$key_prefix"}
            - {name: LAKE_WAREHOUSE, value: "$warehouse"}
            - {name: LAKE_SOFT_DELETE_DAYS, value: "$soft_delete_days"}
            - {name: LAKE_KEYS_DIR, value: /keys}
            - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
            - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
          resources:
            requests: {cpu: 250m, memory: 256Mi}
            limits: {memory: 1Gi}
YAML
}

if [ -n "$print" ]; then
  s3_pod_manifests
  exit 0
fi
echo "${words[*]}: s3://$bucket/$key_prefix at $endpoint, kubectl context $(kubectl config current-context)"
if [ "${words[0]}" != look ]; then
  # shellcheck source=lib/ingest-env.sh
  . hack/lib/ingest-env.sh
  running="$(ingest_running)"
  [ -z "$running" ] || { echo "$running"; echo "FAIL: this is writing into the lake now. Let it end, or stop it, then again. Nothing was done." >&2; exit 1; }
fi
s3_pod_run
