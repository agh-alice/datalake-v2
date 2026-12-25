#!/usr/bin/env bash
# Versioning of the lake's bucket (what each command does: hack/lake_versioning.py; docs/runbooks/lake-versioning.md).
#
#   hack/lake-versioning.sh status
#   hack/lake-versioning.sh on          hidden and replaced versions are then kept 14 days
#   hack/lake-versioning.sh suspend
#   add --print to see the manifests instead of applying them
#
# Uses the current kubectl context. Bucket and endpoint are `global.lake` of envs/prod/compute/values.yaml, the key is
# `lake-s3` in the `datalake` store; how it reaches the pod and is removed again: hack/lib/s3-pod.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

OLD_VERSION_DAYS=14
usage() { echo "usage: $0 {status|on|suspend} [--print]" >&2; exit 2; }
[ "$#" -ge 1 ] || usage
command="$1"; shift
case "$command" in status|on|suspend) ;; *) usage ;; esac
print=""
for arg in "$@"; do case "$arg" in --print) print=1 ;; *) usage ;; esac; done

setting() { # setting <name> <allowed characters>
  local value
  value="$(yq -r ".global.lake.$1" envs/prod/compute/values.yaml)"
  case "$value" in ""|null) echo "FAIL: global.lake.$1 is not set in envs/prod/compute/values.yaml" >&2; exit 1 ;; esac
  [[ "$value" =~ ^[$2]+$ ]] || { echo "FAIL: global.lake.$1 has unexpected characters: $value" >&2; exit 1; }
  printf '%s' "$value"
}
endpoint="$(setting endpoint 'a-z0-9:/.-')"
region="$(setting region 'a-z0-9-')"
bucket="$(setting bucket 'a-z0-9.-')"
# the image of the backups' sidecar: it has boto3, and hack/db-backups.sh pins the same one (a test compares them)
image="$(yq -r .backups.toolsImage envs/prod/storage/values.yaml)"

# shellcheck disable=SC2034 # read by hack/lib/s3-pod.sh
S3_POD_TITLE=lake-versioning S3_POD_KEY=lake-s3
# shellcheck source=lib/s3-pod.sh
. hack/lib/s3-pod.sh

s3_pod_files() { echo hack/lake_versioning.py hack/s3_keys.py; }

s3_pod_container() {
  cat <<YAML
          image: "$image"
          command: [/venv/bin/python3, /script/lake_versioning.py, "$command"]
          env:
            - {name: LAKE_ENDPOINT, value: "$endpoint"}
            - {name: LAKE_REGION, value: "$region"}
            - {name: LAKE_BUCKET, value: "$bucket"}
            - {name: LAKE_KEYS_DIR, value: /keys}
            - {name: OLD_VERSION_DAYS, value: "$OLD_VERSION_DAYS"}
            - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
            - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
          resources:
            requests: {cpu: 100m, memory: 128Mi}
            limits: {memory: 512Mi}
YAML
}

if [ -n "$print" ]; then
  s3_pod_manifests
  exit 0
fi
echo "$command: s3://$bucket at $endpoint, kubectl context $(kubectl config current-context)"
s3_pod_run
