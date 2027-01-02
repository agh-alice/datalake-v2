#!/usr/bin/env bash
# Versioning of the lake's bucket (what each command does: hack/lake_versioning.py; docs/runbooks/lake-versioning.md).
#
#   hack/lake-versioning.sh status
#   hack/lake-versioning.sh on          hidden and replaced versions are then kept 30 days
#   hack/lake-versioning.sh suspend
#   hack/lake-versioning.sh create      a NEW bucket for the lake; refuses one that exists
#   add --print to see the manifests instead of applying them
#
# Uses the current kubectl context. Bucket and endpoint are `global.lake` of envs/prod/compute/values.yaml, the key is
# `lake-s3` in the `datalake` store; how it reaches the pod and is removed again: hack/lib/s3-pod.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

# As long as a catalogue can be taken back (`retention` of the directory in use, envs/prod/storage/values.yaml) and a dropped table
# be brought back (global.lake.softDeleteDays): a catalogue of 20 days ago names files that were removed since.
OLD_VERSION_DAYS=30
usage() { echo "usage: $0 {status|on|suspend|create} [--print]" >&2; exit 2; }
[ "$#" -ge 1 ] || usage
command="$1"; shift
case "$command" in status|on|suspend|create) ;; *) usage ;; esac
print=""
for arg in "$@"; do case "$arg" in --print) print=1 ;; *) usage ;; esac; done

# shellcheck source=lib/lake-settings.sh
. hack/lib/lake-settings.sh
# the image of the backups' sidecar: it has boto3, and hack/db-backups.sh pins the same one (a test compares them)
image="$(yq -r .backups.toolsImage envs/prod/storage/values.yaml)"

# shellcheck disable=SC2034 # read by hack/lib/s3-pod.sh
S3_POD_TITLE=lake-versioning S3_POD_KEY=lake-s3
# shellcheck source=lib/s3-pod.sh
. hack/lib/s3-pod.sh

s3_pod_files() { echo hack/lake_versioning.py hack/s3_keys.py hack/lake-bucket.README.md; }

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
