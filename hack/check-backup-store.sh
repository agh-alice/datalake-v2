#!/usr/bin/env bash
# Are the database backups possible, and do they happen?
#
#   hack/check-backup-store.sh               BEFORE `backups.enabled`: write, read and
#                                            delete in the bucket, with the plugin's own
#                                            image and key. Touches no database.
#   hack/check-backup-store.sh --archiving   AFTER it: both databases finish a WAL file,
#                                            and that very file has to arrive in S3.
#   add --print to the first one to see the manifests instead of applying them
#
# Uses the current kubectl context; the settings are `backups` in
# envs/prod/storage/values.yaml, the key is `db-backup-s3` in the `datalake` store.
set -euo pipefail
cd "$(dirname "$0")/.."

# ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar:v0.16.0, the index digest from the
# registry's manifest endpoint, 2026-12-22. Keep it at the version the platform runs:
# another Barman or botocore could behave differently.
SIDECAR="ghcr.io/cloudnative-pg/plugin-barman-cloud-sidecar@sha256:c669259e20ed1e11fad821f735c396c19d929985aa05b9544b13ecc8b5a386d0"

usage() { echo "usage: $0 [--print | --archiving]" >&2; exit 2; }
[ "$#" -le 1 ] || usage
case "${1:-}" in ""|--print|--archiving) ;; *) usage ;; esac

if [ "${1:-}" = --archiving ]; then
  # shellcheck source=lib/wal-archiving.sh
  . hack/lib/wal-archiving.sh
  for cluster in $(wal_clusters); do prove_wal_archiving "$cluster"; done
  exit 0
fi

setting() { # setting <name> <allowed characters>
  local value
  value="$(yq -r ".backups.$1" envs/prod/storage/values.yaml)"
  [[ "$value" != null && "$value" =~ ^[$2]+$ ]] || { echo "FAIL: backups.$1 in envs/prod/storage/values.yaml is unset or strange: '$value'" >&2; exit 1; }
  printf '%s' "$value"
}
endpoint="$(setting endpoint 'a-z0-9:/.-')"
region="$(setting region 'a-z0-9-')"
bucket="$(setting bucket 'a-z0-9.-')"

# shellcheck disable=SC2034 # read by hack/lib/s3-pod.sh
S3_POD_TITLE=check-backup-store S3_POD_KEY=db-backup-s3
# shellcheck source=lib/s3-pod.sh
. hack/lib/s3-pod.sh

s3_pod_script() { cat hack/check_backup_store.py; }

s3_pod_container() {
  cat <<YAML
      image: "$SIDECAR"
      command: [/venv/bin/python3, /script/run.py]
      env:
        - {name: BACKUP_ENDPOINT, value: "$endpoint"}
        - {name: BACKUP_BUCKET, value: "$bucket"}
        - {name: BACKUP_KEYS_DIR, value: /keys}
        # The same three as in templates/db-backups.yaml.
        - {name: AWS_DEFAULT_REGION, value: "$region"}
        - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
        - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
      resources:
        requests: {cpu: 100m, memory: 256Mi}
        limits: {memory: 1Gi}
YAML
}

if [ "${1:-}" = --print ]; then
  s3_pod_manifests
  exit 0
fi
echo "trying s3://$bucket at $endpoint"
s3_pod_run
