#!/usr/bin/env bash
# Files of the lake back from the vault (what each command does: hack/lake_restore.py; docs/runbooks/backup-vaults.md).
#
#   hack/lake-restore.sh list
#   hack/lake-restore.sh table <moment> <namespace.table>
#   hack/lake-restore.sh files <moment>
#   hack/lake-restore.sh dump <moment>
#   add --print to see the manifests instead of applying them
#
# Uses the current kubectl context. The lake is `global.lake` of envs/prod/compute/values.yaml, the vault `lakeCopy.vault`
# of envs/prod/storage/values.yaml, the key `lake-s3` in the `datalake` store (hack/lib/s3-pod.sh).
set -euo pipefail
cd "$(dirname "$0")/.."

usage() { echo "usage: $0 {list | table <moment> <ns.table> | files <moment> | dump <moment>} [--print]" >&2; exit 2; }
print=""
args=()
for arg in "$@"; do case "$arg" in --print) print=1 ;; *) args+=("$arg") ;; esac; done
[ "${#args[@]}" -ge 1 ] || usage
for arg in "${args[@]}"; do [[ "$arg" =~ ^[A-Za-z0-9_.-]+$ ]] || usage; done
case "${args[0]}:${#args[@]}" in list:1 | table:3 | files:2 | dump:2) ;; *) usage ;; esac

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
warehouse="$(setting warehouse 'A-Za-z0-9_-')"
vault="$(yq -r .lakeCopy.vault envs/prod/storage/values.yaml)"
image="$(yq -r .backups.toolsImage envs/prod/storage/values.yaml)"

# shellcheck disable=SC2034 # read by hack/lib/s3-pod.sh
S3_POD_TITLE=lake-restore S3_POD_KEY=lake-s3
# shellcheck source=lib/s3-pod.sh
. hack/lib/s3-pod.sh

s3_pod_files() { echo hack/lake_restore.py hack/s3_keys.py; }

s3_pod_container() {
  cat <<YAML
          image: "$image"
          command: [/venv/bin/python3, /script/lake_restore.py$(printf ', "%s"' "${args[@]}")]
          env:
            - {name: LAKE_ENDPOINT, value: "$endpoint"}
            - {name: LAKE_REGION, value: "$region"}
            - {name: LAKE_BUCKET, value: "$bucket"}
            - {name: VAULT_BUCKET, value: "$vault"}
            - {name: LAKEKEEPER_URI, value: "http://lakekeeper.datalake-storage.svc:8181"}
            - {name: LAKE_WAREHOUSE, value: "$warehouse"}
            - {name: LAKE_KEYS_DIR, value: /keys}
            - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
            - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
          resources:
            requests: {cpu: 100m, memory: 256Mi}
            limits: {memory: 1Gi}
YAML
}

if [ -n "$print" ]; then
  s3_pod_manifests
  exit 0
fi
echo "${args[*]}: from s3://$vault into s3://$bucket, kubectl context $(kubectl config current-context)"
s3_pod_run
