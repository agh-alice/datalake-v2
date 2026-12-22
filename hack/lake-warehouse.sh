#!/usr/bin/env bash
# Create, check or re-key the production warehouse in Lakekeeper: runs
# hack/lake_warehouse.py (what each command does is described there) in a pod.
#
#   hack/lake-warehouse.sh ensure            create the warehouse, or bring its settings to Git's
#   hack/lake-warehouse.sh verify            write and read a test table as the ingest would
#   hack/lake-warehouse.sh verify --trino    ... and read it through Trino's `lake` catalog
#   hack/lake-warehouse.sh rotate-keys       give Lakekeeper the key that is in the store now
#   hack/lake-warehouse.sh undrop            bring back dropped tables and views (kept 30 days)
#   add --print to see the manifests instead of applying them
#
# Uses the current kubectl context. The settings are `global.lake` in
# envs/prod/compute/values.yaml, the same that configure Trino; the key is `lake-s3`
# in the `datalake` store. How the key gets to the pod and how it is removed again:
# hack/lib/s3-pod.sh. The image is the ingest's: it is pinned here already, and its
# S3 client is the one that will write the lake.
#
# For kind's MinIO see hack/lakekeeper-warehouse.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

usage() { echo "usage: $0 {ensure|verify [--trino]|rotate-keys|undrop} [--print]" >&2; exit 2; }
[ "$#" -ge 1 ] || usage
command="$1"; shift
case "$command" in ensure|verify|rotate-keys|undrop) ;; *) usage ;; esac
trino="" print=""
for arg in "$@"; do
  case "$arg" in
    --trino) [ "$command" = verify ] || usage; trino=1 ;;
    --print) print=1 ;;
    *) usage ;;
  esac
done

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
key_prefix="$(setting keyPrefix 'A-Za-z0-9/_-')"
warehouse="$(setting warehouse 'A-Za-z0-9_-')"
read_only="$(setting readOnlyKey 'a-z')"
legacy_md5="$(setting legacyMd5 'a-z')"
soft_delete_days="$(setting softDeleteDays '0-9')"
image="$(yq -r .images.ingest envs/prod/orchestration/values.yaml)"
trino_uri="${trino:+http://trino.datalake-compute.svc:8080}"

# shellcheck disable=SC2034 # read by hack/lib/s3-pod.sh
S3_POD_TITLE=lake-warehouse S3_POD_KEY=lake-s3
# shellcheck source=lib/s3-pod.sh
. hack/lib/s3-pod.sh

s3_pod_files() { echo hack/lake_warehouse.py hack/s3_keys.py; }

s3_pod_container() {
  cat <<YAML
          image: "$image"
          command: [python3, /script/lake_warehouse.py, $command]
          env:
            - {name: LAKEKEEPER_URI, value: "http://lakekeeper.datalake-storage.svc:8181"}
            - {name: LAKE_ENDPOINT, value: "$endpoint"}
            - {name: LAKE_REGION, value: "$region"}
            - {name: LAKE_BUCKET, value: "$bucket"}
            - {name: LAKE_KEY_PREFIX, value: "$key_prefix"}
            - {name: LAKE_WAREHOUSE, value: "$warehouse"}
            - {name: LAKE_LEGACY_MD5, value: "$legacy_md5"}
            - {name: LAKE_SOFT_DELETE_DAYS, value: "$soft_delete_days"}
            - {name: LAKE_KEYS_DIR, value: /keys}
            - {name: TRINO_URI, value: "$trino_uri"}
            - {name: TRINO_READ_ONLY, value: "$read_only"}
            # The same guard the ingest has against S3 servers that reject
            # botocore's newer checksum headers.
            - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
            - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
          resources:
            requests: {cpu: 250m, memory: 512Mi}
            limits: {memory: 1Gi}
YAML
}

if [ -n "$print" ]; then
  s3_pod_manifests
  exit 0
fi
echo "$command: s3://$bucket/$key_prefix at $endpoint, kubectl context $(kubectl config current-context)"
s3_pod_run
