#!/usr/bin/env bash
# Create, check or re-key the production warehouse in Lakekeeper: runs
# hack/lake_warehouse.py (what each command does is described there) in a pod.
#
#   hack/lake-warehouse.sh ensure            create the warehouse if it is not there
#   hack/lake-warehouse.sh verify            write and read a test table as the ingest would
#   hack/lake-warehouse.sh verify --trino    ... and read it through Trino's `lake` catalog
#   hack/lake-warehouse.sh rotate-keys       give Lakekeeper the key that is in the store now
#   add --print to see the manifests instead of applying them
#
# Uses the current kubectl context. The settings are `global.lake` in
# envs/prod/compute/values.yaml, the same that configure Trino. The key is
# `lake-s3` in the `datalake` store: an ExternalSecret made for this run mounts it
# into the pod as files, so it is never on this machine, in an argument or in a
# log. The pod, its script and the ExternalSecret (and with it the Secret) are
# deleted at the end, also after a failure.
#
# A pod because Lakekeeper only answers inside the cluster; in datalake-storage
# with the lake-client label because the network policies ask for that; with the
# ingest image because it is already pinned here and has pyiceberg.
#
# For kind's MinIO see hack/lakekeeper-warehouse.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

usage() { echo "usage: $0 {ensure|verify [--trino]|rotate-keys} [--print]" >&2; exit 2; }
[ "$#" -ge 1 ] || usage
command="$1"; shift
case "$command" in ensure|verify|rotate-keys) ;; *) usage ;; esac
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
image="$(yq -r .images.ingest envs/prod/orchestration/values.yaml)"
trino_uri="${trino:+http://trino.datalake-compute.svc:8080}"

NS=datalake-storage
NAME=lake-warehouse

external_secret() {
  cat <<YAML
apiVersion: external-secrets.io/v1
kind: ExternalSecret
metadata:
  name: $NAME
  namespace: $NS
spec:
  refreshInterval: 1h
  secretStoreRef: {name: datalake, kind: ClusterSecretStore}
  target: {name: $NAME, creationPolicy: Owner, deletionPolicy: Delete}
  data:
    - {secretKey: access-key-id, remoteRef: {key: lake-s3, property: access-key-id}}
    - {secretKey: secret-access-key, remoteRef: {key: lake-s3, property: secret-access-key}}
YAML
}

script() {
  cat <<YAML
apiVersion: v1
kind: ConfigMap
metadata:
  name: $NAME
  namespace: $NS
data:
  lake_warehouse.py: |
$(sed 's/^\(.\)/    \1/' hack/lake_warehouse.py)
YAML
}

pod() {
  cat <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $NAME
  namespace: $NS
  labels:
    app.kubernetes.io/name: $NAME
    datalake.agh.edu.pl/lake-client: "true"
spec:
  restartPolicy: Never
  activeDeadlineSeconds: 600
  automountServiceAccountToken: false
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile: {type: RuntimeDefault}
  containers:
    - name: $NAME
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
        - {name: LAKE_KEYS_DIR, value: /keys}
        - {name: TRINO_URI, value: "$trino_uri"}
        - {name: TRINO_READ_ONLY, value: "$read_only"}
        # The same guard the ingest needs against S3 servers that reject
        # botocore's newer checksum headers.
        - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
        - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
      resources:
        requests: {cpu: 250m, memory: 512Mi}
        limits: {memory: 1Gi}
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: {drop: [ALL]}
      volumeMounts:
        - {name: script, mountPath: /script, readOnly: true}
        - {name: keys, mountPath: /keys, readOnly: true}
  volumes:
    - name: script
      configMap: {name: $NAME}
    - name: keys
      secret: {secretName: $NAME, defaultMode: 0440}
YAML
}

if [ -n "$print" ]; then
  external_secret; echo ---; script; echo ---; pod
  exit 0
fi

echo "$command: s3://$bucket/$key_prefix at $endpoint, kubectl context $(kubectl config current-context)"
cleanup() {
  kubectl -n "$NS" delete pod,configmap,externalsecret "$NAME" --ignore-not-found --wait=true >/dev/null 2>&1 ||
    echo "WARNING: could not delete pod, configmap and externalsecret $NS/$NAME: delete them by hand, the key is in that Secret" >&2
}
trap cleanup EXIT
cleanup

external_secret | kubectl apply -f - >/dev/null
if ! kubectl -n "$NS" wait --for=condition=Ready "externalsecret/$NAME" --timeout=60s >/dev/null; then
  echo "FAIL: the store has no usable \`lake-s3\` (properties access-key-id, secret-access-key):" >&2
  kubectl -n "$NS" get externalsecret "$NAME" -o jsonpath='{.status.conditions[*].message}{"\n"}' >&2
  exit 1
fi
script | kubectl apply -f - >/dev/null
pod | kubectl apply -f - >/dev/null
phase=""
for _ in $(seq 1 130); do
  phase="$(kubectl -n "$NS" get pod "$NAME" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
  case "$phase" in Succeeded|Failed) break ;; esac
  sleep 5
done
kubectl -n "$NS" logs "$NAME" || true
if [ "$phase" != Succeeded ]; then
  echo "FAIL: $command (pod phase: ${phase:-unknown})" >&2
  exit 1
fi
