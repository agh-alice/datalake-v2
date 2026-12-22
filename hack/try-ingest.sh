#!/usr/bin/env bash
# Run one ingest command on the real V2 with the source of THIS checkout, without
# a merge, an image build or a deployment.
#
#   hack/try-ingest.sh run-nightly              any command of alice-ingest, with its options
#   hack/try-ingest.sh -e RETENTION_DAYS=1 run-retention
#   hack/try-ingest.sh --reset                  empty the lake first (see below)
#
# How: a pod with the pinned ingest image, the settings and keys of the nightly
# (Secret ingest-env), and ingest/src of this checkout laid over the image's copy.
# The libraries are the image's: after a change of ingest/requirements.lock, build
# an image instead (CI does on a merge; its digest goes into images.ingest).
#
# It really writes: into the lake, and run-retention deletes from landing. That is
# fine while V2 is in development, because generation 1 collects the same data.
# Do not run it beside the scheduled nightly (02:00 UTC): both take the same lock,
# and the second one stops.
#
# --reset drops the lake's tables and with them the pipeline's memory of what it has
# loaded, so that the next nightly loads everything that is in landing. What
# retention has already deleted there is then gone.
#
# Uses the current kubectl context. The pod and its ConfigMap are deleted at the end.
set -euo pipefail
cd "$(dirname "$0")/.."

NS=datalake-orchestration
usage() { sed -n '2,9p' "$0" | cut -c3- >&2; exit 2; }
extra="" reset=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    -e) [[ "${2:-}" =~ ^[A-Z_][A-Z0-9_]*=[A-Za-z0-9_:.,/-]*$ ]] || { echo "-e wants NAME=value, without spaces or quotes" >&2; exit 2; }
      extra+="        - {name: ${2%%=*}, value: \"${2#*=}\"}"$'\n'; shift 2 ;;
    --reset) reset=1; shift ;;
    -*) usage ;;
    *) break ;;
  esac
done
[ "$#" -gt 0 ] || [ -n "$reset" ] || usage

image="$(yq -r .images.ingest envs/prod/orchestration/values.yaml)"
name="try-ingest-$(date +%H%M%S)"
run='import sys, alice_ingest.pipeline as p; sys.exit(p.main(sys.argv[1:]))'
wipe='
import os, alice_ingest.retention as r
catalog = r.load_iceberg_catalog(dict(os.environ))
for namespace in ("contract", "alice"):
    if (namespace,) in catalog.list_namespaces():
        for view in catalog.list_views(namespace): catalog.drop_view(view); print("dropped view", ".".join(view), flush=True)
        for table in catalog.list_tables(namespace): catalog.drop_table(table); print("dropped table", ".".join(table), flush=True)
'
quote() { python3 -c 'import json,sys; print(json.dumps(sys.argv[1:]))' "$@"; }

cleanup() { kubectl -n "$NS" delete pod,configmap -l "app=$name" --ignore-not-found --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

kubectl -n "$NS" get secret ingest-env >/dev/null || { echo "FAIL: no Secret ingest-env in $NS: is ingest.enabled on?" >&2; exit 1; }
kubectl -n "$NS" create configmap "$name" --from-file=ingest/src/alice_ingest --dry-run=client -o yaml |
  kubectl label --local -f - "app=$name" -o yaml | kubectl create -f - >/dev/null

pod() { # pod <suffix> <command as a JSON list>
  kubectl create -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $name-$1
  namespace: $NS
  labels: {app: $name, datalake.agh.edu.pl/lake-client: "true"}
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: 5
  containers:
    - name: main
      image: "$image"
      command: $2
      envFrom: [{secretRef: {name: ingest-env}}]
      env:
        - {name: PYTHONPATH, value: /checkout}
        # As in templates/ingest-cronworkflows.yaml.
        - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
        - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
        - {name: APPLY_VIEWS_ALLOW_UNSEEN, value: "true"}
$extra
      resources: {requests: {cpu: "1", memory: 2Gi}, limits: {memory: 4Gi}}
      volumeMounts: [{name: source, mountPath: /checkout/alice_ingest}]
  volumes: [{name: source, configMap: {name: $name}}]
YAML
  local phase=""
  until [ "$phase" = Running ] || [ "$phase" = Succeeded ] || [ "$phase" = Failed ]; do
    sleep 2; phase="$(kubectl -n "$NS" get pod "$name-$1" -o jsonpath='{.status.phase}')"
  done
  kubectl -n "$NS" logs -f "$name-$1" || true
  while phase="$(kubectl -n "$NS" get pod "$name-$1" -o jsonpath='{.status.phase}')"; [ "$phase" = Running ]; do sleep 2; done
  [ "$phase" = Succeeded ] || { echo "FAIL: $(kubectl -n "$NS" get pod "$name-$1" -o jsonpath='{.status.containerStatuses[0].state.terminated.reason}, exit code {.status.containerStatuses[0].state.terminated.exitCode}')" >&2; return 1; }
}

echo "context $(kubectl config current-context), image ${image##*@}, source $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- ingest/src || echo ' with changes')"
[ -z "$reset" ] || pod reset "$(quote python -c "$wipe")"
[ "$#" -eq 0 ] || pod run "$(quote python -c "$run" "$@")"
