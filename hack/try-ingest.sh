#!/usr/bin/env bash
# Run one ingest command on the real V2 with the source of THIS checkout, without
# a merge, an image build or a deployment.
#
#   hack/try-ingest.sh run-nightly              any command of alice-ingest, with its options
#   hack/try-ingest.sh -e INGEST_REREAD_SINCE=2027-01-02 run-nightly
#   hack/try-ingest.sh --detach run-nightly     for hours: it goes on when this terminal is gone
#   hack/try-ingest.sh status                   the detached runs, each with the end of its log
#   hack/try-ingest.sh follow <name>            look on until it ends; may be stopped and started again
#   hack/try-ingest.sh remove <name>            its pod and its ConfigMap (stops it if it still runs)
#
# How: a pod with the pinned ingest image, the nightly's settings as this checkout
# has them (values.yaml, `ingest.settings`), its keys (Secret ingest-env), and
# ingest/src of this checkout laid over the image's copy.
# The libraries are the image's: after a change of ingest/requirements.lock, build
# an image instead (CI does on a merge; its digest goes into images.ingest, and for
# Site Sonar into images.ingestSitesonar).
# It has its row in the logbook (pipeline_runs, under its own name: a run by hand, IMAGE saying whose source ran) and,
# except on kind, which has no collector, its trace.
#
# It really writes: into the lake, and run-retention deletes from landing. From 6 January
# 2027 the lake has the only copy of old jobs: its job tables are not wiped any more.
# Do not run it beside the scheduled nightly (02:00 UTC): both take the same lock,
# and the second one stops.
#
# Which lake: the one THIS CHECKOUT names. Not so for apply-views, check-freshness and
# run-trino-maintenance: they only talk to the running Trino, which serves the lake that was
# deployed. So they stop here when that is another one.
#
# Uses the current kubectl context. The pod and its ConfigMap are deleted at the end, also when this script is
# stopped; with --detach they stay until `remove`, so that the log can be read.
set -euo pipefail
cd "$(dirname "$0")/.."

NS=datalake-orchestration
usage() { sed -n '2,12p' "$0" | cut -c3- >&2; exit 2; }

field() { kubectl -n "$NS" get pod "$1" -o jsonpath="$2"; }
remove() { kubectl -n "$NS" delete pod,configmap -l "app=$1" --ignore-not-found --wait=false; }
follow() { # follow <name>: its log until it ends, and its exit code as ours. A lost connection is taken up again
  local phase="" since=""
  while phase="$(field "$1" '{.status.phase}')"; do
    case "$phase" in
      Succeeded) [ -n "$since" ] || kubectl -n "$NS" logs "$1"; return 0 ;;
      Failed)
        [ -n "$since" ] || kubectl -n "$NS" logs "$1" || true
        echo "FAIL: $(field "$1" '{.status.containerStatuses[0].state.terminated.reason}, exit code {.status.containerStatuses[0].state.terminated.exitCode}')" >&2
        return 1 ;;
      Running) kubectl -n "$NS" logs -f $since "$1" || true; since=--since=5s; sleep 2 ;; # a few lines may come twice
      *) sleep 2 ;;
    esac
  done
  echo "FAIL: cannot ask about the pod $1. If only the connection is gone, the run goes on: hack/try-ingest.sh status" >&2
  return 1
}
case "${1:-}" in
  status)
    [ "$#" = 1 ] || usage
    names="$(kubectl -n "$NS" get pod -l app.kubernetes.io/name=try-ingest -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')"
    [ -n "$names" ] || echo "no run of hack/try-ingest.sh is there"
    for one in $names; do
      echo "== $one: $(field "$one" '{.status.phase}, started {.status.startTime}, ended {.status.containerStatuses[0].state.terminated.finishedAt}')"
      kubectl -n "$NS" logs --tail=5 "$one" 2>&1 || true
    done
    exit 0 ;;
  follow | remove)
    { [ "$#" = 2 ] && [[ "$2" =~ ^try-ingest-[0-9]+$ ]]; } || usage
    "$1" "$2"
    exit ;;
esac

extra="" detach=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --detach) detach=1; shift ;;
    -e) [[ "${2:-}" =~ ^[A-Z_][A-Z0-9_]*=[A-Za-z0-9_:.,/-]*$ ]] || { echo "-e wants NAME=value, without spaces or quotes" >&2; exit 2; }
      extra+="        - {name: ${2%%=*}, value: \"${2#*=}\"}"$'\n'; shift 2 ;;
    -*) usage ;;
    *) break ;;
  esac
done
[ "$#" -gt 0 ] || usage

image="$(yq -r .images.ingest envs/prod/orchestration/values.yaml)"
# Site Sonar has an image of its own. While none is pinned, the nightly's gives the libraries: the code is this checkout's.
if [ "$1" = run-sitesonar ]; then
  own="$(yq -r '.images.ingestSitesonar // ""' envs/prod/orchestration/values.yaml)"
  image="${own:-$image}"
fi
retention="$(yq -r .ingest.retentionDays envs/prod/orchestration/values.yaml)"
unseen="$(yq -r .ingest.allowUnseenFields envs/prod/orchestration/values.yaml)"
[ "$unseen" = true ] || unseen=""
memory="$(yq -r .ingest.resources.nightly.limits.memory envs/prod/orchestration/values.yaml)"
disk="$(yq -r '.ingest.resources.nightly.limits["ephemeral-storage"]' envs/prod/orchestration/values.yaml)"
lake="s3://$(yq -r .ingest.settings.S3_BUCKET envs/prod/orchestration/values.yaml)"
# On the workers: the control plane has less free disk, and only the real night shares Trino's node (values.yaml). Kind has no pools.
selector="{pool: $(yq -r .ingest.nodeSelector.pool envs/prod/orchestration/values.yaml)}"
traces="$(yq -r .ingest.tracesUrl envs/prod/orchestration/values.yaml)"
where="$(yq -r .ingest.environment envs/prod/orchestration/values.yaml)"
case "$(kubectl config current-context)" in kind-*) selector="{}" traces="" ;; esac
settings=""
for key in $(yq -r '.ingest.settings | keys | .[]' envs/prod/orchestration/values.yaml); do
  settings+="        - {name: $key, value: \"$(yq -r ".ingest.settings.$key" envs/prod/orchestration/values.yaml)\"}"$'\n'
done
# A ConfigMap takes the files of one directory and says nothing about the rest.
[ -z "$(find ingest/src/alice_ingest -mindepth 1 -type d ! -name __pycache__)" ] ||
  { echo "FAIL: ingest/src/alice_ingest has subdirectories now, which this script would leave out" >&2; exit 1; }
name="try-ingest-$(date +%H%M%S)"
run='import sys, alice_ingest.pipeline as p; sys.exit(p.main(sys.argv[1:]))'
quote() { python3 -c 'import json,sys; print(json.dumps(sys.argv[1:]))' "$@"; }

code="$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- ingest/src || echo ' with changes')"
echo "context $(kubectl config current-context), image ${image##*@}, source $code"
case "$1" in
  apply-views | check-freshness | run-trino-maintenance)
    # Trino itself is asked, through the address the ingest uses. Its ConfigMap may already name the next lake.
    # In the pod, not through hack/trino.sh: that address answers only inside the cluster. The client's heap comes on top
    # of the server's in one container, so it is kept small; what Java says about that goes to stderr, thrown away here.
    served="$(kubectl -n datalake-compute exec deploy/trino-coordinator -- env JAVA_TOOL_OPTIONS=-Xmx256m trino --server "$(yq -r .ingest.settings.TRINO_URI envs/prod/orchestration/values.yaml)" \
      --output-format=TSV --execute 'SHOW CREATE TABLE lake.alice.job_info' 2>/dev/null | grep -o "s3://[^']*/alice/job_info" | head -1)" || true
    served="${served%/alice/job_info}"
    [ "$served" = "$lake" ] || {
      echo "FAIL: $1 works through the running Trino, which serves ${served:-no table lake.alice.job_info that says where it is}. This checkout names $lake. Nothing was done." >&2
      exit 1
    }
    echo "through Trino, which serves $served" ;;
  *) echo "into $lake, warehouse $(yq -r .ingest.settings.LAKEKEEPER_WAREHOUSE envs/prod/orchestration/values.yaml)" ;;
esac

cleanup() { remove "$name" >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

kubectl -n "$NS" get secret ingest-env >/dev/null || { echo "FAIL: no Secret ingest-env in $NS: is ingest.enabled on?" >&2; exit 1; }
kubectl -n "$NS" create configmap "$name" --from-file=ingest/src/alice_ingest --dry-run=client -o yaml |
  kubectl label --local -f - "app=$name" -o yaml | kubectl create -f - >/dev/null

pod() { # pod <command as a JSON list>
  kubectl create -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $name
  namespace: $NS
  labels: {app: $name, app.kubernetes.io/name: try-ingest, datalake.agh.edu.pl/lake-client: "true"}
spec:
  restartPolicy: Never
  nodeSelector: $selector
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: 5
  containers:
    - name: main
      image: "$image"
      command: $1
      envFrom: [{secretRef: {name: ingest-env}}]
      env:
$settings        - {name: PYTHONPATH, value: /checkout}
        # As in templates/ingest-cronworkflows.yaml.
        - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
        - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
        - {name: APPLY_VIEWS_ALLOW_UNSEEN, value: "$unseen"}
        - {name: RETENTION_DAYS, value: "$retention"}
        # For the step's row and its trace. IMAGE says that the image's own source is not what ran.
        - {name: RUN_NAME, value: "$name"}
        - {name: IMAGE, value: "$image with the source of $code"}
        - {name: TRACES_URL, value: "$traces"}
        - {name: DEPLOYMENT_ENVIRONMENT, value: "$where"}
        - {name: POD_NAMESPACE, value: "$NS"}
$extra
      resources: {requests: {cpu: "1", memory: 2Gi, ephemeral-storage: 1Gi}, limits: {memory: $memory, ephemeral-storage: $disk}}
      volumeMounts: [{name: source, mountPath: /checkout/alice_ingest}]
  volumes: [{name: source, configMap: {name: $name}}]
YAML
}

pod "$(quote python -c "$run" "$@")"
if [ -n "$detach" ]; then
  trap - EXIT INT TERM
  echo "$name runs in the cluster by itself: hack/try-ingest.sh status, follow $name, and at the end remove $name"
  exit 0
fi
follow "$name"
