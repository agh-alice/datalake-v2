#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=lib/ingest-env.sh
. hack/lib/ingest-env.sh
# One-shot ingestion Workflow (Plan 2 Task 3): submits a Workflow running
# `alice-ingest run-nightly` (image ENTRYPOINT + this args list) under the
# pipeline-runner ServiceAccount, with the nightly's env and Secret ingest-env,
# and hard-gates on it reaching Succeeded. Image comes from envs/prod/
# orchestration/values.yaml `images.ingest` via yq -- same digest-pinned
# image the CronWorkflow uses (Plan 5 Task 1 retargeted the orchestration
# tier's chart from the deleted `chart/` path to `envs/prod/orchestration`;
# namespace retargeted from `argo-workflows` to `datalake-orchestration`,
# same task).
#
# create -o name / poll-that-name / hard-gate pattern, same shape as
# hack/kind-verify.sh's manual workflow probe: querying items[-1] sorted by
# creationTimestamp is racy against a concurrent hello CronWorkflow tick;
# capturing the created object's own name sidesteps that entirely.
#
# Plan 3 Task 2 handoff (2026-07-12, folded into Task 5): REST-catalog views
# (`lake.contract.*`) live in Lakekeeper's own Postgres, which `kind-down`
# destroys along with everything else -- a fresh cluster has ingested data
# but NO contract views until `alice-ingest apply-views` runs at least once.
# `hack/kind-verify.sh`'s trino-query-probe hard-gates on
# `lake.contract.mon_jdls_parsed`/`lake.contract.job_info` existing and
# matching row counts, so the clean-room sequence (`make kind-down && make
# kind-up && hack/seed-fixture.sh && hack/run-ingest-once.sh && make
# kind-verify`) would otherwise fail that gate on every fresh cluster. This
# script now runs `apply-views` as a SECOND Workflow, after `run-nightly`
# succeeds (views select from the `alice.*` tables run-nightly populates --
# running apply-views first would create views over tables that don't exist
# yet). `apply-views` needs `TRINO_URI`, which is in the env both get.
# Idempotent: `views.py`'s DDL is `CREATE OR REPLACE VIEW`, safe to rerun
# any number of times (matches this script's own existing idempotency for
# run-nightly's merge/upsert tables).
#
# `--strict` (Plan 5 Task 4 acceptance line): `apply-views --strict` is
# Plan 4's own cutover-gate invocation (pipeline.py's run_apply_views(),
# views.py's module docstring) -- exits non-zero on actionable jdl__ drift
# instead of merely logging it. Running it here too means kind-verify's
# clean-room acceptance run exercises the SAME strict gate the real
# cutover will use, not a weaker variant.
#
# Submits one Workflow running `alice-ingest <args...>`, waits up to 600s
# for a terminal phase, dumps its pod logs, and hard-gates on Succeeded.
# Factored into a function once this script needed to submit a SECOND
# Workflow (apply-views, above) rather than duplicate the whole create/
# poll/logs/gate block a second time.
IMAGE=$(yq -r '.images.ingest' envs/prod/orchestration/values.yaml)
NAMESPACE=datalake-orchestration
INGEST_ENV=$(ingest_env)
same_lake "$INGEST_ENV"

run_workflow() {
  local generate_name=$1
  local args_yaml=$2

  local wf_ref
  wf_ref=$(kubectl -n "$NAMESPACE" create -o name -f - <<EOF
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata: {generateName: ${generate_name}-}
spec:
  serviceAccountName: pipeline-runner
  entrypoint: main
  ttlStrategy: {secondsAfterCompletion: 3600}
  templates:
    - name: main
      container:
        image: $IMAGE
        envFrom:
          - secretRef: {name: ingest-env}
        env: $INGEST_ENV
        args: $args_yaml
EOF
)
  # wf_ref is "workflow.argoproj.io/<name>" (kubectl get/wait understand this
  # TYPE/NAME form generically via API discovery) -- but `kubectl logs` does
  # NOT: it resolves objects through a hardcoded client-go scheme that only
  # knows built-in pod-owning workloads, so `kubectl logs workflow.argoproj.io/x`
  # fails with "no kind Workflow is registered ... in scheme" even though the
  # workflow itself succeeded. Argo names the pod after the workflow (single-
  # template, no retries) -- fetch logs by that bare pod name instead.
  local wf_name=${wf_ref#*/}
  echo "submitted: $wf_name"

  local phase=""
  for _ in $(seq 1 120); do
    phase=$(kubectl -n "$NAMESPACE" get "$wf_ref" -o jsonpath='{.status.phase}' 2>/dev/null || echo "")
    { [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ] || [ "$phase" = "Error" ]; } && break
    sleep 5
  done

  echo "=== $wf_name pod logs (container: main) ==="
  kubectl -n "$NAMESPACE" logs "$wf_name" -c main --timestamps 2>&1 || true

  if [ "$phase" != "Succeeded" ]; then
    echo "FAIL: $wf_name phase='$phase' (timeout 600s)"
    exit 1
  fi
  echo "run-ingest-once.sh: $wf_name Succeeded"
}

run_workflow "ingest-manual" '["run-nightly"]'
run_workflow "events-manual" '["run-events"]'
run_workflow "texts-manual" '["run-texts"]'
run_workflow "apply-views-manual" '["apply-views", "--strict"]'
