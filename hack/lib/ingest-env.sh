# shellcheck shell=bash
# For a pod started by hand: the `env` of the nightly's first step as the current
# cluster has it, so kind's settings on kind and production's on production. One
# line of JSON, to go after `env:`. PG_URL and the S3 key are not in it: they are
# the Secret `ingest-env`.
ingest_env() {
  local vars
  vars="$(kubectl -n datalake-orchestration get cronworkflows.argoproj.io ingest-nightly \
    -o jsonpath='{.spec.workflowSpec.templates[?(@.name=="run-nightly")].container.env}')"
  [ -n "$vars" ] || { echo "FAIL: no env in CronWorkflow ingest-nightly: is ingest.enabled on?" >&2; return 1; }
  printf '%s' "$vars"
}
