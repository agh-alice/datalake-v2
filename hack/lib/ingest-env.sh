# shellcheck shell=bash
# Sourced from the repository's root.
#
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

# For scripts that take the lake from the cluster, as above: they stop when this checkout names another one. Before a move
# is merged, or in an old checkout, they would otherwise work on a lake the operator does not think of.
same_lake() { # same_lake <what ingest_env printed>
  local file=envs/prod/orchestration/values.yaml here there
  case "$(kubectl config current-context)" in kind-*) file=envs/prod/orchestration/values-kind-s3.yaml ;; esac
  here="$(yq -r .ingest.settings.S3_BUCKET "$file")"
  there="$(jq -r '.[] | select(.name == "S3_BUCKET").value' <<<"$1")"
  if [ "$here" != "$there" ]; then
    echo "FAIL: this checkout names the lake s3://$here, the cluster's ingest writes s3://$there, and this script would work on the second one. Nothing was done." >&2
    return 1
  fi
  echo "the lake: s3://$there"
}

# What of the ingest is writing now, one name in a line: its Workflows, and pods of hack/try-ingest.sh. Something is also
# said when that cannot be told: who calls this stops when it says anything.
ingest_running() {
  local each='{range .items[*]}{.metadata.name} {.status.phase}{"\n"}{end}' workflows pods
  if ! workflows="$(kubectl -n datalake-orchestration get workflows.argoproj.io -o jsonpath="$each")" ||
    ! pods="$(kubectl -n datalake-orchestration get pod -l app.kubernetes.io/name=try-ingest -o jsonpath="$each")"; then
    echo "whether the ingest is running cannot be told"
    return 0
  fi
  grep -E '^(ingest|try-ingest)-.* (Running|Pending)$' <<<"$workflows"$'\n'"$pods" || true
}
