#!/usr/bin/env bash
# Sourced by hack/lint.sh. Would Kubernetes and the operators take what is rendered?
#
#   helm template ... | validate [FILE OR DIRECTORY...]      without arguments: what comes in on stdin
#
# The schemas come from raw.githubusercontent.com, which GitHub's runners do not always reach: `lint` failed for that alone
# several times a day (27 and 28 December 2026), with every test green. So they are kept in SCHEMAS, which the workflow
# caches between runs, and a download that fails is tried again. As in cern-jobs-collector (scripts/chart-lint.sh), after
# apache/pulsar-helm-chart (hack/common.sh).
SCHEMAS=${SCHEMAS:-.cache/schemas}

# At fixed commits: what passes today does not fail tomorrow because somebody changed a schema, and a kept copy stays good.
KUBERNETES_SCHEMAS=yannh/kubernetes-json-schema/d1c4696e4196b30341bd6831f1eaead0585ce936
OPERATORS_SCHEMAS=datreeio/CRDs-catalog/949aa8790a8382b195262b7b0655f7c91989fb62
# One address for each kind, by its group, and not one place to look in after the other: kubeconform keeps no 404
# (pkg/loader/http.go), so a first place that lacks a schema would be asked in every run, whatever has been kept. These are
# Kubernetes' own groups; every other one is an operator's.
KUBERNETES_GROUPS='"v1" "apps" "autoscaling" "batch" "policy" "admissionregistration.k8s.io" "apiextensions.k8s.io" "coordination.k8s.io" "discovery.k8s.io" "networking.k8s.io" "rbac.authorization.k8s.io" "scheduling.k8s.io" "storage.k8s.io"'
SCHEMA="https://raw.githubusercontent.com/{{if eq .Group $KUBERNETES_GROUPS}}"
SCHEMA+="$KUBERNETES_SCHEMAS/{{.NormalizedKubernetesVersion}}-standalone{{.StrictSuffix}}/{{.ResourceKind}}{{.KindSuffix}}"
SCHEMA+="{{else}}$OPERATORS_SCHEMAS/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}{{end}}.json"

validate() {
  local rendered='' said try
  [ "$#" -gt 0 ] || rendered=$(cat)
  mkdir -p "$SCHEMAS"
  for try in 1 2 3 4 5; do
    if said=$(kubeconform -strict -ignore-missing-schemas -summary -cache "$SCHEMAS" -schema-location "$SCHEMA" "${@:--}" <<<"$rendered" 2>&1); then
      echo "$said"
      return
    fi
    echo "$said"
    # What Kubernetes would not take stays wrong however often it is asked
    if [ "$try" = 5 ] || [[ $said != *"downloading schema"* ]]; then return 1; fi
    echo "a schema could not be fetched: again in ${SCHEMAS_PAUSE:-5} s"
    sleep "${SCHEMAS_PAUSE:-5}"
  done
}
