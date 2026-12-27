#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
KC_FLAGS=(-strict -ignore-missing-schemas -summary
  -schema-location default
  -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json')

# Plan 5: chart/ no longer exists -- split into three standalone tier
# charts (Task 1), each with remote Helm dependencies (Task 2: Lakekeeper,
# Trino). Chart.lock is committed; the fetched charts/*.tgz is gitignored
# (envs/prod/{storage,compute}/Chart.yaml's own comment) -- `helm
# dependency build` must run before `helm template`/`helm lint` on either
# of those two, every time (a fresh clone/CI runner has no charts/ dir at
# all).
TIERS=(storage compute orchestration)
# 2026-12-22 finding: the lint workflow has failed on every run since August
# with `Error: no repository definition for https://lakekeeper.github.io/...
# Please add the missing repos via 'helm repo add'` -- helm refuses
# `dependency build` for a Chart.yaml `repository:` URL it has no definition
# for, and a fresh CI runner (or a fresh machine) has none. This script
# worked locally only because the repos had been added by hand once. Add
# every dependency repository URL, derived from the Chart.yaml files, so the
# gate needs no manual setup and cannot drift from them. Idempotent. Not those in
# a registry (oci://): helm fetches them without, and `repo add` refuses them.
while IFS= read -r url; do
  [ -z "$url" ] && continue
  helm repo add "datalake-lint-$(printf '%s' "$url" | cksum | cut -d' ' -f1)" "$url" --force-update >/dev/null
done < <(grep -h '^[[:space:]]*repository:' envs/prod/*/Chart.yaml | grep -v 'oci://' | sed -e 's/^[[:space:]]*repository:[[:space:]]*//' -e "s/[\"']//g" | sort -u)
for tier in "${TIERS[@]}"; do
  chart_dir="envs/prod/$tier"
  if [ -f "$chart_dir/Chart.lock" ]; then
    echo "== helm dependency build ($tier) =="
    helm dependency build "$chart_dir" >/dev/null
  fi
done

# Plan 5 Task 4 review finding (TDD constraint applies to Python changes
# generally, not just ingest/**): hack/jdl_fixture_fields.py's pure
# functions, plus the HAND_AUTHORED-vs-seed-fixture.sh drift guard,
# hack/tests/test_jdl_fixture_fields.py -- runs with no cluster, stdlib
# unittest (no pytest dependency, matching tools/tests' own precedent;
# the render-level tests add PyYAML), so it belongs ahead of the
# cluster-dependent gates below.
#
# 2026-12-22: the same discover run now also holds the render-level tests
# (hack/tests/test_postgres_sizing.py, test_cluster_names.py,
# test_landing_ro_role.py, test_ingest_gate.py): they `helm template` every
# environment, so this block moved to AFTER `helm dependency build` -- a
# fresh clone/CI runner has no charts/*.tgz before that step. They need
# PyYAML (`python3 -c 'import yaml'`; .github/workflows/lint.yaml installs
# it) and fail, never skip, when helm or a dependency is missing.
echo "== hack/ unit + render tests =="
python3 -m unittest discover -s hack/tests

echo "== seam gate: every namespaced object, every deployed render state (Global Constraints) =="
# values-lake.yaml, values-backups.yaml, values-mlclient*.yaml and values-fetcher.yaml are distinct
# RENDER STATES, not charts: gates that production still has off, switched on by
# an overlay. Production will run those states, so they pass this gate first.
#
# Independent-review finding (2026-08-07): this gate used to run ONLY on
# the three prod defaults plus compute:values-lake.yaml -- never on any
# values-kind.yaml combination, even though kubeconform below DOES render
# those (kubeconform validates schemas; it has no opinion on
# clusterResourceWhitelist: [] and would happily accept a cluster-scoped
# object). Every render state actually deployed anywhere -- the three prod
# defaults, the conditional lake state, and all three kind combinations --
# now goes through the same gate.
hack/check-seam.sh envs/prod/storage envs/prod/compute envs/prod/orchestration \
  "envs/prod/compute:values-lake.yaml" \
  envs/prod/storage:values-backups.yaml \
  envs/prod/storage:values-mlclient.yaml \
  envs/prod/orchestration:values-mlclient.yaml \
  envs/prod/storage:values-mlclient-beside.yaml \
  envs/prod/orchestration:values-mlclient-beside.yaml \
  envs/prod/storage:values-fetcher.yaml \
  envs/prod/orchestration:values-fetcher-looks.yaml \
  envs/prod/orchestration:values-fetcher.yaml \
  envs/prod/storage:values-kind.yaml \
  envs/prod/compute:values-kind.yaml \
  envs/prod/orchestration:values-kind.yaml \
  "envs/prod/compute:values-kind.yaml,values-kind-s3.yaml" \
  "envs/prod/orchestration:values-kind.yaml,values-kind-s3.yaml"

# 2026-08-07 finding: every render below used to omit -n/--namespace, so
# any object rendered via bare `.Release.Namespace` (a subchart
# dependency's own upstream templates, e.g.) landed in Helm's own default
# of literal `default` -- a render shape no real deployment ever produces.
# Argo CD's Source Hydrator always resolves a namespace for
# `.Release.Namespace` (`sourceHydrator.drySource.helm.namespace` defaults
# to the Application's `destination.namespace` per the Application CRD,
# confirmed against the platform's live cluster; kind sets the identical
# `datalake-<tier>` destination.namespace too -- environments/kind/
# apps/*.yaml), so every render here now passes `-n datalake-$tier` to
# match. See hack/check-seam.sh's header comment for the fuller writeup
# (same finding, same fix, applied there too).
for tier in "${TIERS[@]}"; do
  chart_dir="envs/prod/$tier"
  ns="datalake-$tier"
  echo "== helm lint ($tier) =="
  helm lint "$chart_dir" -f "$chart_dir/values.yaml" -n "$ns"
  echo "== helm template + kubeconform ($tier, prod values) =="
  helm template "$chart_dir" -f "$chart_dir/values.yaml" -n "$ns" --include-crds | kubeconform "${KC_FLAGS[@]}" -
  if [ -f "$chart_dir/values-kind.yaml" ]; then
    # kind's real state: values-kind.yaml plus, where the chart has one, the
    # S3-stand-in overlay (values-kind-s3.yaml -- compute's `lake` catalog,
    # orchestration's ingest gate). `hack/kind-up.sh --no-s3` deploys the
    # same without that overlay, rendered separately below.
    kind_files=(-f "$chart_dir/values.yaml" -f "$chart_dir/values-kind.yaml")
    if [ -f "$chart_dir/values-kind-s3.yaml" ]; then
      echo "== helm template + kubeconform ($tier, kind values + S3 stand-in overlay) =="
      helm template "$chart_dir" "${kind_files[@]}" -f "$chart_dir/values-kind-s3.yaml" -n "$ns" --include-crds | kubeconform "${KC_FLAGS[@]}" -
      echo "== helm template + kubeconform ($tier, kind values, --no-s3 mode) =="
    else
      echo "== helm template + kubeconform ($tier, kind values) =="
    fi
    helm template "$chart_dir" "${kind_files[@]}" -n "$ns" --include-crds | kubeconform "${KC_FLAGS[@]}" -
  fi
  if [ -f "$chart_dir/values-mlclient.yaml" ]; then
    # MLClient with its own loops and without the fetcher: the way back from it,
    # checked whatever production has.
    echo "== helm template + kubeconform ($tier, mlclient overlay -- its own loops, no fetcher) =="
    helm template "$chart_dir" -f "$chart_dir/values.yaml" -f "$chart_dir/values-mlclient.yaml" -n "$ns" --include-crds | kubeconform "${KC_FLAGS[@]}" -
  fi
  for overlay in lake backups fetcher-looks fetcher mlclient-beside; do
    [ -f "$chart_dir/values-$overlay.yaml" ] || continue
    echo "== helm template + kubeconform ($tier, $overlay overlay -- a state that production does not have) =="
    helm template "$chart_dir" -f "$chart_dir/values.yaml" -f "$chart_dir/values-$overlay.yaml" -n "$ns" --include-crds | kubeconform "${KC_FLAGS[@]}" -
  done
done

echo "== kubeconform: Application/AppProject manifests =="
# Skip only directories that don't exist yet (git tracks no empty dirs);
# real validation errors MUST fail the lint (review finding, Task 1).
# Plan 5 Task 4: apps/ retired entirely (nothing there applies to prod any
# more); environments/cyfronet/ retired too (dead under the platform-hub
# hydration model -- Task 5 defines the real prod entry point). Kind-only
# Application/AppProject manifests now live under environments/kind/.
APP_DIRS=()
for d in environments/kind/apps environments/kind/infra; do
  [ -d "$d" ] && compgen -G "$d/*.yaml" >/dev/null && APP_DIRS+=("$d")
done
[ -f environments/kind/project.yaml ] && APP_DIRS+=(environments/kind/project.yaml)
if [ "${#APP_DIRS[@]}" -gt 0 ]; then
  kubeconform "${KC_FLAGS[@]}" "${APP_DIRS[@]}"
fi
echo "lint OK"
