#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=lib/warehouse-config.sh
. hack/lib/warehouse-config.sh
# shellcheck source=lib/cluster-names.sh
. hack/lib/cluster-names.sh

# Modes / overrides (all optional; defaults reproduce the historical full run):
#   --no-s3 (or KIND_NO_S3=1)  run kind WITHOUT object storage: no MinIO, no
#       Lakekeeper warehouse, no ingest CronWorkflows / ingest-env, no Trino
#       `lake` catalog. Exists because MinIO's images are gone upstream
#       (knowledge repo research/2026-12-22_kind-revival-drift.md, F2). Renders for the tier
#       charts what production renders until Cyfronet S3 exists (the tier
#       Applications simply omit the values-kind-s3.yaml overlay).
#       hack/kind-verify.sh takes the same flag/variable and verifies the
#       matching state.
#   DATALAKE_REVISION=<branch>  hydrate the three tier Applications from this
#       branch of github.com/agh-alice/datalake-v2 instead of `main` (default).
#       Needed to test a change BEFORE it merges: the Applications hydrate
#       `targetRevision` from GitHub, so nothing on a local checkout reaches
#       the cluster. A non-main revision hydrates into its OWN branch
#       (`environments/kind-<revision>`), never the shared `environments/kind`.
#       (HYDRATED_BRANCH overrides that name.) The branch must be pushed. Do not commit a branch name into
#       environments/kind/apps/: it is substituted here at apply time.
NO_S3="${KIND_NO_S3:-}"
for arg in "$@"; do
  case "$arg" in
    --no-s3) NO_S3=1 ;;
    *) echo "usage: $0 [--no-s3]   (env: KIND_NO_S3, DATALAKE_REVISION)" >&2; exit 2 ;;
  esac
done
DATALAKE_REVISION="${DATALAKE_REVISION:-main}"
if [ "$DATALAKE_REVISION" = main ]; then
  HYDRATED_BRANCH="${HYDRATED_BRANCH:-environments/kind}"
else
  HYDRATED_BRANCH="${HYDRATED_BRANCH:-environments/kind-${DATALAKE_REVISION//\//-}}"
fi
echo "kind-up: revision=${DATALAKE_REVISION} hydrated-branch=${HYDRATED_BRANCH} s3=$([ -n "$NO_S3" ] && echo none || echo minio)"
ARGOCD_CHART_VERSION="10.1.3"   # from Step 1 (Plan 4) -- unchanged, kind's own bootstrap ArgoCD, not one of the platform-mirrored operators
kind get clusters | grep -q '^datalake-v2$' || kind create cluster --config hack/kind-config.yaml

# Placement (Plan 5 Task 4 -- brief: "prefer labelling the kind nodes...
# placement is actually tested for real"). Labels every schedulable
# (non control-plane) kind node `pool=db` so the storage tier's real
# `nodeSelector: {pool: db}` (envs/prod/storage/values-kind.yaml) matches
# for real, instead of being neutralised through values. Deliberately does
# NOT also label `cpu: x86-64-v3` -- this host's actual CPU lacks AVX2
# (verified live, Task 4: no avx2/bmi1/bmi2/fma in /proc/cpuinfo, and the
# prod-pinned Trino 480 image SIGILLs here) -- see envs/prod/compute/
# values-kind.yaml's comment for why that selector is neutralised instead
# of labelled. No taint is applied either: a 2-node kind cluster (control-
# plane + one worker) has nowhere else for every other workload to run if
# its only worker were tainted.
for node in $(kubectl get nodes -l '!node-role.kubernetes.io/control-plane' -o name); do
  kubectl label "$node" pool=db --overwrite
done

# StorageClass `local-path` (Plan 5 Task 4 -- brief: "kind has no
# cinder-perf; map the storage class through values-kind.yaml (local-path
# on kind)"). Kind's own bundled local-path-provisioner ships a
# StorageClass named `standard` by default (not `local-path`) -- this adds
# a SECOND StorageClass object using the exact same provisioner
# (rancher.io/local-path, already running as part of kind's default
# node-image config) under the literal name both tier charts'
# values-kind.yaml overrides reference. Idempotent apply.
kubectl apply -f - <<'YAML'
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: local-path
provisioner: rancher.io/local-path
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
YAML

helm repo add argo https://argoproj.github.io/argo-helm >/dev/null
# 10m timeout (Task 8 clean-room finding): on a fresh kind cluster every ArgoCD
# image is a cold pull; 5m timed out mid-pull, leaving the release status=failed
# and no ArgoCD installed. The install itself is idempotent (upgrade --install
# recovers on rerun), but the first attempt should just succeed.
helm upgrade --install argocd argo/argo-cd --version "$ARGOCD_CHART_VERSION" \
  -n argocd --create-namespace -f environments/kind/argocd-values.yaml --wait --timeout 10m
# Private repo, read+write (commit-server pushes rendered branches). Owner decision 2026-07-12.
# Two secret objects, same credential: the Source Hydrator's commit-server looks up push
# credentials under the `repository-write` secret-type label, separately from the
# `repository` (pull) label used by repo-server -- confirmed against
# docs/user-guide/source-hydrator.md at tag v3.5.0-rc2 ("Argo CD requires different
# secrets for pushing and pulling to provide better isolation"). A single secret with
# only the `repository` label leaves the commit-server unauthenticated on push
# (git fetch/push fails with "could not read Username ... terminal prompts disabled").
GH_TOKEN="$(gh auth token)"
kubectl -n argocd create secret generic datalake-v2-repo \
  --from-literal=type=git \
  --from-literal=url=https://github.com/agh-alice/datalake-v2.git \
  --from-literal=username=x-access-token \
  --from-literal=password="$GH_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n argocd label secret datalake-v2-repo argocd.argoproj.io/secret-type=repository --overwrite
kubectl -n argocd create secret generic datalake-v2-repo-write \
  --from-literal=type=git \
  --from-literal=url=https://github.com/agh-alice/datalake-v2.git \
  --from-literal=username=x-access-token \
  --from-literal=password="$GH_TOKEN" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n argocd label secret datalake-v2-repo-write argocd.argoproj.io/secret-type=repository-write --overwrite

# Plan 5 Task 4: AppProject + the five platform-owned operator Applications
# (CloudNativePG, External Secrets, Argo Workflows, Dex, kube-prometheus-
# stack) + MinIO, all moved to environments/kind/{project.yaml,infra/}.
kubectl apply -f environments/kind/project.yaml
# Every file in infra/ is an Argo CD Application (no CRD dependency) EXCEPT
# cluster-secret-store.yaml: a ClusterSecretStore needs the external-secrets
# CRD *and* its validating webhook, both of which only exist once the
# external-secrets Application has synced and is Healthy -- which is exactly
# what the guarded wait + apply further down does (that file's own header
# says "NOT applied by an ArgoCD Application ... hack/kind-up.sh applies this
# manifest directly with kubectl, after polling for the CRD"). A directory-wide
# `kubectl apply -f environments/kind/infra/` also tried it here, on a cold
# cluster, and aborted the whole script (set -e) with either `no matches for
# kind "ClusterSecretStore"` (CRD absent, fresh cluster) or `failed calling
# webhook ... connection refused` (CRD present, ESO pods still pulling).
# Found by the 2026-12-22 clean-room rebuild (kind-revival-2026-12).
# MinIO (kind-only S3 stand-in) is skipped in --no-s3 mode.
# cloudnative-pg.yaml is applied AFTER the monitoring CRDs exist: its chart
# renders the operator's own PodMonitor (monitoring.podMonitorEnabled), a
# `monitoring.coreos.com` kind that only the separate `monitoring`
# Application installs. Sync waves order resources inside ONE Application,
# not across Applications, so applying both at once let cloudnative-pg's
# first sync fail on CRD discovery ("failed to discover server resources for
# group version monitoring.coreos.com/v1") and, with no retry, stay failed
# (2026-12-22 rebuild, F5). The wait below removes the race at its source;
# the Application's own `retry` block (environments/kind/infra/
# cloudnative-pg.yaml) is the safety net for a slow cluster.
for f in environments/kind/infra/*.yaml; do
  case "$(basename "$f")" in
    cluster-secret-store.yaml|cloudnative-pg.yaml) continue ;;
    minio.yaml) [ -n "$NO_S3" ] && { echo "skip $f (--no-s3)"; continue; } ;;
  esac
  kubectl apply -f "$f"
done
i=0
until [ "$(kubectl get crd podmonitors.monitoring.coreos.com -o jsonpath='{.status.conditions[?(@.type=="Established")].status}' 2>/dev/null)" = True ]; do
  i=$((i + 1))
  [ "$i" -gt 120 ] && { echo "FAIL: podmonitors.monitoring.coreos.com CRD not Established after 10m (is the monitoring Application syncing?)"; exit 1; }
  sleep 5
done
echo "OK: monitoring.coreos.com CRDs present; applying cloudnative-pg"
kubectl apply -f environments/kind/infra/cloudnative-pg.yaml

# The three tenant namespaces -- platform-owned in prod (created with the
# platform's own labels before this repo's Applications ever sync); kind
# mirrors that division of responsibility by pre-creating them itself.
# FINDING (Task 4, unverified): this session has no access to the real
# alice-k8s-datalake cluster, so the platform's actual label set on these
# namespaces could not be confirmed -- only the label Kubernetes applies
# automatically (kubernetes.io/metadata.name) is guaranteed to match.
# Open item for whoever next has cluster access to close (does not block
# this task: none of the three tier charts' selectors/policies depend on a
# namespace label, only on nodeSelectors and the ClusterSecretStore name).
for ns in datalake-storage datalake-compute datalake-orchestration; do
  kubectl create namespace "$ns" --dry-run=client -o yaml | kubectl apply -f -
done

# `datalake` ClusterSecretStore (Plan 5 Task 4 -- brief: "same name as
# production deliberately"; renamed from `platform` 2026-08-07 when prod
# repointed to its own tenant-writable store -- see
# environments/kind/infra/cluster-secret-store.yaml). Two live findings
# from the Task 4 clean-room,
# both fixed by waiting on the external-secrets Application's own ArgoCD
# health rather than a narrower proxy signal:
#   1. `kubectl get crd` succeeding is NOT enough: a CRD object can exist
#      while the API server's aggregated discovery document -- what
#      `kubectl apply` actually consults to resolve "ClusterSecretStore"
#      to a REST endpoint -- hasn't caught up yet, reproduced live as
#      `no matches for kind "ClusterSecretStore" in version
#      "external-secrets.io/v1"`.
#   2. Once the CRD resolves, applying a ClusterSecretStore also triggers
#      ESO's OWN validating webhook (`validate.clustersecretstore.
#      external-secrets.io`) -- reproduced live as a `connection refused`
#      against `external-secrets-webhook.external-secrets.svc` when the
#      webhook Service exists (Service objects come up fast) but its
#      backing Deployment isn't Ready yet (cold image pull).
# ArgoCD's own Healthy rollup for a Deployment already means "available
# replicas" -- waiting on it covers both the CRD-establishment and the
# webhook-readiness gaps in one signal, rather than chasing each
# individually.
i=0
while true; do
  sync=$(kubectl -n argocd get application external-secrets -o jsonpath='{.status.sync.status}' 2>/dev/null || echo "")
  health=$(kubectl -n argocd get application external-secrets -o jsonpath='{.status.health.status}' 2>/dev/null || echo "")
  [ "$sync" = "Synced" ] && [ "$health" = "Healthy" ] && { echo "OK: external-secrets Application Healthy (CRDs + webhook ready)"; break; }
  i=$((i + 1))
  [ "$i" -gt 60 ] && { echo "FAIL: external-secrets Application not Healthy after 5m (sync=$sync health=$health)"; exit 1; }
  sleep 5
done
# Still retried for a short window as a second layer: a client-side
# discovery-cache staleness gap on the machine running kubectl can
# outlast even the CRD's own Established condition on some kubectl
# versions.
i=0
until kubectl apply -f environments/kind/infra/cluster-secret-store.yaml; do
  i=$((i + 1))
  [ "$i" -gt 18 ] && { echo "FAIL: cluster-secret-store.yaml apply kept failing after 3m"; exit 1; }
  sleep 10
done
i=0
while [ "$(kubectl get clustersecretstore datalake -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)" != "True" ]; do
  i=$((i + 1))
  [ "$i" -gt 60 ] && { echo "FAIL: ClusterSecretStore datalake not Ready after 5m"; exit 1; }
  sleep 5
done
echo "ClusterSecretStore datalake: Ready"

# Lakekeeper's Postgres secret-store encryption key: harness-generated
# throwaway, random per kind cluster (never in Git; the prod tenant
# cluster gets it via a real ExternalSecret against the platform's own
# store -- same mechanism, different backing value). Created as the
# REMOTE secret in eso-secret-source (Plan 5 Task 3's ExternalSecret,
# envs/prod/storage/templates/external-secrets.yaml, resolves it from
# there) rather than directly in datalake-storage -- independent of
# everything else, so it's created early, before Lakekeeper's own
# Application first syncs, avoiding an ExternalSecret resolve race.
kubectl -n eso-secret-source get secret lakekeeper-pg-encryption >/dev/null 2>&1 || \
  kubectl -n eso-secret-source create secret generic lakekeeper-pg-encryption \
    --from-literal=encryptionKey="$(openssl rand -hex 32)"

# MinIO root credentials: harness-generated throwaway, random per kind cluster
# (never in Git; MinIO itself is kind-only -- no prod-tenant equivalent). Keys
# rootUser/rootPassword are the chart's existingSecret contract (Task 1,
# Plan 2). Plain kubectl Secret, NOT routed through ESO -- MinIO is kind-only
# scaffolding, not one of the three tier charts' ExternalSecret consumers.
# Skipped in --no-s3 mode (no MinIO).
if [ -z "$NO_S3" ]; then
  kubectl create namespace minio --dry-run=client -o yaml | kubectl apply -f -
  kubectl -n minio get secret minio-creds >/dev/null 2>&1 || \
    kubectl -n minio create secret generic minio-creds \
      --from-literal=rootUser="$(openssl rand -hex 16)" \
      --from-literal=rootPassword="$(openssl rand -hex 16)"
fi

# `landing-ro`: the read-only role's credentials, in the SAME shape and under
# the SAME remote key production uses (the `datalake` store's `landing-ro`:
# properties `username` = landing_ro and `password`). Two ExternalSecrets
# read it -- datalake-storage's, which becomes the kubernetes.io/basic-auth
# Secret the landing CNPG Cluster creates the `landing_ro` role from
# (spec.managed.roles, envs/prod/storage/templates/landing-db.yaml), and
# datalake-compute's, which Trino logs in with. No SQL runs here: the role is
# declarative now (it used to be a psql block creating `trino_ro` after the
# landing primary came up). Created before the tier Applications so the role
# can reconcile on the Cluster's first pass; reruns reuse the existing
# password so the role and Trino keep agreeing.
kubectl -n eso-secret-source get secret "$LANDING_RO_SECRET" >/dev/null 2>&1 || \
  kubectl -n eso-secret-source create secret generic "$LANDING_RO_SECRET" \
    --from-literal=username="$LANDING_RO_ROLE" \
    --from-literal=password="$(openssl rand -hex 16)"

# Dex <-> Grafana OAuth client secret (Plan 4 Task T1S4, design D-Dex):
# harness-generated, random per kind cluster, never in Git -- the SAME
# value is written into two namespaces because the two consumers
# (environments/kind/infra/dex.yaml's staticClients[0].secretEnv,
# environments/kind/infra/monitoring.yaml's grafana.envFromSecret) each
# read a same-namespace Secret and Kubernetes Secrets don't cross
# namespaces. Same generate-once-reuse-after idempotency pattern as this
# script's `landing-ro` password above: whichever copy
# already exists (kind-up.sh rerun) wins, so both namespaces always agree.
# `monitoring` and `dex` are pre-created here (not left to their
# Applications' own CreateNamespace=true) so the Secret can exist before
# `kubectl apply -f environments/kind/infra/` above -- same reasoning as
# minio above. Plain kubectl Secrets throughout -- Dex/Grafana are
# kind-only, not ESO consumers.
kubectl create namespace dex --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
if kubectl -n monitoring get secret dex-grafana-oauth >/dev/null 2>&1; then
  GRAFANA_OIDC_CLIENT_SECRET=$(kubectl -n monitoring get secret dex-grafana-oauth -o jsonpath='{.data.GRAFANA_OIDC_CLIENT_SECRET}' | base64 -d)
elif kubectl -n dex get secret dex-grafana-oauth >/dev/null 2>&1; then
  GRAFANA_OIDC_CLIENT_SECRET=$(kubectl -n dex get secret dex-grafana-oauth -o jsonpath='{.data.GRAFANA_OIDC_CLIENT_SECRET}' | base64 -d)
else
  GRAFANA_OIDC_CLIENT_SECRET="$(openssl rand -hex 32)"
fi
kubectl -n dex create secret generic dex-grafana-oauth \
  --from-literal=GRAFANA_OIDC_CLIENT_SECRET="$GRAFANA_OIDC_CLIENT_SECRET" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n monitoring create secret generic dex-grafana-oauth \
  --from-literal=GRAFANA_OIDC_CLIENT_SECRET="$GRAFANA_OIDC_CLIENT_SECRET" \
  --dry-run=client -o yaml | kubectl apply -f -

# Alertmanager Slack-webhook stand-in (Plan 4 Task T2S1 prework): on kind
# this is a PLACEHOLDER URL pointing at the in-cluster echo-receiver.
# Plan 5 Task 1 retargeted echo-receiver from namespace `monitoring` to
# `datalake-orchestration` (envs/prod/orchestration/templates/
# echo-receiver.yaml, values-gated `echoReceiver.enabled` -- true on kind
# per values-kind.yaml) -- this URL updated to match. Key name
# `webhook-url` matches environments/kind/infra/monitoring.yaml's
# `api_url_file` path verbatim.
kubectl -n monitoring get secret alertmanager-slack-webhook >/dev/null 2>&1 || \
  kubectl -n monitoring create secret generic alertmanager-slack-webhook \
    --from-literal=webhook-url="http://echo-receiver.datalake-orchestration.svc.cluster.local:8080/webhook"

# Plan 5 Task 4: the three tier Applications, mirroring the tenant
# topology -- same charts prod uses (envs/prod/<tier>), values-kind.yaml
# only. Namespaces already exist (above); no CreateNamespace=true on these
# (prod parity -- the platform owns namespace creation there too).
# The Applications hydrate `targetRevision: main` into `environments/kind` as
# committed; DATALAKE_REVISION / --no-s3 are applied here, to a copy piped to
# kubectl, never written back into environments/kind/apps/.
# All three go through ONE kubectl apply, as the original directory apply did,
# so they are created together. (Whether creation timing matters for the
# dropped-Application finding described below is NOT established: in the cold
# run the three were created 3s apart and storage was dropped although it
# existed 11s before the hydrator's commit.)
for f in environments/kind/apps/*.yaml; do
  sed -e "s|targetRevision: main$|targetRevision: ${DATALAKE_REVISION}|" \
      -e "s|targetBranch: environments/kind$|targetBranch: ${HYDRATED_BRANCH}|" \
      ${NO_S3:+-e "s|, values-kind-s3.yaml||"} \
      "$f"
  echo '---'
done | kubectl apply -f -

# Hydration check (2026-12-22 finding, kind-up cold run): the FIRST hydration
# into a brand-new hydrated branch -- which is what any DATALAKE_REVISION other
# than main starts with -- committed only some of the three tier Applications
# (observed: compute + orchestration, never storage; the commit-server's one
# request listed just those two paths and the repo-server never rendered
# storage's dry source). Cause not established. The hydrator then considers the
# branch hydrated for that dry commit and does not retry it, so the dropped
# Application sits at sync status Unknown ("app path does not exist") and the
# ExternalSecret waits below would burn their whole timeout on a state that
# cannot heal. Re-hydration on an EXISTING branch is not affected: every later
# commit on the revision branch re-hydrated all three. So: fail fast and say
# how to heal it -- push any new commit to the revision branch.
if [ "$DATALAKE_REVISION" != main ]; then
  i=0
  while true; do
    unknown=""
    for app in datalake-storage datalake-compute datalake-orchestration; do
      [ "$(kubectl -n argocd get application "$app" -o jsonpath='{.status.sync.status}' 2>/dev/null)" = Unknown ] && unknown="$unknown $app"
    done
    [ -z "$unknown" ] && break
    i=$((i + 1))
    if [ "$i" -gt 36 ]; then
      echo "FAIL: Application(s)${unknown} still at sync status Unknown after 6m: the Source Hydrator did not commit them into ${HYDRATED_BRANCH}."
      echo "      Push any new commit to ${DATALAKE_REVISION} (it re-hydrates all three) and rerun this script (it is idempotent)."
      exit 1
    fi
    sleep 10
  done
fi

# Warehouse bootstrap: idempotent, self-guards on lakekeeper Service
# readiness internally (Task 1) -- no separate wait needed here. Needs S3.
if [ -z "$NO_S3" ]; then
  hack/lakekeeper-warehouse.sh
else
  echo "skip hack/lakekeeper-warehouse.sh (--no-s3: no S3 for the warehouse; Lakekeeper still runs, without a warehouse)"
fi


# Ingest job env Secret (Plan 2 Task 3): the env-var contract consumed by
# ingest/src/alice_ingest/pipeline.py (_REQUIRED_ENV_VARS). PG_URL is read
# verbatim from the CNPG "-app" secret's `uri` key, now in namespace
# `datalake-storage` (Plan 5 Task 1). S3 creds come from minio-creds; the
# rest are static values matching hack/lakekeeper-warehouse.sh's
# endpoints, DNS names updated to the three-tier namespaces (Plan 5 Task
# 1). Plan 5 Task 3 moved this Secret onto a real ExternalSecret
# (namespace `datalake-orchestration`, envs/prod/orchestration/templates/
# external-secrets.yaml) resolving 11 named properties off a remote Secret
# `ingest-env` in eso-secret-source -- created here instead of directly in
# the target namespace.
#
# SITESONAR_LIMIT (independent-review finding, 2026-08-07, resolved):
# kind-only -- values-kind.yaml's `ingest.sitesonarLimit: "5"` is what
# makes the ExternalSecret's data: list request this 11th property at all
# (values-gated, `{{- if .Values.ingest.sitesonarLimit }}` --
# envs/prod/orchestration/templates/external-secrets.yaml); prod leaves
# sitesonarLimit unset, so prod's ExternalSecret never requests this
# property and the real unbounded backlog drain is untouched. Matches
# `alice_ingest.sitesonar._resolve_limit()`'s documented kind-only bound
# (sitesonar.py's module docstring) -- without it, a scheduled kind tick
# would attempt the real ~1740-file alimonitor.cern.ch backlog.
# Skipped in --no-s3 mode: the ingest CronWorkflows and this ExternalSecret are
# gated off there (orchestration `ingest.enabled`), and the S3 values need MinIO.
# The S3 key has a remote Secret of its own, `lake-s3`, as in production; the same
# ExternalSecret reads it. On every run, so that an older kind cluster gets it too.
if [ -z "$NO_S3" ]; then
  S3_ACCESS_KEY=$(kubectl -n minio get secret minio-creds -o jsonpath='{.data.rootUser}' | base64 -d)
  S3_SECRET_KEY=$(kubectl -n minio get secret minio-creds -o jsonpath='{.data.rootPassword}' | base64 -d)
  kubectl -n eso-secret-source create secret generic lake-s3 \
    --from-literal=access-key-id="$S3_ACCESS_KEY" \
    --from-literal=secret-access-key="$S3_SECRET_KEY" \
    --dry-run=client -o yaml | kubectl apply -f -
fi
if [ -n "$NO_S3" ]; then
  echo "skip ingest-env remote secret (--no-s3)"
elif kubectl -n eso-secret-source get secret ingest-env >/dev/null 2>&1; then
  echo "ingest-env remote secret already exists"
else
  i=0
  while ! kubectl -n datalake-storage get secret "${LANDING_DB}-app" >/dev/null 2>&1; do
    i=$((i + 1))
    [ "$i" -gt 60 ] && { echo "FAIL: ${LANDING_DB}-app secret not found after 5m"; exit 1; }
    sleep 5
  done
  PG_URL=$(kubectl -n datalake-storage get secret "${LANDING_DB}-app" -o jsonpath='{.data.uri}' | base64 -d)
  kubectl -n eso-secret-source create secret generic ingest-env \
    --from-literal=PG_URL="$PG_URL" \
    --from-literal=S3_ENDPOINT="http://minio.minio.svc:9000" \
    --from-literal=S3_BUCKET="${WAREHOUSE_BUCKET}/${WAREHOUSE_KEY_PREFIX}" \
    --from-literal=S3_REGION="local-01" \
    --from-literal=LAKEKEEPER_URI="http://lakekeeper.datalake-storage.svc:8181" \
    --from-literal=LAKEKEEPER_WAREHOUSE="default" \
    --from-literal=RETENTION_DAYS="14" \
    --from-literal=TRINO_URI="http://trino.datalake-compute.svc:8080" \
    --from-literal=SITESONAR_LIMIT="5"
  echo "ingest-env remote secret created"
fi

# Force an immediate ESO reconcile on the tier ExternalSecrets rather than
# waiting out refreshInterval: 1h (review guidance, Task 4) -- any
# annotation change on the ExternalSecret object bumps its resourceVersion,
# which is what actually triggers controller-runtime's watch-based
# reconcile; "force-sync" is not a special ESO-recognized keyword, just a
# self-documenting annotation name for this purpose. Then poll each
# resulting target Secret for existence before anything downstream
# (lakekeeper-warehouse.sh, when it ran above, self-guards on
# Lakekeeper's own Service readiness independently of this).
ES_PAIRS=("datalake-storage:lakekeeper-pg-encryption" "datalake-storage:${LANDING_RO_SECRET}" "datalake-compute:${LANDING_RO_SECRET}")
[ -z "$NO_S3" ] && ES_PAIRS+=("datalake-orchestration:ingest-env")
for pair in "${ES_PAIRS[@]}"; do
  ns=${pair%%:*}
  name=${pair##*:}
  kubectl -n "$ns" annotate externalsecret "$name" force-sync="$(date +%s)" --overwrite >/dev/null 2>&1 || true
done
for pair in "${ES_PAIRS[@]}"; do
  ns=${pair%%:*}
  name=${pair##*:}
  i=0
  until kubectl -n "$ns" get secret "$name" >/dev/null 2>&1; do
    i=$((i + 1))
    # 10m: the first sync of a freshly hydrated Application on a cold cluster
    # (hydrate -> render -> sync, behind slow image pulls) outlasts 5m.
    [ "$i" -gt 120 ] && { echo "FAIL: Secret $ns/$name never materialized from ExternalSecret $name after 10m"; exit 1; }
    sleep 5
  done
  echo "OK: Secret $ns/$name materialized via ExternalSecret"
done

echo "kind + ArgoCD (hydrator) + operators + platform ClusterSecretStore + 3 tier apps ready (revision=${DATALAKE_REVISION}, s3=$([ -n "$NO_S3" ] && echo none || echo minio))"
