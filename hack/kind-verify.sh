#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=lib/cluster-names.sh
. hack/lib/cluster-names.sh
# shellcheck source=lib/ingest-env.sh
. hack/lib/ingest-env.sh

# Modes (same switches as hack/kind-up.sh, which must have been run in the
# same mode):
#   --no-s3 (or KIND_NO_S3=1)  verify a kind cluster that runs WITHOUT object
#       storage (MinIO's images are gone upstream): no minio Application, no
#       warehouse / Iceberg / `lake` checks, no ingest-env. What it still
#       proves: both CNPG clusters healthy under their configured names; the
#       tuned PostgreSQL parameters are live (SHOW ... on the landing primary,
#       compared with the Cluster's own spec); the declarative `landing_ro`
#       role exists and Trino's `landing` catalog queries THROUGH it;
#       PodMonitors and alert job selectors match live `job` labels in
#       Prometheus; plus the platform checks both modes share (Argo CD
#       Applications, ESO round trip, Dex, Grafana, rules, Alertmanager ->
#       receiver, a manual Workflow). Run hack/seed-fixture.sh first (it needs
#       no S3) so the landing tables have rows to query.
#   DATALAKE_REVISION=<branch>  the branch the tier Applications hydrate from
#       (default main); the hydration gate compares against ITS head.
#
# No probe in this script pulls an image the harness does not already run:
# HTTP checks go through the API server's service proxy (kubectl get --raw)
# or `kubectl exec` into a pod that has the tool, not a throwaway
# curlimages/curl pod (an unpinned `latest`). Only the S3-mode warehouse
# probe still uses one.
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
echo "kind-verify: revision=${DATALAKE_REVISION} s3=$([ -n "$NO_S3" ] && echo none || echo minio) landing=${LANDING_DB} catalog=${CATALOG_DB}"

# svc_get <namespace> <service>:<port> <path[?query]>  -- GET through the API
# server's service proxy; body (or the server's error text) on stdout.
svc_get() { kubectl get --raw "/api/v1/namespaces/$1/services/$2/proxy$3" 2>&1; }
# prom_query <promql> -- instant query against kind's Prometheus (JSON).
prom_query() {
  local q
  q=$(python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$1")
  svc_get monitoring prometheus-operated:9090 "/api/v1/query?query=${q}"
}
# Dependency-first order (Task 8 review finding, carried forward through
# Plan 5 Task 4's rework): CRD-providing apps verify before their
# consumers. This ordering is NOT what makes convergence succeed --
# ArgoCD's automated selfHeal retries each Application independently
# until its CRDs exist, regardless of the order this script checks them
# in. It only makes the *verify loop* deterministic-ish: a CRD-provider is
# far more likely to already be Synced/Healthy by the time we poll it, so
# an early consumer poll doesn't spend its own 60x10s budget waiting on a
# dependency that was going to converge anyway.
#
# Plan 5 Task 4 rework: cloudnative-pg / external-secrets / dex /
# monitoring / minio / argo-workflows are the six kind-only Applications
# (environments/kind/infra/) that install what the platform provides for
# real in prod -- they provide CRDs (Cluster, ExternalSecret/
# ClusterSecretStore, ServiceMonitor/PodMonitor/PrometheusRule,
# CronWorkflow/Workflow) consumed by the three tier Applications
# (environments/kind/apps/) that replace the old single `datalake-kind`
# umbrella Application: datalake-storage, datalake-compute,
# datalake-orchestration -- checked last, in that dependency order
# (compute's Trino consumes storage's Lakekeeper + landing DB; both
# consume CNPG/External Secrets; orchestration consumes Argo Workflows'
# CRDs + external-secrets).
EXPECTED_APPS=(cloudnative-pg external-secrets dex monitoring minio argo-workflows datalake-storage datalake-compute datalake-orchestration)
if [ -n "$NO_S3" ]; then
  EXPECTED_APPS=(cloudnative-pg external-secrets dex monitoring argo-workflows datalake-storage datalake-compute datalake-orchestration)
fi
for app in "${EXPECTED_APPS[@]}"; do
  for i in $(seq 1 60); do
    sync=$(kubectl -n argocd get application "$app" -o jsonpath='{.status.sync.status}' 2>/dev/null || echo "")
    health=$(kubectl -n argocd get application "$app" -o jsonpath='{.status.health.status}' 2>/dev/null || echo "")
    [ "$sync" = "Synced" ] && [ "$health" = "Healthy" ] && { echo "OK: $app"; break; }
    [ "$i" = 60 ] && { echo "FAIL: $app sync=$sync health=$health"; exit 1; }
    sleep 10
  done
done

# Hard gate (Plan 5 Task 4; renamed `platform` -> `datalake` 2026-08-07,
# see environments/kind/infra/cluster-secret-store.yaml): the `datalake`
# ClusterSecretStore (environments/kind/infra/cluster-secret-store.yaml)
# must be Ready -- every one of the three tier Applications' ExternalSecret
# objects depends on it. hack/kind-up.sh already polls for this once at
# cluster-up time; re-asserted here as part of the acceptance run itself,
# not just the bootstrap script.
CSS_READY=$(kubectl get clustersecretstore datalake -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || echo "")
if [ "$CSS_READY" = "True" ]; then
  echo "OK: ClusterSecretStore datalake Ready"
else
  echo "FAIL: ClusterSecretStore datalake not Ready (status=$CSS_READY)"; exit 1
fi

# Hard gate (final review R1): "Synced" can be true against a STALE rendered
# branch if the commit-server stops pushing (e.g. push-credential loss) --
# every probe above and below would still pass while chart changes silently
# stop deploying. Assert the hydrator's last successful dry SHA matches
# origin/main's HEAD, for ALL THREE tier Applications (Plan 5 Task 4 --
# each tier hydrates its own envs/prod/<tier> path independently; a stale
# hydration on any one of the three is the same silent-drift risk the
# single-Application version of this gate caught). Right after a push,
# hydration takes ~1-2 min to catch up, so poll (every 15s, up to 300s)
# rather than checking once.
# `main` by default; DATALAKE_REVISION when testing a pushed branch (the
# Applications hydrate THAT branch, so its head is what drySHA must equal).
MAIN_SHA=$(git ls-remote origin "refs/heads/${DATALAKE_REVISION}" | cut -f1)
for app in datalake-storage datalake-compute datalake-orchestration; do
  for i in $(seq 1 20); do
    DRY_SHA=$(kubectl -n argocd get application "$app" -o jsonpath='{.status.sourceHydrator.lastSuccessfulOperation.drySHA}' 2>/dev/null || echo "")
    if [ -n "$MAIN_SHA" ] && [ "$DRY_SHA" = "$MAIN_SHA" ]; then
      echo "hydration current for $app (drySHA == origin/${DATALAKE_REVISION})"
      break
    fi
    [ "$i" = 20 ] && { echo "FAIL: $app hydrator stale or dead (drySHA=$DRY_SHA ${DATALAKE_REVISION}=$MAIN_SHA)"; exit 1; }
    sleep 15
  done
done
# Hard gate (Plan 4 Task T1S4, design D-Dex): the OIDC discovery endpoint
# must actually resolve -- proves Dex is up and correctly serving its
# issuer, not just that the Application rolled up Healthy (a Dex pod can be
# Running/Ready per its own k8s probes yet still be misconfigured in a way
# that only shows up when something actually queries the OIDC surface).
# Same create/poll/logs/delete throwaway-pod pattern as every other probe
# in this file (Task 2/3 review: a non-TTY `kubectl run --rm -i` can drop
# the attached stdout).
OIDC_DISCOVERY=$(svc_get dex dex:5556 /dex/.well-known/openid-configuration || true)
if echo "$OIDC_DISCOVERY" | grep -q '"issuer"' && echo "$OIDC_DISCOVERY" | grep -q '"authorization_endpoint"'; then
  echo "dex OIDC discovery endpoint resolves"
else
  echo "FAIL: dex OIDC discovery endpoint did not resolve (got: '$OIDC_DISCOVERY')"; exit 1
fi
# Hard gate (Plan 4 Task T1S4): Grafana must offer the Dex OAuth login
# option AND local-admin login/API access must keep working -- OIDC is
# additive on kind, not a replacement (see environments/kind/infra/
# monitoring.yaml's comment). Grafana's `/login` HTML embeds a bootData
# script tag containing `"oauth":{"generic_oauth":{...}}` once
# auth.generic_oauth.enabled is true (verified live against this cluster's
# actual rendered page, not assumed from docs) -- grep for the provider
# name set in that Application's grafana.ini (`"name":"Dex"`) rather than
# the bare string "generic_oauth", which also appears in unrelated static
# JS bundle references on the same page. Local-admin proof: the same
# Secret <release>-grafana admin-user/admin-password this Application
# already generates, hit against the real HTTP Basic auth `/api/user`
# endpoint.
GRAFANA_ADMIN_USER=$(kubectl -n monitoring get secret monitoring-grafana -o jsonpath='{.data.admin-user}' | base64 -d)
GRAFANA_ADMIN_PASSWORD=$(kubectl -n monitoring get secret monitoring-grafana -o jsonpath='{.data.admin-password}' | base64 -d)
# Probed from INSIDE the Grafana pod (its image is alpine: busybox wget +
# base64) rather than a curl pod -- the API-server proxy cannot carry the
# Basic-auth header the local-admin proof needs.
GRAFANA_PROBE_LOG=$(kubectl -n monitoring exec deploy/monitoring-grafana -c grafana -- sh -c "
  echo ===LOGIN_PAGE===
  wget -qO- http://localhost:3000/login
  echo ===LOCAL_ADMIN_API===
  wget -qO- --header \"Authorization: Basic \$(printf %s '$GRAFANA_ADMIN_USER:$GRAFANA_ADMIN_PASSWORD' | base64)\" http://localhost:3000/api/user
" 2>&1 || true)
if echo "$GRAFANA_PROBE_LOG" | grep -q '"name":"Dex"' && echo "$GRAFANA_PROBE_LOG" | grep -q '"login":"admin"'; then
  echo "grafana OIDC login option present + local-admin login/API still works"
else
  echo "FAIL: grafana OIDC/local-admin proof failed (got: '$GRAFANA_PROBE_LOG')"; exit 1
fi
# Hard gate (probe pattern per Task 2/3 reviews: soft `A && echo` falls through under set -e)
# Primary resolved via currentPrimary (Task 3 review Minor: never pin -1; failover breaks it)
# Namespace `datalake-storage` (Plan 5 Task 1 merged the old dedicated
# `lakekeeper`/`landing-db` namespaces into the storage tier's single
# namespace; Task 4 updated every probe below to follow).
# The clusters are named by values (production: `landing` / `catalog`; see
# hack/lib/cluster-names.sh) -- never the old mon-data / lakekeeper-db.
LK_PRIMARY=$(kubectl -n datalake-storage get cluster "$CATALOG_DB" -o jsonpath='{.status.currentPrimary}')
if kubectl -n datalake-storage wait "cluster/$CATALOG_DB" --for=condition=Ready --timeout=300s \
   && kubectl -n datalake-storage exec "$LK_PRIMARY" -c postgres -- psql -U postgres -Atc "SELECT 1" | grep -qx 1; then
  echo "$CATALOG_DB (Lakekeeper catalog DB) OK"
else
  echo "FAIL: $CATALOG_DB not Ready or not answering"; exit 1
fi
# Hard gate + primary-resolved pod (Task 3 review: never pin -1; failover breaks it)
MD_PRIMARY=$(kubectl -n datalake-storage get cluster "$LANDING_DB" -o jsonpath='{.status.currentPrimary}')
if kubectl -n datalake-storage wait "cluster/$LANDING_DB" --for=condition=Ready --timeout=300s \
   && kubectl -n datalake-storage exec "$MD_PRIMARY" -c postgres -- psql -U postgres -d mon_data -Atc "SHOW max_connections" | grep -qx 60; then
  echo "$LANDING_DB (landing DB) OK"
else
  echo "FAIL: $LANDING_DB not Ready or max_connections wrong"; exit 1
fi
# Hard gate (2026-12-22, the July design brief's tuning): every PostgreSQL
# parameter the CHART declares for the landing Cluster (the keys of
# `landingDb.parameters` in values.yaml/values-kind.yaml, plus max_connections)
# must be LIVE on the primary, with the value the live Cluster CR carries --
# so the check follows whatever each environment sets (kind's numbers differ
# from prod's, the parameter SET must match). The CR's spec also holds ~30
# operator-defaulted parameters (log_*, wal_*, ...) that are not ours and
# whose SHOW spelling differs ('false' vs 'off'); only our keys are compared.
# The brief's mandatory parameters must be present at all. synchronous_commit
# is off on the landing DB ONLY.
PG_SHOW() { kubectl -n datalake-storage exec "$1" -c postgres -- psql -U postgres -d "$2" -Atc "SHOW $3"; }
REQUIRED_PARAMS="shared_buffers effective_cache_size work_mem max_wal_size checkpoint_completion_target synchronous_commit autovacuum_max_workers autovacuum_vacuum_scale_factor"
OUR_PARAMS=$( { echo max_connections
  for f in envs/prod/storage/values.yaml envs/prod/storage/values-kind.yaml; do
    yq -r '(.landingDb.parameters // {}) | keys | .[]' "$f"
  done; } | sort -u)
DECLARED=$(kubectl -n datalake-storage get cluster "$LANDING_DB" -o json | OUR_PARAMS="$OUR_PARAMS" python3 -c '
import json, os, sys
ours = set(os.environ["OUR_PARAMS"].split())
for k, v in sorted(json.load(sys.stdin)["spec"].get("postgresql", {}).get("parameters", {}).items()):
    if k in ours:
        print(f"{k}={v}")')
for param in $REQUIRED_PARAMS; do
  echo "$DECLARED" | grep -q "^${param}=" || { echo "FAIL: $LANDING_DB's Cluster does not declare $param (the July brief requires it)"; exit 1; }
done
LIVE_REPORT=""
while IFS='=' read -r param want; do
  [ -z "$param" ] && continue
  got=$(PG_SHOW "$MD_PRIMARY" mon_data "$param")
  [ "$got" = "$want" ] || { echo "FAIL: $LANDING_DB $param declared '$want' but live '$got'"; exit 1; }
  LIVE_REPORT="${LIVE_REPORT}${param}=${got} "
done <<< "$DECLARED"
[ "$(PG_SHOW "$MD_PRIMARY" mon_data synchronous_commit)" = off ] || { echo "FAIL: $LANDING_DB synchronous_commit is not off"; exit 1; }
echo "landing DB tuned parameters live on $MD_PRIMARY: ${LIVE_REPORT}"
if kubectl -n datalake-storage get cluster "$CATALOG_DB" -o json | python3 -c 'import json,sys; sys.exit(0 if "synchronous_commit" in json.load(sys.stdin)["spec"].get("postgresql",{}).get("parameters",{}) else 1)'; then
  echo "FAIL: $CATALOG_DB overrides synchronous_commit (only the landing DB may)"; exit 1
fi
CATALOG_SC=$(PG_SHOW "$LK_PRIMARY" lakekeeper synchronous_commit)
[ "$CATALOG_SC" = on ] || { echo "FAIL: $CATALOG_DB synchronous_commit is '$CATALOG_SC', expected the default 'on'"; exit 1; }
echo "catalog DB keeps the durable default: synchronous_commit=$CATALOG_SC"
# Hard gate: the read-only role is declarative. CNPG reports it reconciled,
# it can log in and read everything but nothing else, and the Secret behind
# it is the ExternalSecret-materialised kubernetes.io/basic-auth one.
ROLES_JSON=$(kubectl -n datalake-storage get cluster "$LANDING_DB" -o jsonpath='{.status.managedRolesStatus}')
if ! echo "$ROLES_JSON" | grep -q "\"$LANDING_RO_ROLE\"" || echo "$ROLES_JSON" | grep -q cannotReconcile; then
  echo "FAIL: CNPG managedRolesStatus does not show $LANDING_RO_ROLE as reconciled: $ROLES_JSON"; exit 1
fi
ROLE_ROW=$(kubectl -n datalake-storage exec "$MD_PRIMARY" -c postgres -- psql -U postgres -d mon_data -Atc \
  "SELECT rolcanlogin, NOT rolsuper, pg_has_role(rolname, 'pg_read_all_data', 'member'), NOT has_table_privilege(rolname, 'pg_catalog.pg_class', 'INSERT') FROM pg_roles WHERE rolname = '$LANDING_RO_ROLE'")
[ "$ROLE_ROW" = "t|t|t|t" ] || { echo "FAIL: role $LANDING_RO_ROLE attributes wrong (login|not-superuser|pg_read_all_data|no-write): '$ROLE_ROW'"; exit 1; }
SECRET_TYPE=$(kubectl -n datalake-storage get secret "$LANDING_RO_SECRET" -o jsonpath='{.type}')
SECRET_RELOAD=$(kubectl -n datalake-storage get secret "$LANDING_RO_SECRET" -o jsonpath='{.metadata.labels.cnpg\.io/reload}')
SECRET_USER=$(kubectl -n datalake-storage get secret "$LANDING_RO_SECRET" -o jsonpath='{.data.username}' | base64 -d)
{ [ "$SECRET_TYPE" = kubernetes.io/basic-auth ] && [ "$SECRET_RELOAD" = true ] && [ "$SECRET_USER" = "$LANDING_RO_ROLE" ]; } \
  || { echo "FAIL: datalake-storage/$LANDING_RO_SECRET is type=$SECRET_TYPE reload=$SECRET_RELOAD username=$SECRET_USER"; exit 1; }
echo "declarative role $LANDING_RO_ROLE OK (reconciled by CNPG, login + pg_read_all_data, read-only; Secret $LANDING_RO_SECRET is basic-auth with cnpg.io/reload)"
git fetch origin 'refs/heads/environments/*:refs/remotes/origin/environments/*' 2>/dev/null || true
# Hard gate (Task 2 review finding): a bare `A && B` under set -e falls through
# on non-match, and the final success echo would still run.
if git ls-remote --heads origin | grep -q "refs/heads/${HYDRATED_BRANCH}\$"; then
  echo "hydrated branch ${HYDRATED_BRANCH} exists"
else
  echo "FAIL: hydrated branch ${HYDRATED_BRANCH} missing on origin"; exit 1
fi
# Hard gate (Task 4 review Critical, carried forward): harness-provisioned
# secrets must exist -- ArgoCD once pruned one after it left the chart;
# verify they survive reconciliation. Plan 5 Task 3/4: all three are now
# ExternalSecret-sourced (envs/prod/<tier>/templates/external-secrets.yaml)
# against the `datalake` ClusterSecretStore (renamed from `platform`
# 2026-08-07), not hack/kind-up.sh-created
# plain Secrets -- checking for the resulting TARGET Secret in each tier's
# namespace proves the whole ESO round-trip (remote Secret in
# eso-secret-source -> ClusterSecretStore -> ExternalSecret -> target
# Secret) actually worked, not just that the harness wrote the remote
# side.
SECRET_PAIRS=("datalake-storage:lakekeeper-pg-encryption" "datalake-storage:${LANDING_RO_SECRET}" "datalake-compute:${LANDING_RO_SECRET}")
[ -z "$NO_S3" ] && SECRET_PAIRS+=("datalake-orchestration:ingest-env")
for pair in "${SECRET_PAIRS[@]}"; do
  ns=${pair%%:*}
  name=${pair##*:}
  if kubectl -n "$ns" get secret "$name" >/dev/null 2>&1; then
    echo "$ns/$name secret present (ExternalSecret round-trip OK)"
  else
    echo "FAIL: $ns/$name secret missing"; exit 1
  fi
done
# Hard gate: the probe must actually gate (Task 2/3 review pattern). A 4xx on the
# unconfigured-warehouse query is acceptable proof of liveness; connection failure is not.
# Goes through the API server's service proxy (svc_get) instead of a curl pod: a proxy
# failure to reach the pod surfaces as ServiceUnavailable/Timeout/"no endpoints", while
# an upstream 4xx comes back as an `Error from server (BadRequest|NotFound|...)` or a body.
REST_OUT=$(svc_get datalake-storage lakekeeper:8181 '/catalog/v1/config?warehouse=none' || true)
if [ -n "$REST_OUT" ] && ! echo "$REST_OUT" | grep -qiE 'ServiceUnavailable|no endpoints|connection refused|dial tcp|timeout|InternalError'; then
  echo "lakekeeper REST endpoint reachable"
else
  echo "FAIL: lakekeeper REST endpoint unreachable (got: '$REST_OUT')"; exit 1
fi
if [ -z "$NO_S3" ]; then
# Hard gate (Task 1, Plan 2): the `default` warehouse must exist -- proves
# hack/lakekeeper-warehouse.sh actually ran and Lakekeeper accepted the
# MinIO-backed storage profile, not just that the REST endpoint answers.
# Same create/poll/logs/delete pattern as the probe above.
kubectl -n datalake-storage delete pod warehouse-probe --ignore-not-found >/dev/null 2>&1
kubectl -n datalake-storage run warehouse-probe --restart=Never --image=curlimages/curl \
  --labels=datalake.agh.edu.pl/lake-client=true -- \
  sh -c 'curl -s -H "Authorization: Bearer dummy" http://lakekeeper.datalake-storage.svc:8181/management/v1/warehouse' >/dev/null
for i in $(seq 1 30); do
  phase=$(kubectl -n datalake-storage get pod warehouse-probe -o jsonpath='{.status.phase}' 2>/dev/null || echo "")
  { [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ]; } && break
  sleep 2
done
WH_LIST=$(kubectl -n datalake-storage logs warehouse-probe 2>/dev/null || echo "")
kubectl -n datalake-storage delete pod warehouse-probe --ignore-not-found >/dev/null 2>&1
if echo "$WH_LIST" | grep -q '"name":"default"'; then
  echo "lakekeeper warehouse 'default' present"
else
  echo "FAIL: lakekeeper warehouse 'default' not found (got: '$WH_LIST')"; exit 1
fi
else
  echo "skip warehouse probe (--no-s3: no warehouse without S3)"
fi
# Hard gate (probe pattern per Task 2/3 reviews). Queried through the API
# server's service proxy against `prometheus-operated` -- the
# prometheus-operator's own fixed-name headless Service for every Prometheus
# it manages (NOT the chart-release-derived Service/STS name, which "can
# change"; `prometheus-operated` needs no label discovery at all). Not an
# `kubectl exec ... wget` INTO the prometheus container (Plan 5 Task 4
# finish, live-caught 2026-08-06): the 88.1.5 chart's default Prometheus
# image is `v3.13.2-distroless` -- no shell, no wget -- and not a curl pod
# either (2026-12-22: no image the harness does not already run).
# Extended (Plan 2 Task 5): also asserts WorkflowFailed (the `datalake-
# pipeline` PrometheusRule group, envs/prod/orchestration/templates/
# datalake-alerts.yaml) loaded alongside the original `datalake` group's
# LandingDBXidAgeHigh (envs/prod/storage/templates/datalake-alerts.yaml,
# Plan 5 Task 1 split these into two PrometheusRule objects, one per
# tier) -- proves BOTH tiers' rules hydrated, not just whichever happened
# to already be present. (The CronWorkflow staleness alerts stay rendered
# in --no-s3 mode: they select a series that does not exist yet and cannot
# fire.)
RULES_JSON=""
for i in $(seq 1 30); do
  RULES_JSON=$(svc_get monitoring prometheus-operated:9090 /api/v1/rules || true)
  echo "$RULES_JSON" | grep -q LandingDBXidAgeHigh && echo "$RULES_JSON" | grep -q WorkflowFailed && break
  sleep 10
done
if echo "$RULES_JSON" | grep -q LandingDBXidAgeHigh && echo "$RULES_JSON" | grep -q WorkflowFailed \
   && echo "$RULES_JSON" | grep -q ExternalSecretNotReady && echo "$RULES_JSON" | grep -q WorkflowChronicFailure \
   && echo "$RULES_JSON" | grep -q IcebergMaintenanceStale; then
  echo "alert rules loaded (datalake + datalake-pipeline groups, incl. ExternalSecretNotReady/WorkflowChronicFailure/IcebergMaintenanceStale)"
else
  echo "FAIL: datalake alert rules not loaded in Prometheus (one or more of LandingDBXidAgeHigh/WorkflowFailed/ExternalSecretNotReady/WorkflowChronicFailure/IcebergMaintenanceStale missing, or the probe itself failed -- got: '$RULES_JSON')"; exit 1
fi

# Hard gate (Plan 5 Task 4 -- brief: "Live-verify the CNPG `job` label
# claim... query Prometheus for cnpg_pg_replication_streaming_replicas and
# confirm the job label really has that shape. Report the actual label
# values."), extended 2026-12-22 for the renamed clusters. The alert exprs in
# envs/prod/storage/templates/datalake-alerts.yaml select
# job="datalake-storage/<cluster>"; prometheus-operator's default
# job-relabeling for a PodMonitor-derived target is `<namespace>/<podmonitor-
# name>` (NOT an identity the CNPG exporter itself sets), so that shape
# holds ONLY because each PodMonitor (templates/monitoring.yaml) is named
# after its CNPG Cluster -- both come from the same value
# (landingDb.name / lakekeeperDb.name), and this gate proves it live:
#   1. both PodMonitors exist under the cluster names, and both clusters'
#      targets are scraped (up == 1) with the expected job labels;
#   2. EVERY job="..." selector in the live PrometheusRule matches live
#      series: each alert expression's `metric{selector}` is queried and must
#      return data (the comparison operators are stripped -- a healthy
#      cluster should not fire, but the selector must see it).
# Scrape takes up to a couple of minutes after the Cluster is Ready, so poll.
for name in "$LANDING_DB" "$CATALOG_DB"; do
  kubectl -n datalake-storage get podmonitor "$name" >/dev/null 2>&1 \
    || { echo "FAIL: PodMonitor $name missing in datalake-storage (PodMonitor name == Cluster name is what makes job=datalake-storage/$name)"; exit 1; }
done
OBSERVED_JOBS=""
for i in $(seq 1 36); do
  UP_JSON=$(prom_query 'up{namespace="datalake-storage"}' || true)
  OBSERVED_JOBS=$(echo "$UP_JSON" | grep -oE '"job":"[^"]*"' | sort -u | tr '\n' ' ')
  if echo "$UP_JSON" | python3 -c '
import json, sys
want = {f"datalake-storage/{n}" for n in sys.argv[1:]}
try:
    series = json.load(sys.stdin)["data"]["result"]
except Exception:
    sys.exit(1)
up = {s["metric"].get("job") for s in series if s["value"][1] == "1"}
sys.exit(0 if want <= up else 1)' "$LANDING_DB" "$CATALOG_DB"; then
    break
  fi
  [ "$i" = 36 ] && { echo "FAIL: Prometheus is not scraping both CNPG clusters as job=datalake-storage/$LANDING_DB and datalake-storage/$CATALOG_DB -- observed up{} job labels: ${OBSERVED_JOBS:-<none>}"; exit 1; }
  sleep 10
done
echo "CNPG job-label live-verification -- up{namespace=datalake-storage} job label values: ${OBSERVED_JOBS}"
ALERT_SELECTORS=$(kubectl -n datalake-storage get prometheusrule datalake-alerts -o json | python3 -c '
import json, re, sys
for group in json.load(sys.stdin)["spec"]["groups"]:
    for rule in group["rules"]:
        for sel in re.findall(r"\w+\{[^}]*\}", rule["expr"]):
            print(sel)' | sort -u)
[ -n "$ALERT_SELECTORS" ] || { echo "FAIL: found no metric selectors in the live datalake-alerts PrometheusRule"; exit 1; }
CHECKED_SELECTORS=0
while IFS= read -r selector; do
  [ -z "$selector" ] && continue
  for i in $(seq 1 30); do
    if prom_query "$selector" | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(1)
sys.exit(0 if d.get("status") == "success" and d["data"]["result"] else 1)'; then
      break
    fi
    [ "$i" = 30 ] && { echo "FAIL: alert selector $selector matches NO live series -- the alert can never fire (observed up{} jobs: ${OBSERVED_JOBS})"; exit 1; }
    sleep 10
  done
  CHECKED_SELECTORS=$((CHECKED_SELECTORS + 1))
  echo "  alert selector matches live series: $selector"
done <<< "$ALERT_SELECTORS"
echo "CONFIRMED: PodMonitors ${LANDING_DB} and ${CATALOG_DB} are scraped as job=datalake-storage/<cluster>, and all ${CHECKED_SELECTORS} alert selectors in datalake-alerts match live series."

# Hard gate (Plan 4 Task T2S1 prework): fire a synthetic always-firing
# PrometheusRule end-to-end through the real pipeline -- Prometheus evals it
# -> Alertmanager groups/routes it to the `slack-datalake` receiver -> the
# receiver POSTs to echo-receiver -> the POST body lands in `kubectl logs`.
# Proves the whole chain environments/kind/infra/monitoring.yaml wires
# (route group_by/group_wait, the `slack-datalake` receiver, the
# Secret-mounted api_url_file) actually works, not just that each piece's
# config parses. echo-receiver itself now lives in namespace
# `datalake-orchestration` (Plan 5 Task 1 retargeted it out of
# `monitoring`, envs/prod/orchestration/templates/echo-receiver.yaml) --
# the PrometheusRule/Alertmanager side of this probe stays in `monitoring`
# (still kind-only, unmoved). Throwaway PrometheusRule + probe pod, same
# create/verify/delete pattern as every other probe in this file; removed
# unconditionally on the way out (trap) so a failed gate doesn't leave a
# permanent always-firing alert behind.
SYNTH_RULE_CLEANUP() { kubectl -n monitoring delete prometheusrule kind-verify-synthetic-alert --ignore-not-found >/dev/null 2>&1; }
trap SYNTH_RULE_CLEANUP EXIT
kubectl -n monitoring apply -f - <<'RULEYAML'
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: kind-verify-synthetic-alert
  namespace: monitoring
  # Required since Plan 5 Task 4 made kind mirror the tenant Prometheus,
  # whose ruleSelector adopts ONLY `release: monitoring` rules
  # (environments/kind/infra/monitoring.yaml): without the label Prometheus
  # never loads this rule and the gate below can never pass (found
  # 2026-12-22 -- this gate had no label since it was written, before the
  # selector existed).
  labels: {release: monitoring}
spec:
  groups:
    - name: kind-verify-synthetic
      rules:
        - alert: KindVerifySyntheticAlert
          expr: vector(1) > 0
          labels: {severity: warning}
          annotations: {summary: "kind-verify synthetic alert -- always firing, removed at the end of this gate"}
RULEYAML
# group_wait (30s) + a Prometheus eval cycle + Alertmanager's own dispatch
# need real wall-clock time before the receiver actually POSTs -- poll the
# echo-receiver pod's logs rather than a single fixed sleep.
ECHO_POD=""
for i in $(seq 1 30); do
  ECHO_POD=$(kubectl -n datalake-orchestration get pod -l app=echo-receiver -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
  [ -n "$ECHO_POD" ] && [ "$(kubectl -n datalake-orchestration get pod "$ECHO_POD" -o jsonpath='{.status.phase}' 2>/dev/null)" = "Running" ] && break
  sleep 5
done
[ -z "$ECHO_POD" ] && { echo "FAIL: echo-receiver pod not found/Running"; exit 1; }
SYNTH_OK=""
for i in $(seq 1 24); do
  ECHO_LOG=$(kubectl -n datalake-orchestration logs "$ECHO_POD" 2>/dev/null || echo "")
  if echo "$ECHO_LOG" | grep -q KindVerifySyntheticAlert; then
    SYNTH_OK=1
    break
  fi
  sleep 10
done
if [ -n "$SYNTH_OK" ] && echo "$ECHO_LOG" | grep -q 'datalake-alerts'; then
  echo "synthetic alert reached echo-receiver end-to-end (route/group/receiver pipeline OK)"
else
  echo "FAIL: synthetic alert never reached echo-receiver (Alertmanager route/receiver pipeline broken) -- last echo-receiver log:"
  echo "$ECHO_LOG"
  exit 1
fi
SYNTH_RULE_CLEANUP
trap - EXIT
# Manual Workflow run using the same image the CronWorkflow uses (Task 7) --
# the CronWorkflow itself ticks every 6h on kind (values-kind.yaml); this
# proves the pipeline-runner SA + RBAC + digest-pinned image actually
# execute a workflow, without waiting for a scheduled tick. Namespace
# `datalake-orchestration` (Plan 5 Task 1 retargeted every CronWorkflow/
# Workflow object + the pipeline-runner SA/RBAC out of the old umbrella
# chart's `argo-workflows` namespace).
# Task 8 review finding (Task 7 concern #1): querying items[-1] sorted by
# creationTimestamp is racy -- a cron tick landing inside the 30s sleep below
# can make the newest workflow the scheduled one (possibly still Running),
# producing a spurious FAIL. Capture the created object's own name via
# `create -o name` and query exactly that workflow instead.
WF_NAME=$(kubectl -n datalake-orchestration create -o name -f - <<EOF
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata: {generateName: hello-manual-}
spec:
  serviceAccountName: pipeline-runner
  entrypoint: main
  ttlStrategy: {secondsAfterCompletion: 3600}
  templates:
    - name: main
      container: {image: $(kubectl -n datalake-orchestration get cronworkflow hello -o jsonpath='{.spec.workflowSpec.templates[0].container.image}'), command: [sh, -c, "echo verify"]}
EOF
)
sleep 30
# Hard gate (probe pattern per Task 2/3 reviews) -- queries the exact
# workflow created above, immune to concurrent cron ticks.
if kubectl -n datalake-orchestration get "$WF_NAME" -o jsonpath='{.status.phase}' | grep -q Succeeded; then
  echo "workflow execution OK"
else
  echo "FAIL: manual verification workflow did not succeed"; exit 1
fi
if [ -z "$NO_S3" ]; then
# Hard gate (Plan 2 Task 3): Iceberg contents probe. Everything above proves
# infrastructure is up; this proves data actually flowed fixture-PostgreSQL
# -> dlt -> Lakekeeper/Iceberg/MinIO end to end. Depends on hack/seed-
# fixture.sh + hack/run-ingest-once.sh having been run first (Task 3's
# acceptance sequence: seed -> run-ingest-once (x2) -> kind-verify) -- this
# gate does not run them itself, it only asserts their result persisted.
#
# Runs the ingest image's own `python -c` (brief Step 4) as a throwaway pod,
# with the nightly's env and Secret ingest-env so it authenticates to
# Lakekeeper/MinIO exactly like the real ingestion Workflow (same flat-key
# iceberg_catalog_config dict trap applies here -- see
# ingest/src/alice_ingest/pipeline.py's configure_dlt() docstring and
# research/2026-07-12_dlt-iceberg-lakekeeper-api-verification.md).
#
# Verified empirically against this cluster in Task 3, not from memory/docs:
#   `catalog.load_table(...).scan().count()` IS a valid direct call on the
#   pinned pyiceberg (0.11.1, resolved via dlt[pyiceberg]==1.28.2) -- no
#   to_arrow().num_rows fallback needed.
#
# LPM casing assertion (review fix, Task 3 -- design spec section 4,
# deliverables/2026-07-12-datalake-v2-design.md: "Fixed at ingestion rather
# than in the consumer: ... LPMPassName/LPMPASSNAME casing"). Before the
# fix, dlt's naming convention did NOT collapse the two casings on its own:
# the mixed-case fixture value `LPMPassName` has a detectable camelCase
# boundary and normalized to `jdl__lpm_pass_name`, while all-caps
# `LPMPASSNAME` has no boundary to split and normalized to
# `jdl__lpmpassname` -- two real, distinct columns, which is the split-key
# regression the spec mandates fixing. ingest/src/alice_ingest/jdl.py now
# coalesces both casings into the canonical `LPMPassName` key BEFORE dlt
# ever sees the record, so post-fix only `jdl__lpm_pass_name` should exist.
# This gate now asserts BOTH sides: the merged column present AND the
# split-casing column absent, so a regression in either direction (merge
# stops working, or a future dlt/schema change reintroduces the split)
# fails the gate rather than passing silently.
# Plan 5 Task 1/4: image source moved from the deleted `chart/values.yaml`
# to `envs/prod/orchestration/values.yaml`.
INGEST_IMAGE=$(yq -r '.images.ingest' envs/prod/orchestration/values.yaml)
INGEST_ENV=$(ingest_env)
kubectl -n datalake-orchestration delete pod iceberg-contents-probe --ignore-not-found >/dev/null 2>&1
cat <<PODYAML | kubectl -n datalake-orchestration apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: iceberg-contents-probe
  labels: {datalake.agh.edu.pl/lake-client: "true"}
spec:
  restartPolicy: Never
  containers:
    - name: probe
      image: $INGEST_IMAGE
      envFrom:
        - secretRef: {name: ingest-env}
      env: $INGEST_ENV
      command:
        - python
        - -c
        - |
          import os, sys
          from pyiceberg.catalog import load_catalog
          warehouse = os.environ["LAKEKEEPER_WAREHOUSE"]
          catalog = load_catalog(
              warehouse,
              **{
                  "uri": os.environ["LAKEKEEPER_URI"].rstrip("/") + "/catalog",
                  "type": "rest",
                  "warehouse": warehouse,
                  "header.X-Iceberg-Access-Delegation": "vended-credentials",
                  "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
                  "s3.endpoint": os.environ["S3_ENDPOINT"],
                  "s3.access-key-id": os.environ["S3_ACCESS_KEY"],
                  "s3.secret-access-key": os.environ["S3_SECRET_KEY"],
                  "s3.region": os.environ.get("S3_REGION", "local-01"),
              },
          )
          n = catalog.load_table("alice.job_info").scan().count()
          print(f"job_info count={n}")
          if n < 900:
              print(f"FAIL: job_info count {n} < 900")
              sys.exit(1)
          cols = [f.name for f in catalog.load_table("alice.mon_jdls_parsed").schema().fields]
          print("mon_jdls_parsed columns:", cols)
          if "jdl__lpm_pass_name" not in cols:
              print("FAIL: missing merged JDL column jdl__lpm_pass_name")
              sys.exit(1)
          if "jdl__lpmpassname" in cols:
              print("FAIL: split-casing column jdl__lpmpassname present (LPM casing merge regression)")
              sys.exit(1)
          # Final-review N3: mon_jdls's JDL list fields (e.g. Packages) must
          # land as VALUE columns, not spin off dlt child tables -- the ML
          # consumer's data contract expects Packages as a column
          # (pipeline.py's build_mon_jdls_resource(), max_table_nesting=1).
          # Assert BOTH sides, same regression-proof shape as the LPM
          # casing check above: the value column present, AND no child
          # table of mon_jdls_parsed exists at all in the catalog.
          if "jdl__packages" not in cols:
              print("FAIL: missing jdl__packages value column (max_table_nesting regression)")
              sys.exit(1)
          alice_tables = [".".join(t) for t in catalog.list_tables("alice")]
          child_tables = [t for t in alice_tables if t.startswith("alice.mon_jdls_parsed__")]
          if child_tables:
              print(f"FAIL: mon_jdls_parsed child table(s) present (max_table_nesting regression): {child_tables}")
              sys.exit(1)
          print("iceberg-contents-probe: OK")
PODYAML
phase=""
for i in $(seq 1 30); do
  phase=$(kubectl -n datalake-orchestration get pod iceberg-contents-probe -o jsonpath='{.status.phase}' 2>/dev/null || echo "")
  { [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ]; } && break
  sleep 5
done
PROBE_LOG=$(kubectl -n datalake-orchestration logs iceberg-contents-probe 2>/dev/null || echo "")
kubectl -n datalake-orchestration delete pod iceberg-contents-probe --ignore-not-found >/dev/null 2>&1
echo "$PROBE_LOG"
if [ "$phase" = "Succeeded" ] && echo "$PROBE_LOG" | grep -q "iceberg-contents-probe: OK"; then
  echo "iceberg contents OK (job_info >=900 rows, mon_jdls_parsed jdl__lpm_pass_name present and jdl__lpmpassname absent, jdl__packages column present and no mon_jdls_parsed__* child tables)"
else
  echo "FAIL: iceberg-contents-probe phase=$phase"; exit 1
fi
# Hard gate (Plan 3 Task 1): Trino query probes. Everything above proves the
# lakehouse (Iceberg/Lakekeeper/MinIO) and the landing DB are
# each independently correct; this proves Trino's SQL layer actually
# federates both -- `lake.alice.job_info` (Iceberg REST catalog, vended
# creds) and `landing.public.job_info` (PostgreSQL connector, the
# `landing_ro` read-only role the landing Cluster creates declaratively). Namespace
# `datalake-compute` (Plan 5 Task 1 retargeted Trino out of the old
# umbrella chart's dedicated `trino` namespace).
#
# Reuses the ingest image (already resolved above as $INGEST_IMAGE) rather
# than curlimages/curl: the Trino REST client protocol
# (https://trino.io/docs/current/develop/client-protocol.html) requires
# following `nextUri` across possibly-several polls before `data` appears
# (state QUEUED/RUNNING -> FINISHED), which is impractical to parse
# reliably with grep/sed the way the simpler single-shot lakekeeper probes
# above do -- the ingest image already ships `requests` (pinned, no new
# dep, same library Task 2's Trino client will reuse). No envFrom secret
# needed: the probe is a plain Trino SQL client hitting the coordinator's
# HTTP API with an arbitrary X-Trino-User header -- Trino itself holds the
# landing-ro credentials server-side via envFrom + `${ENV:...}` (see
# envs/prod/compute/values.yaml's `envFrom`), the querying client never
# sees them.
kubectl -n datalake-compute delete pod trino-query-probe --ignore-not-found >/dev/null 2>&1
cat <<PODYAML | kubectl -n datalake-compute apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: trino-query-probe
  labels: {datalake.agh.edu.pl/lake-client: "true"}
spec:
  restartPolicy: Never
  containers:
    - name: probe
      image: $INGEST_IMAGE
      command:
        - python
        - -c
        - |
          import sys, time
          import requests

          TRINO = "http://trino.datalake-compute.svc:8080"
          HEADERS = {"X-Trino-User": "kind-verify", "Content-Type": "text/plain"}

          def run_query(sql, attempts=20, delay=15):
              last_err = None
              for attempt in range(1, attempts + 1):
                  try:
                      resp = requests.post(f"{TRINO}/v1/statement", data=sql, headers=HEADERS, timeout=30)
                      resp.raise_for_status()
                      result = resp.json()
                      rows = []
                      while True:
                          if "error" in result:
                              raise RuntimeError(f"query error: {result['error']}")
                          rows.extend(result.get("data") or [])
                          next_uri = result.get("nextUri")
                          if not next_uri:
                              return rows
                          time.sleep(1)
                          resp = requests.get(next_uri, timeout=30)
                          resp.raise_for_status()
                          result = resp.json()
                  except Exception as exc:  # noqa: BLE001 -- coordinator may still be warming up
                      last_err = exc
                      print(f"query attempt {attempt}/{attempts} failed: {exc}; retrying in {delay}s")
                      time.sleep(delay)
              raise RuntimeError(f"query never succeeded after {attempts} attempts: {last_err}")

          # Hard gate (Plan 5 Task 4 -- brief: relax from an exact set to
          # "lake and landing are present, AND nothing appears outside the
          # allowlist {lake, landing, system, tpch, tpcds}"). NOTE: no
          # backtick characters in this comment block, same reason as the
          # note further down this same unquoted heredoc -- see that note.
          #
          # Honest scope (Task 4 finish, review correction -- this
          # replaces an earlier version of this comment that claimed the
          # gate "passes either way" / "does not assume one outcome"):
          # this script only ever renders envs/prod/compute with -f
          # values.yaml -f values-kind.yaml (hack/kind-up.sh) -- it is a
          # kind-only gate, not one exercised against a lake-disabled
          # render. On that render the lake catalog is ALWAYS configured
          # (values-kind.yaml's own trino.catalogs.lake block), which is
          # why REQUIRED_CATALOGS hardcodes it below. A genuinely
          # lake-absent render would fail the missing-catalog check
          # immediately -- but the lake.*/lake.contract.* queries further
          # down this same probe are NOT guarded by a "lake present"
          # branch of their own; they assume the lake catalog
          # unconditionally, so a lake-absent render that somehow got past
          # the missing-catalog check would burn run_query()'s full
          # 20x15s retry budget on each of those queries before failing,
          # not fail fast. Not given a real conditional branch (accepted,
          # not fought): kind is this script's only target and always
          # configures lake, so that failure mode is unreachable in
          # practice, not a live gap.
          #
          # ALLOWED_CATALOGS admits tpch/tpcds/system as harmless extras
          # (inert synthetic connectors with no I/O or credentials / a
          # Trino runtime built-in) -- not because they are expected to
          # appear. Reason they don't, corrected 2026-08-06 (an earlier
          # version of this comment claimed a SECOND -f file touching the
          # trino: block was required; that read is wrong): the actual
          # threshold for Helm's dependency-values coalescing to honor
          # values.yaml's tpch/tpcds null deletions is any explicit -f at
          # all vs relying on helm template's own auto-loaded values.yaml
          # -- -f values.yaml alone already deletes them (see
          # envs/prod/compute/values.yaml's catalogs: comment for the full
          # three-way reproduction); kind's second file (values-kind.yaml)
          # only adds lake, it plays no part in the deletion. So kind's
          # actual rendered catalog set is
          # {lake, landing, system}, no demo catalogs -- the allowlist
          # tolerates them anyway as insurance against this mechanism,
          # not evidence they're expected.
          ALLOWED_CATALOGS = {"lake", "landing", "system", "tpch", "tpcds"}
          REQUIRED_CATALOGS = {"lake", "landing"}
          catalog_rows = run_query("SHOW CATALOGS")
          catalogs = sorted(row[0] for row in catalog_rows)
          catalogs_set = set(catalogs)
          print(f"SHOW CATALOGS -> {catalogs}")
          missing = REQUIRED_CATALOGS - catalogs_set
          unexpected = catalogs_set - ALLOWED_CATALOGS
          if missing or unexpected:
              print(
                  f"FAIL: SHOW CATALOGS returned {catalogs} -- missing required "
                  f"{sorted(missing)}, unexpected outside the allowlist "
                  f"{sorted(unexpected)} (allowlist: {sorted(ALLOWED_CATALOGS)})"
              )
              sys.exit(1)

          lake_rows = run_query("SELECT count(*) FROM lake.alice.job_info")
          lake_count = lake_rows[0][0]
          print(f"lake.alice.job_info count={lake_count}")
          if lake_count < 900:
              print(f"FAIL: lake.alice.job_info count {lake_count} < 900")
              sys.exit(1)

          landing_rows = run_query("SELECT count(*) FROM landing.public.job_info")
          print(f"landing.public.job_info count={landing_rows[0][0]}")

          # Hard gate (Plan 3 Task 2): the lake.contract schema's views
          # actually select -- proves alice-ingest apply-views ran and the
          # dtypes-contract column spellings (contract_columns.py) resolve
          # against the live dlt-normalized columns, not just that the DDL
          # parsed. Named columns per the brief's acceptance line; count
          # parity against job_info (the same representative table the
          # probe above already counted) proves the view is not silently
          # dropping/duplicating rows relative to its base table.
          # NOTE: no backtick characters in this comment block -- this whole
          # pod spec lives inside an UNQUOTED cat <<PODYAML heredoc (needed
          # for $INGEST_IMAGE to expand), so a backtick here would be
          # evaluated by bash as command substitution before the YAML is
          # ever emitted (verified live: caused spurious "command not
          # found" stderr noise in this script's own output -- harmless to
          # the JSON/YAML payload itself since it substitutes to empty
          # string inside a Python comment, but wrong and worth avoiding).
          contract_rows = run_query(
              'SELECT "LPMPassName", "TTL", "Packages" '
              'FROM lake.contract.mon_jdls_parsed LIMIT 5'
          )
          print(f"lake.contract.mon_jdls_parsed sample rows={len(contract_rows)}")
          if not contract_rows:
              print(
                  "FAIL: lake.contract.mon_jdls_parsed returned no rows for "
                  "LPMPassName/TTL/Packages -- has alice-ingest apply-views run?"
              )
              sys.exit(1)

          contract_job_info_count = run_query("SELECT count(*) FROM lake.contract.job_info")[0][0]
          print(f"lake.contract.job_info count={contract_job_info_count}")
          if contract_job_info_count != lake_count:
              print(
                  f"FAIL: lake.contract.job_info count {contract_job_info_count} "
                  f"!= lake.alice.job_info count {lake_count}"
              )
              sys.exit(1)

          print("trino-query-probe: OK")
PODYAML
phase=""
for i in $(seq 1 60); do
  phase=$(kubectl -n datalake-compute get pod trino-query-probe -o jsonpath='{.status.phase}' 2>/dev/null || echo "")
  { [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ]; } && break
  sleep 10
done
TRINO_PROBE_LOG=$(kubectl -n datalake-compute logs trino-query-probe 2>/dev/null || echo "")
kubectl -n datalake-compute delete pod trino-query-probe --ignore-not-found >/dev/null 2>&1
echo "$TRINO_PROBE_LOG"
if [ "$phase" = "Succeeded" ] && echo "$TRINO_PROBE_LOG" | grep -q "trino-query-probe: OK"; then
  echo "trino query probes OK (SHOW CATALOGS within the allowlist and covering lake+landing, lake.alice.job_info >=900 rows, landing.public.job_info SELECT succeeds, lake.contract.mon_jdls_parsed LPMPassName/TTL/Packages return data, lake.contract.job_info count matches lake.alice.job_info)"
else
  echo "FAIL: trino-query-probe phase=$phase"; exit 1
fi
else
  # --no-s3: no warehouse, no Iceberg, no `lake` catalog. What is left of the
  # Trino layer is the landing catalog -- and it is the part this change
  # rewired (cluster rename + the declarative landing_ro role), so prove it
  # end to end THROUGH THE ROLE. Run from inside the coordinator pod with the
  # Trino CLI that ships in its image (no extra image, no client protocol
  # parsing): hack/seed-fixture.sh must have run so landing.public.job_info
  # has rows.
  echo "skip Iceberg contents + Trino lake probes (--no-s3)"
  # In the pod, not through hack/trino.sh: kind is checked with what its image ships, and the machine that checks needs
  # no uv. The client's heap comes on top of the server's in one container, so it is kept small.
  # stdout+stderr merged so a failure shows Trino's own error; the CLI's
  # harmless jline "dumb terminal" warning (non-TTY exec) is filtered out, and
  # Java's line that it took up JAVA_TOOL_OPTIONS, which would be counted as a row.
  # sed always exits 0, so pipefail carries kubectl/trino's own status.
  trino_q() {
    kubectl -n datalake-compute exec deploy/trino-coordinator -- \
      env JAVA_TOOL_OPTIONS=-Xmx256m trino --server localhost:8080 --user kind-verify --output-format CSV_UNQUOTED --execute "$1" 2>&1 \
      | sed -e '/^Picked up JAVA_TOOL_OPTIONS:/d' -e '/org\.jline\.utils\.Log/d' -e '/Unable to create a system terminal/d'
  }
  trino_retry() {  # <sql>; the coordinator may still be warming up
    local out="" i
    for i in $(seq 1 20); do
      if out=$(trino_q "$1"); then echo "$out"; return 0; fi
      echo "trino query attempt $i/20 failed: $(echo "$out" | tail -1); retrying in 15s" >&2
      sleep 15
    done
    echo "$out"; return 1
  }
  CATALOGS=$(trino_retry "SHOW CATALOGS") || { echo "FAIL: SHOW CATALOGS never succeeded: $CATALOGS"; exit 1; }
  echo "SHOW CATALOGS -> $(echo "$CATALOGS" | tr '\n' ' ')"
  echo "$CATALOGS" | grep -qx landing || { echo "FAIL: Trino has no landing catalog"; exit 1; }
  if echo "$CATALOGS" | grep -qx lake; then echo "FAIL: Trino serves a lake catalog in --no-s3 mode"; exit 1; fi
  if echo "$CATALOGS" | grep -vxE 'landing|system|tpch|tpcds'; then echo "FAIL: unexpected catalog(s) above"; exit 1; fi
  LANDING_COUNT=$(trino_retry "SELECT count(*) FROM landing.public.job_info") || { echo "FAIL: landing.public.job_info query failed (seed first: hack/seed-fixture.sh): $LANDING_COUNT"; exit 1; }
  [ "$LANDING_COUNT" -ge 900 ] 2>/dev/null || { echo "FAIL: landing.public.job_info count '$LANDING_COUNT' < 900 (hack/seed-fixture.sh not run?)"; exit 1; }
  # Prove WHICH PostgreSQL role Trino connected as: the system.query table
  # function passes SQL through to the PostgreSQL connector's own session.
  TRINO_PG_USER=$(trino_retry "SELECT * FROM TABLE(landing.system.query(query => 'SELECT current_user'))") || { echo "FAIL: pass-through query failed: $TRINO_PG_USER"; exit 1; }
  [ "$TRINO_PG_USER" = "$LANDING_RO_ROLE" ] || { echo "FAIL: Trino's landing catalog connected as '$TRINO_PG_USER', expected '$LANDING_RO_ROLE'"; exit 1; }
  echo "trino landing catalog OK: ${LANDING_COUNT} rows in landing.public.job_info, connected to PostgreSQL as ${TRINO_PG_USER} (declarative role), no lake catalog"
fi
# Banner moved here (final review R1): this must be the LAST line of the
# script. It used to print before the workflow probe above, so a log reader
# scanning for this line would see "success" on a run that later failed.
echo "kind-verify: all applications Synced/Healthy$([ -n "$NO_S3" ] && echo " (--no-s3 mode: warehouse/Iceberg/lake checks skipped)")"
