#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# shellcheck source=lib/ingest-env.sh
. hack/lib/ingest-env.sh

# Destructive-action guard: this wipes the ENTIRE alice Iceberg namespace + dlt S3 state of the cluster that the
# current kubectl context points at. For kind only, and no flag says otherwise: from 6 January 2027 retention deletes
# old jobs from `landing`, and the production lake has the only copy of them. A context that only calls itself kind's
# is stopped further down (same_lake): kind's settings name another bucket.
CTX=$(kubectl config current-context 2>/dev/null || echo "unknown")
if [ "$CTX" != "kind-datalake-v2" ]; then
  echo "reset-pipeline: REFUSING '$CTX', for kind only: from 6 January 2027 the lake has the only copy of old jobs."
  exit 1
fi
if [ "${1:-}" != "--yes" ]; then
  echo "reset-pipeline: DESTRUCTIVE. Current context: $CTX"
  echo "Deletes the whole lake. The landing database can only refill its last 14 days (docs/runbooks/backfill.md, section 4)."
  echo "Re-run as: hack/reset-pipeline.sh --yes"
  exit 1
fi

# Full reset of the pipeline's OUTPUT state (Iceberg catalog + the underlying
# S3 objects), for kind, whenever the `alice` namespace's schema needs to be
# forced back to empty there (docs/runbooks/ingestion-pipeline.md's "Reset
# procedure"). NOT a way to backfill: once retention has deleted rows from the
# landing database, the lake is their only copy (docs/runbooks/backfill.md,
# section 4). Does NOT touch the landing PostgreSQL tables (job_info/
# trace/mon_jdls) -- those are source data (on kind, hack/seed-fixture.sh's
# fixture; reset that separately, via its own TRUNCATE, if its schema needs
# to change too).
#
# Filed follow-up from Plan 2 Task 3's fresh-slate finding (task-3-report.md,
# "Fix: parity + LPM merge", finding 3): dropping the Iceberg tables + the
# `alice` namespace via pyiceberg's catalog API is NOT enough to reset this
# pipeline. dlt's `destination="filesystem"` persists its own pipeline/
# schema bookkeeping (`_dlt_loads/`, `_dlt_pipeline_state/`, `_dlt_version/`,
# `init`) as plain objects directly in the S3 bucket, ENTIRELY OUTSIDE the
# Iceberg catalog (verified live again in Plan 2 Task 6, listing every
# object under s3://<S3_BUCKET>/alice/ against this cluster) -- catalog-side
# drops never touch them, so the next ingest run silently restores the OLD
# schema/watermarks from that leftover dlt state. This script wipes BOTH:
# the catalog tables/namespace AND the S3 key-prefix objects, in one step.
#
# To get back what somebody dropped by mistake, do NOT run this: Lakekeeper keeps
# it for 30 days (docs/runbooks/backfill.md, section 5).
#
# Runs in a throwaway pod with the ingest's image, settings and Secret, because
# Lakekeeper only answers inside the cluster.
#
# Per-object delete (task-3-report.md finding 3): s3fs's bulk
# `fs.rm(path, recursive=True)` -> S3 DeleteObjects batch call fails against
# this cluster's MinIO with `MissingContentMD5` (an aiobotocore/MinIO
# compatibility gap) -- delete each object individually via `fs.rm_file`
# instead. Cyfronet's real S3 may or may not hit the same gap; per-object
# delete is slower but safe everywhere, so it stays the only path here
# rather than special-casing by environment.
RUNNING=$(ingest_running)
if [ -n "$RUNNING" ]; then
  echo "$RUNNING"
  echo "reset-pipeline: REFUSING while this runs: it would go on writing into what is being deleted"; exit 1
fi
INGEST_IMAGE=$(yq -r '.images.ingest' envs/prod/orchestration/values.yaml)
INGEST_ENV=$(ingest_env)
same_lake "$INGEST_ENV"
kubectl -n datalake-orchestration delete pod reset-pipeline --ignore-not-found >/dev/null 2>&1
# Single-quoted delimiter (fully literal) + sed placeholder substitution --
# same pattern as hack/lakekeeper-warehouse.sh, and for the same reason: an
# unquoted heredoc lets the shell evaluate `$...`/backtick pairs anywhere in
# the body, including inside the embedded Python's own comments/docstrings
# (e.g. a markdown-style `` `alice` `` aside reads as command substitution
# to bash, not as a quoted word to Python -- caught live while testing this
# script: it silently ran `alice` as a shell command, "alice: command not
# found", harmless only because the result lands inside a Python comment).
# Quoting the delimiter turns the whole body inert to the shell; the one
# real host-side variable (the image ref) is injected via sed instead.
cat <<'PODYAML' | sed "s|__INGEST_IMAGE__|${INGEST_IMAGE}|; s|__INGEST_ENV__|${INGEST_ENV}|" | kubectl -n datalake-orchestration apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: reset-pipeline
  labels: {datalake.agh.edu.pl/lake-client: "true"}
spec:
  restartPolicy: Never
  containers:
    - name: reset
      image: __INGEST_IMAGE__
      envFrom:
        - secretRef: {name: ingest-env}
      # The nightly's (hack/lib/ingest-env.sh): the settings, and what Cyfronet's S3
      # needs of botocore.
      env: __INGEST_ENV__
      command:
        - python
        - -c
        - |
          import json, os, sys
          import urllib.error, urllib.request

          import fsspec

          NAMESPACE = "alice"
          lakekeeper = os.environ["LAKEKEEPER_URI"].rstrip("/")

          def http(method, url, body=None, expect=(200, 204)):
              request = urllib.request.Request(url, method=method, data=body and json.dumps(body).encode(),
                                               headers={"Authorization": "Bearer dummy", "Content-Type": "application/json"})
              try:
                  with urllib.request.urlopen(request, timeout=60) as answer:
                      status, text = answer.status, answer.read()
              except urllib.error.HTTPError as error:
                  status, text = error.code, error.read()
              if status not in expect:
                  raise SystemExit(f"reset-pipeline: FAIL: {method} {url} answered {status}: {text[:400]}")
              return json.loads(text) if status == 200 and text else {}

          # --- 1. Catalog side: the consumer views and the tables, with their
          # namespaces. Lakekeeper keeps what is dropped for 30 days
          # (global.lake.softDeleteDays), and as long the names cannot be used
          # again: the next nightly fails with "Tabular with the same name already
          # exists" (seen 2026-12-22). `force` skips that for tables, but not for
          # views, and a namespace with a view in it cannot be dropped at all
          # (Lakekeeper 0.12.2). So the 30 days are switched off for the moment.
          # If this is interrupted in between: `hack/lake-warehouse.sh ensure`.
          name = os.environ["LAKEKEEPER_WAREHOUSE"]
          warehouse = next(w for w in http("GET", f"{lakekeeper}/management/v1/warehouse")["warehouses"] if w["name"] == name)
          manage = f"{lakekeeper}/management/v1/warehouse/{warehouse['id']}"
          config = http("GET", f"{lakekeeper}/catalog/v1/config?warehouse={name}")
          catalog = f"{lakekeeper}/catalog/v1/" + {**config.get("defaults", {}), **config.get("overrides", {})}["prefix"]
          http("POST", f"{manage}/delete-profile", {"delete-profile": {"type": "hard"}})
          try:
              # What was dropped earlier and is still kept holds its name, too.
              for one in http("GET", f"{manage}/deleted-tabulars")["tabulars"]:
                  if one["namespace"] in (["contract"], [NAMESPACE]):
                      http("POST", f"{manage}/deleted-tabulars/undrop", {"targets": [{"type": one["typ"], "id": one["id"]}]})
              for namespace in ("contract", NAMESPACE):
                  views = http("GET", f"{catalog}/namespaces/{namespace}/views", expect=(200, 404)).get("identifiers", [])
                  for view in views:
                      http("DELETE", f"{catalog}/namespaces/{namespace}/views/{view['name']}")
              for namespace in ("contract", NAMESPACE):
                  # Without `purge`: Lakekeeper would delete the files in the
                  # background, and dlt puts the new tables in the same place.
                  # Step 2 deletes them, and is done when it says so.
                  http("DELETE", f"{catalog}/namespaces/{namespace}?recursive=true&force=true&purge=false", expect=(204, 404))
                  print(f"reset-pipeline: namespace {namespace} is gone")
          finally:
              http("POST", f"{manage}/delete-profile", {"delete-profile": warehouse["delete-profile"]})

          # --- 2. Bucket side: wipe every object dlt itself wrote under the
          # dataset prefix (data/metadata files the catalog drop above just
          # orphaned, PLUS the _dlt_*/init bookkeeping objects the catalog
          # never knew about in the first place).
          bucket = os.environ["S3_BUCKET"]
          prefix = f"{bucket}/{NAMESPACE}"
          fs = fsspec.filesystem(
              "s3",
              key=os.environ["S3_ACCESS_KEY"],
              secret=os.environ["S3_SECRET_KEY"],
              endpoint_url=os.environ["S3_ENDPOINT"],
              client_kwargs={"region_name": os.environ.get("S3_REGION", "local-01")},
          )
          try:
              objects = fs.find(prefix)
          except FileNotFoundError:
              objects = []
          print(f"reset-pipeline: {len(objects)} object(s) under s3://{prefix}")
          failed = []
          for obj in objects:
              try:
                  fs.rm_file(obj)
              except Exception as exc:
                  failed.append((obj, str(exc)))
          if failed:
              print(f"reset-pipeline: FAIL: {len(failed)} object(s) failed to delete: {failed[:5]}")
              sys.exit(1)
          print(f"reset-pipeline: deleted {len(objects)} object(s) under s3://{prefix}")
          print("reset-pipeline: OK")
PODYAML
phase=""
# One file after the other, 60 ms each: an hour is enough for the 50,000 files a bucket
# should have at most. The pod is not deleted while it still works.
for _ in $(seq 1 720); do
  phase=$(kubectl -n datalake-orchestration get pod reset-pipeline -o jsonpath='{.status.phase}' 2>/dev/null || echo "")
  { [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ]; } && break
  sleep 5
done
LOGS=$(kubectl -n datalake-orchestration logs reset-pipeline 2>/dev/null || echo "")
kubectl -n datalake-orchestration delete pod reset-pipeline --ignore-not-found >/dev/null 2>&1
echo "$LOGS"
if [ "$phase" = "Succeeded" ] && echo "$LOGS" | grep -q "reset-pipeline: OK"; then
  echo "reset-pipeline.sh: OK -- alice namespace + S3 prefix wiped, safe to rerun ingestion from a clean slate"
else
  echo "FAIL: reset-pipeline pod phase=$phase"
  exit 1
fi
