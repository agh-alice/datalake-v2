#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Destructive-action guard (P2T6 review): this wipes the ENTIRE alice Iceberg
# namespace + dlt S3 state for whatever cluster the current kubectl context
# points at. Refuse non-kind contexts unless explicitly forced.
CTX=$(kubectl config current-context 2>/dev/null || echo "unknown")
if [ "${1:-}" != "--yes" ]; then
  echo "reset-pipeline: DESTRUCTIVE. Current context: $CTX"
  echo "Deletes the whole lake. The landing database can only refill its last 14 days (docs/runbooks/backfill.md, section 4)."
  echo "Re-run as: hack/reset-pipeline.sh --yes   (add --force-context for non-kind contexts)"
  exit 1
fi
if [ "$CTX" != "kind-datalake-v2" ] && [ "${2:-}" != "--force-context" ]; then
  echo "reset-pipeline: REFUSING non-kind context '$CTX' without --force-context"; exit 1
fi

# Full reset of the pipeline's OUTPUT state (Iceberg catalog + the underlying
# S3 objects), for kind, or whenever the `alice` namespace's schema needs to be
# forced back to empty (docs/runbooks/ingestion-pipeline.md's "Reset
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
# Runs in a throwaway pod with the ingest's image and its Secret, because
# Lakekeeper only answers inside the cluster.
#
# Per-object delete (task-3-report.md finding 3): s3fs's bulk
# `fs.rm(path, recursive=True)` -> S3 DeleteObjects batch call fails against
# this cluster's MinIO with `MissingContentMD5` (an aiobotocore/MinIO
# compatibility gap) -- delete each object individually via `fs.rm_file`
# instead. Cyfronet's real S3 may or may not hit the same gap; per-object
# delete is slower but safe everywhere, so it stays the only path here
# rather than special-casing by environment.
INGEST_IMAGE=$(yq -r '.images.ingest' envs/prod/orchestration/values.yaml)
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
cat <<'PODYAML' | sed "s|__INGEST_IMAGE__|${INGEST_IMAGE}|" | kubectl -n datalake-orchestration apply -f -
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
      env:
        # As in templates/ingest-cronworkflows.yaml: Cyfronet's S3 needs both.
        - {name: AWS_REQUEST_CHECKSUM_CALCULATION, value: when_required}
        - {name: AWS_RESPONSE_CHECKSUM_VALIDATION, value: when_required}
      command:
        - python
        - -c
        - |
          import json, os, sys
          import urllib.error, urllib.request

          import fsspec

          NAMESPACE = "alice"
          base = os.environ["LAKEKEEPER_URI"].rstrip("/") + "/catalog/v1"

          def http(method, url):
              request = urllib.request.Request(url, method=method, headers={"Authorization": "Bearer dummy"})
              try:
                  with urllib.request.urlopen(request, timeout=60) as answer:
                      return answer.status, answer.read()
              except urllib.error.HTTPError as error:
                  return error.code, error.read()

          # --- 1. Catalog side: the consumer views and the tables, with their
          # namespaces. `force` because Lakekeeper otherwise keeps what is dropped
          # for 30 days (global.lake.softDeleteDays), and as long the names cannot
          # be used again: the next nightly fails with "Tabular with the same name
          # already exists" (seen 2026-12-22). Without `purge` for the tables:
          # Lakekeeper deletes files in the background, and dlt puts the new tables
          # in the same place. Step 2 deletes them, and is done when it says so.
          status, config = http("GET", f"{base}/config?warehouse={os.environ['LAKEKEEPER_WAREHOUSE']}")
          if status != 200:
              sys.exit(f"reset-pipeline: FAIL: catalog config answered {status}")
          config = json.loads(config)
          prefix = {**config.get("defaults", {}), **config.get("overrides", {})}["prefix"]
          for namespace, purge in (("contract", "true"), (NAMESPACE, "false")):
              status, answer = http("DELETE", f"{base}/{prefix}/namespaces/{namespace}?recursive=true&force=true&purge={purge}")
              if status not in (204, 404):
                  sys.exit(f"reset-pipeline: FAIL: dropping {namespace} answered {status}: {answer[:300]}")
              print(f"reset-pipeline: namespace {namespace} {'dropped' if status == 204 else 'already absent'}")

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
for _ in $(seq 1 60); do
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
