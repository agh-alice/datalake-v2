#!/usr/bin/env bash
# Put an S3 key into the `datalake` store, and bring a new one to everything that
# uses it.
#
#   hack/s3-key.sh put <name>     asks for the key and stores it (new or replaced)
#   hack/s3-key.sh sync <name>    after `put` of a new key: refreshes the Secrets made
#                                 from it, restarts what reads its key only when it
#                                 starts, and waits until the new key is really in use
#
# <name>: lake-s3 (Lakekeeper, Trino, ingest), lake-s3-ro (Trino, read-only) or
# db-backup-s3 (the database backups).
#
# The key is typed or pasted at a prompt. It is never written to a file, not in an
# argument, not in the shell's history and not printed: bash's own printf hands it to
# kubectl through a pipe. `kubectl apply` is avoided because it would keep a second,
# readable copy in an annotation.
#
# Rotation, step by step: docs/runbooks/bootstrap-cyfronet.md, section 8.5.
set -euo pipefail
set +x # also under `bash -x`: a trace would show the key
cd "$(dirname "$0")/.."

STORE=eso-secret-source-datalake

usage() { echo "usage: $0 {put|sync} {lake-s3|lake-s3-ro|db-backup-s3}" >&2; exit 2; }
[ "$#" -eq 2 ] || usage
name="$2"
case "$name" in lake-s3|lake-s3-ro|db-backup-s3) ;; *) usage ;; esac

put() {
  local id secret value verb=create
  read -rp "Access key id for $name: " id
  read -rsp "Secret access key (not shown): " secret
  echo
  for value in "$id" "$secret"; do
    # Everything a key can consist of. Refuses spaces, which no client forgives, and
    # quotes, which would change the JSON below.
    [[ "$value" =~ ^[A-Za-z0-9/+=._:@~-]+$ ]] || {
      echo "FAIL: empty, or a character that does not belong in a key (a space?). Nothing was stored." >&2
      exit 1
    }
  done
  if kubectl -n "$STORE" get secret "$name" >/dev/null 2>&1; then verb=replace; fi
  printf '{"apiVersion":"v1","kind":"Secret","metadata":{"name":"%s","namespace":"%s"},"type":"Opaque","stringData":{"access-key-id":"%s","secret-access-key":"%s"}}' \
    "$name" "$STORE" "$id" "$secret" | kubectl "$verb" -f - >/dev/null
  echo "$name stored ($verb): access key id of ${#id} characters, secret of ${#secret}"
}

# The two values, base64, of a Secret; compared, never printed.
values_of() { # values_of <namespace> <secret> <property of the id> <property of the secret>
  kubectl -n "$1" get secret "$2" -o jsonpath="{.data['$3']} {.data['$4']}" 2>/dev/null || true
}

# Returns 1 when nothing uses this ExternalSecret (its gate is off).
refresh() { # refresh <namespace> <externalsecret> <property of the id> <property of the secret>
  local wanted i
  kubectl -n "$1" get externalsecret "$2" >/dev/null 2>&1 || { echo "$1/$2: not there, its gate is off"; return 1; }
  wanted="$(values_of "$STORE" "$name" access-key-id secret-access-key)"
  [ "${#wanted}" -gt 1 ] || { echo "FAIL: the store has no $name" >&2; exit 1; }
  kubectl -n "$1" annotate externalsecret "$2" "force-sync=$(date +%s)" --overwrite >/dev/null
  for ((i = 0; i < 60; i++)); do
    [ "$(values_of "$1" "$2" "$3" "$4")" = "$wanted" ] && { echo "$1/$2: has the key that is in the store"; return 0; }
    sleep 2
  done
  echo "FAIL: $1/$2 still has another key than the store after 2 minutes" >&2
  exit 1
}

sync_trino() { # sync_trino <externalsecret>
  refresh datalake-compute "$1" LAKE_S3_ACCESS_KEY_ID LAKE_S3_SECRET_ACCESS_KEY || return 0
  # Trino reads its environment once, when it starts. Only now, with the Secret
  # changed: a pod started earlier would keep the old key without saying so.
  kubectl -n datalake-compute rollout restart deployment/trino-coordinator >/dev/null
  kubectl -n datalake-compute rollout status deployment/trino-coordinator --timeout=10m
}

sync() {
  local database running
  case "$name" in
    lake-s3)
      sync_trino landing-ro-and-lake
      if refresh datalake-orchestration ingest-env S3_ACCESS_KEY S3_SECRET_KEY; then
        running="$(kubectl -n datalake-orchestration get workflows.argoproj.io \
          -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name} {end}')"
        [ -z "$running" ] || echo "STILL RUNNING WITH THE OLD KEY, wait for it before revoking: $running"
      fi
      echo "Lakekeeper keeps its own copy. Next: hack/lake-warehouse.sh rotate-keys"
      ;;
    lake-s3-ro) sync_trino landing-ro-and-lake-ro ;;
    db-backup-s3)
      refresh datalake-storage db-backup-s3 access-key-id secret-access-key || return 0
      # The sidecar remembers what it read from Kubernetes for 10 seconds.
      sleep 15
      for database in landing catalog; do
        if [ -n "$(yq -r ".backups.$database.directory" envs/prod/storage/values.yaml)" ]; then
          hack/db-backups.sh verify "$database"
        fi
      done
      ;;
  esac
}

case "$1" in put) put ;; sync) sync ;; *) usage ;; esac
