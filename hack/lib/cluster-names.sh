# shellcheck shell=bash
# Single source of truth for the CNPG cluster names and the read-only role,
# read from the storage chart's values (the same values the Cluster
# templates render from) -- so the harness scripts cannot drift from the
# charts when a name changes. Sourced (not executed) by hack/kind-up.sh,
# hack/kind-verify.sh and hack/seed-fixture.sh, after they `cd` to the repo
# root:
#   . hack/lib/cluster-names.sh
#
# Production renamed `mon-data` -> `landing` and `lakekeeper-db` ->
# `catalog` (2026-12-22): the old Clusters exist on the production cluster,
# are broken, and may only be deleted with the owner's consent. The
# PostgreSQL DATABASE inside the landing cluster is still `mon_data`.
#
# shellcheck disable=SC2034 # consumed by the sourcing scripts, not read
# within this file (same note as hack/lib/warehouse-config.sh).
LANDING_DB="$(yq -r '.landingDb.name' envs/prod/storage/values.yaml)"
CATALOG_DB="$(yq -r '.lakekeeperDb.name' envs/prod/storage/values.yaml)"
LANDING_RO_ROLE="$(yq -r '.landingDb.readOnlyRole.name' envs/prod/storage/values.yaml)"
LANDING_RO_SECRET="$(yq -r '.landingDb.readOnlyRole.secret' envs/prod/storage/values.yaml)"
for _v in LANDING_DB CATALOG_DB LANDING_RO_ROLE LANDING_RO_SECRET; do
  case "${!_v}" in ""|null) echo "FAIL: could not read ${_v} from envs/prod/storage/values.yaml" >&2; exit 1 ;; esac
done
unset _v
