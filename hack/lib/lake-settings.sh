# shellcheck shell=bash
# Sourced by the hack/lake-*.sh scripts, from the repository's root: where the lake is, `global.lake` of
# envs/prod/compute/values.yaml OF THIS CHECKOUT, the same block that configures Trino. A value that is missing or has
# unexpected characters ends the script: the values go into a manifest.
lake_setting() { # lake_setting <name> <allowed characters>
  local value
  value="$(yq -r ".global.lake.$1" envs/prod/compute/values.yaml)"
  case "$value" in ""|null) echo "FAIL: global.lake.$1 is not set in envs/prod/compute/values.yaml" >&2; exit 1 ;; esac
  [[ "$value" =~ ^[$2]+$ ]] || { echo "FAIL: global.lake.$1 has unexpected characters: $value" >&2; exit 1; }
  printf '%s' "$value"
}
# shellcheck disable=SC2034 # read by the scripts that source this
{
  endpoint="$(lake_setting endpoint 'a-z0-9:/.-')"
  region="$(lake_setting region 'a-z0-9-')"
  bucket="$(lake_setting bucket 'a-z0-9.-')"
  key_prefix="$(lake_setting keyPrefix 'A-Za-z0-9/_-')"
  warehouse="$(lake_setting warehouse 'A-Za-z0-9_-')"
  read_only="$(lake_setting readOnlyKey 'a-z')"
  legacy_md5="$(lake_setting legacyMd5 'a-z')"
  soft_delete_days="$(lake_setting softDeleteDays '0-9')"
}
