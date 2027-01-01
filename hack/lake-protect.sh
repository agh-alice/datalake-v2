#!/usr/bin/env bash
# Which tables of the lake are protected against being dropped, and switching that on and off: runs
# hack/lake_protect.py on this machine, through `kubectl port-forward` to Lakekeeper. What protection does NOT stop
# is said there.
#
#   hack/lake-protect.sh                                  which tables of lake.alice are protected
#   hack/lake-protect.sh --yes                            protect job_status_changes, job_info, mon_jdls_parsed, trace
#   hack/lake-protect.sh --yes trace_usage trace_text     protect those named
#   hack/lake-protect.sh --off job_info --yes             take it off one table again
#   add --namespace <name> for another namespace than alice
#
# Without --yes nothing is changed. Uses the current kubectl context, and the warehouse that this checkout names
# (global.lake.warehouse in envs/prod/compute/values.yaml). Needs kubectl, yq and python3.
set -euo pipefail
cd "$(dirname "$0")/.."

# shellcheck source=lib/lake-settings.sh
. hack/lib/lake-settings.sh
echo "kubectl context $(kubectl config current-context), warehouse $warehouse"
LAKE_WAREHOUSE="$warehouse" exec python3 hack/lake_protect.py "$@"
