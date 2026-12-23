#!/usr/bin/env bash
# Regenerate ingest/requirements.lock (what the image installs) and
# ingest/requirements-dev.lock (the same versions plus the test tools).
#
# Run it after changing dependencies in ingest/pyproject.toml, or with a newer
# date to take updates:  RESOLVE_AS_OF=2027-01-15 hack/lock-ingest.sh
#
# The default date is the day the versions were last taken and tried: the tests, and
# the whole pipeline on copies of both databases (2026-12-23).
set -euo pipefail
cd "$(dirname "$0")/../ingest"
command -v uv >/dev/null || { echo "uv not found (https://docs.astral.sh/uv/)"; exit 1; }
AS_OF="${RESOLVE_AS_OF:-2026-12-23}T00:00:00Z"
lock() {
  uv pip compile pyproject.toml "$@" --quiet --upgrade --generate-hashes \
    --exclude-newer "$AS_OF" --python-version 3.14 --python-platform x86_64-manylinux_2_28 \
    --custom-compile-command "hack/lock-ingest.sh"
}
lock -o requirements.lock
lock --extra dev -c requirements.lock -o requirements-dev.lock
echo "locked as of $AS_OF"
