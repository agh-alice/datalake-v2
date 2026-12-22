#!/usr/bin/env bash
# Regenerate ingest/requirements.lock (what the image installs) and
# ingest/requirements-dev.lock (the same versions plus the test tools).
#
# Run it after changing dependencies in ingest/pyproject.toml, or with a newer
# date to take updates:  RESOLVE_AS_OF=2027-01-15 hack/lock-ingest.sh
#
# The default date is the build day of the only image that has ever run the
# pipeline end to end, so the lock starts from the versions that the "verified
# live" notes in ingest/src are about (pyiceberg 0.11.1, for one).
set -euo pipefail
cd "$(dirname "$0")/../ingest"
command -v uv >/dev/null || { echo "uv not found (https://docs.astral.sh/uv/)"; exit 1; }
AS_OF="${RESOLVE_AS_OF:-2026-07-14}T00:00:00Z"
lock() {
  uv pip compile pyproject.toml "$@" --quiet --upgrade --generate-hashes \
    --exclude-newer "$AS_OF" --python-version 3.12 --python-platform x86_64-manylinux_2_28 \
    --custom-compile-command "hack/lock-ingest.sh"
}
lock -o requirements.lock
lock --extra dev -c requirements.lock -o requirements-dev.lock
echo "locked as of $AS_OF"
