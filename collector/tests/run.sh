#!/usr/bin/env bash
# Runs the tests of the job details fetcher with the collector image's own Java and
# libraries, in a network namespace that has nothing but its own 127.0.0.1: whatever a
# test or the library tries, CERN cannot be reached.
#
#   collector/tests/run.sh IMAGE [pytest arguments]
#
# IMAGE is a local image built from collector/Dockerfile, or a directory with an
# unpacked one. Needs the packages of ingest/requirements-dev.lock (PostgreSQL 16 comes
# with them) and openssl.
set -euo pipefail
image=${1:?usage: collector/tests/run.sh IMAGE [pytest arguments]}
shift
repo=$(cd "$(dirname "$0")/../.." && pwd)
if [ -d "$image" ]; then
  export COLLECTOR_ROOT=$image
else
  COLLECTOR_ROOT=$(mktemp -d)
  export COLLECTOR_ROOT
  container=$(docker create "$image")
  trap 'docker rm "$container" >/dev/null; rm -rf "$COLLECTOR_ROOT"' EXIT
  mkdir -p "$COLLECTOR_ROOT/usr/local"
  docker cp -q "$container:/app" "$COLLECTOR_ROOT/app"
  docker cp -q "$container:/usr/local/openjdk-11" "$COLLECTOR_ROOT/usr/local/openjdk-11"
fi
tests=("$(command -v python3)" -m pytest "$repo/collector/tests" "$@")
# shellcheck disable=SC2016 # expanded by the inner shell
inner='ip link set lo up; exec "$@"'
if [ "$(wc -l </proc/net/route)" -le 1 ] && ! grep -qv ' lo$' /proc/net/ipv6_route 2>/dev/null; then
  "${tests[@]}" # there is no way out of here already
elif unshare --user --map-root-user --net true 2>/dev/null; then
  # an ordinary user again inside: PostgreSQL refuses to run as root
  unshare --user --map-root-user --net sh -c "$inner" sh unshare --user --map-user="$(id -u)" "${tests[@]}"
elif [ "${GITHUB_ACTIONS-}" = true ]; then
  # Ubuntu's AppArmor forbids the above; the runner has sudo, which drops the environment.
  sudo unshare --net sh -c "$inner" sh sudo -u "$(id -un)" \
    env "COLLECTOR_ROOT=$COLLECTOR_ROOT" "RESULT=${RESULT-}" "REQUIRE_PROMTOOL=${REQUIRE_PROMTOOL-}" "LD_LIBRARY_PATH=${LD_LIBRARY_PATH-}" "${tests[@]}"
else
  echo "this user may not create a network namespace: run it as in .github/workflows/collector-tests.yaml" >&2
  exit 1
fi
