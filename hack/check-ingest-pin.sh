#!/usr/bin/env bash
# Is the pinned ingest image built from the ingest code of HEAD? A merged change
# under ingest/ runs only once `images.ingest` has the new image's digest, and
# nothing else notices when that is forgotten.
#
#   hack/check-ingest-pin.sh
#
# Reads the commit from the image's label org.opencontainers.image.revision
# (.github/workflows/ingest-image.yaml sets it), anonymously from the registry,
# and compares what goes into the image. Needs curl, jq, yq and the git history.
#
# Exit 0: the same, or an image from before the label, which says nothing (warned).
# Exit 1: something differs, or it could not be told (warned).
set -euo pipefail
cd "$(dirname "$0")/.."

# On GitHub the prefix makes the line a warning on the run's page.
warn() { echo "${GITHUB_ACTIONS:+::warning::}check-ingest-pin: $*"; }
fail() { warn "$*"; exit 1; }

image="$(yq -r .images.ingest envs/prod/orchestration/values.yaml)" || fail "cannot read images.ingest from the values"
[[ "$image" =~ ^ghcr\.io/([a-z0-9._/-]+)@(sha256:[0-9a-f]{64})$ ]] || fail "images.ingest is not a ghcr.io image by digest: $image"
repo="${BASH_REMATCH[1]}" digest="${BASH_REMATCH[2]}"
unreadable="cannot read $image from the registry"

token="$(curl -fsS --max-time 30 "https://ghcr.io/token?service=ghcr.io&scope=repository:$repo:pull" | jq -er .token)" || fail "$unreadable"
get() { # get <path under the repository>; a blob is a redirect to another host
  curl -fsSL --max-time 30 -H "Authorization: Bearer $token" \
    -H "Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json" \
    "https://ghcr.io/v2/$repo/$1"
}
manifest="$(get "manifests/$digest")" || fail "$unreadable"
# What the build pushes is an index: the image and, beside it, its provenance.
platform="$(jq -r '.manifests[]? | select(.platform.os == "linux" and .platform.architecture == "amd64") | .digest' <<<"$manifest")" || fail "$unreadable"
[ -z "$platform" ] || manifest="$(get "manifests/$platform")" || fail "$unreadable"
config="$(jq -er .config.digest <<<"$manifest")" || fail "$unreadable"
revision="$(get "blobs/$config" | jq -r '.config.Labels["org.opencontainers.image.revision"] // ""')" || fail "$unreadable"

if [ -z "$revision" ]; then
  warn "the pinned image does not say which commit it is built from (it is older than the label): not checked"
  exit 0
fi
git cat-file -e "$revision^{commit}" 2>/dev/null || fail "the pinned image is built from $revision, which this clone does not have"
changed="$(git diff --name-only "$revision" HEAD -- ingest/src ingest/Dockerfile ingest/pyproject.toml ingest/requirements.lock)" ||
  fail "cannot compare with $revision"
[ -z "$changed" ] ||
  fail "images.ingest is built from ${revision:0:7}, and since then this changed: ${changed//$'\n'/ } -- pin the digest of the newest ingest-image run"
echo "check-ingest-pin: images.ingest has the ingest code of HEAD (built from ${revision:0:7})"
