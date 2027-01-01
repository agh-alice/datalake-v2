#!/usr/bin/env bash
# Are the pinned ingest images built from the ingest code of HEAD? A merged change
# under ingest/ runs only once the image's digest in the values is the new one, and
# nothing else notices when that is forgotten.
#
#   hack/check-ingest-pin.sh                             is each pinned image the code of HEAD? (after a merge; warns)
#   hack/check-ingest-pin.sh --sitesonar-has-the-list    on a pull request, and it blocks: is a pinned Site Sonar image
#                                                        built from a commit that has sitesonar_fields.py? The import
#                                                        of older images keeps every field of a file.
#
# Two images (envs/prod/orchestration/values.yaml):
#   images.ingest           the nightly and the maintenance, which run nothing of sitesonar*.py
#   images.ingestSitesonar  Site Sonar's own; empty while it is not pinned
# images.ingest can be held back on purpose until the day `ingestHeldUntil` names:
# until then what it lags behind is said, and is no warning.
#
# Reads the commit from an image's label org.opencontainers.image.revision
# (.github/workflows/ingest-image.yaml sets it), anonymously from the registry,
# and compares what goes into the image. Needs curl, jq, yq and the git history.
#
# Exit 0: the same, or held back, or not pinned, or an image from before the label,
# which says nothing (warned).
# Exit 1: something differs, or it could not be told (warned).
set -euo pipefail
cd "$(dirname "$0")/.."
values=envs/prod/orchestration/values.yaml

# On GitHub the prefix makes the line a warning on the run's page.
warn() { echo "${GITHUB_ACTIONS:+::warning::}check-ingest-pin: $*"; }
note() { echo "${GITHUB_ACTIONS:+::notice::}check-ingest-pin: $*"; }
fail() { warn "$*"; return 1; }

read_revision() { # read_revision <key under images>: sets `revision` to the commit the image says, "" without a label
  local key="$1" image repo digest unreadable token manifest platform config
  image="$(yq -r ".images.$key // \"\"" "$values")" || { fail "cannot read images.$key from the values"; return 1; }
  [[ "$image" =~ ^ghcr\.io/([a-z0-9._/-]+)@(sha256:[0-9a-f]{64})$ ]] ||
    { fail "images.$key is not a ghcr.io image by digest: $image"; return 1; }
  repo="${BASH_REMATCH[1]}" digest="${BASH_REMATCH[2]}"
  unreadable="cannot read $image from the registry"

  token="$(curl -fsS --max-time 30 "https://ghcr.io/token?service=ghcr.io&scope=repository:$repo:pull" | jq -er .token)" ||
    { fail "$unreadable"; return 1; }
  get() { # get <path under the repository>; a blob is a redirect to another host
    curl -fsSL --max-time 30 -H "Authorization: Bearer $token" \
      -H "Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json" \
      "https://ghcr.io/v2/$repo/$1"
  }
  manifest="$(get "manifests/$digest")" || { fail "$unreadable"; return 1; }
  # What the build pushes is an index: the image and, beside it, its provenance.
  platform="$(jq -r '.manifests[]? | select(.platform.os == "linux" and .platform.architecture == "amd64") | .digest' <<<"$manifest")" ||
    { fail "$unreadable"; return 1; }
  [ -z "$platform" ] || manifest="$(get "manifests/$platform")" || { fail "$unreadable"; return 1; }
  config="$(jq -er .config.digest <<<"$manifest")" || { fail "$unreadable"; return 1; }
  revision="$(get "blobs/$config" | jq -r '.config.Labels["org.opencontainers.image.revision"] // ""')" ||
    { fail "$unreadable"; return 1; }
}

check() { # check <key under images> <held until, or nothing> <what of the repository goes into it>...
  local key="$1" held="$2" revision changed
  shift 2
  read_revision "$key" || return 1
  if [ -z "$revision" ]; then
    warn "the image images.$key does not say which commit it is built from (it is older than the label): not checked"
    return 0
  fi
  git cat-file -e "$revision^{commit}" 2>/dev/null ||
    { fail "images.$key is built from $revision, which this clone does not have"; return 1; }
  changed="$(git diff --name-only "$revision" HEAD -- "$@")" || { fail "cannot compare with $revision"; return 1; }
  if [ -z "$changed" ]; then
    echo "check-ingest-pin: images.$key has the ingest code of HEAD (built from ${revision:0:7})"
  elif [[ -n "$held" && "$(date -u +%F)" < "$held" ]]; then
    note "images.$key is held back until $held on purpose ($values says why); built from ${revision:0:7}, and since then this changed: ${changed//$'\n'/ }"
  else
    fail "images.$key is built from ${revision:0:7}, and since then this changed: ${changed//$'\n'/ } -- pin the digest of the newest ingest-image run"
  fi
}

has_the_list() { # whether the pinned Site Sonar image reads by the list
  local revision
  if [ -z "$(yq -r '.images.ingestSitesonar // ""' "$values")" ]; then
    echo "check-ingest-pin: images.ingestSitesonar is not pinned: nothing to ask of it"
    return 0
  fi
  read_revision ingestSitesonar || return 1
  local of="images.ingestSitesonar"
  [ -n "$revision" ] ||
    { fail "$of does not say which commit it is built from: it cannot be told whether it reads by the list"; return 1; }
  git cat-file -e "$revision^{commit}" 2>/dev/null ||
    { fail "$of is built from $revision, which this clone does not have"; return 1; }
  git cat-file -e "$revision:ingest/src/alice_ingest/sitesonar_fields.py" 2>/dev/null ||
    { fail "$of is built from ${revision:0:7}, which has no sitesonar_fields.py: it keeps every field"; return 1; }
  echo "check-ingest-pin: images.ingestSitesonar reads by the list (built from ${revision:0:7})"
}

case "${1:-}" in
  --sitesonar-has-the-list) has_the_list; exit ;;
  "") ;;
  *) echo "usage: hack/check-ingest-pin.sh [--sitesonar-has-the-list]" >&2; exit 2 ;;
esac

inputs=(ingest/src ingest/Dockerfile ingest/pyproject.toml ingest/requirements.lock)
held="$(yq -r '.ingestHeldUntil // ""' "$values")" || held=""
status=0
check ingest "$held" "${inputs[@]}" ':(exclude)ingest/src/alice_ingest/sitesonar*.py' || status=1
if [ -z "$(yq -r '.images.ingestSitesonar // ""' "$values")" ]; then
  warn "images.ingestSitesonar is not pinned: Site Sonar has no CronWorkflow until it is"
else
  check ingestSitesonar "" "${inputs[@]}" || status=1
fi
exit "$status"
