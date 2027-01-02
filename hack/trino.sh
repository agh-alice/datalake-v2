#!/usr/bin/env bash
# Ask the cluster's Trino from your own machine, through `kubectl port-forward` to its service. Uses the current kubectl
# context. Needs kubectl and uv (https://docs.astral.sh/uv/).
#
#   hack/trino.sh "SELECT count(*) FROM lake.alice.site_names"
#   hack/trino.sh --source my-study --output-format tsv --file question.sql
#   hack/trino.sh <<'SQL'                  # several statements, with ';' between
#   ...
#   SQL
#   hack/trino.sh --help
#
# Do not start Trino's client in its pod (`kubectl exec ... trino`): its Java heap comes on top of the server's in the
# same container, and on 1 January 2027 Trino was killed for memory twice that way. The program, and why it is built on
# this client: hack/ask_trino.py.
#
# One large question at a time, and a day or a range of job_id at a time. Nothing large from 02:00 to 03:30 UTC (the
# nightly load and its check), nor on Sundays from 12:00 UTC until the maintenance has ended.
set -euo pipefail
for tool in uv kubectl; do
  command -v "$tool" >/dev/null || { echo "FAIL: $tool not found" >&2; exit 1; }
done
# Not `cd`: a file that is named is the caller's.
exec uv run --quiet --script "$(dirname "$0")/ask_trino.py" "$@"
