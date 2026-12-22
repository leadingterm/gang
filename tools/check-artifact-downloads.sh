#!/usr/bin/env bash
# Every artifact download goes through the local download-artifact action, which carries the time limit and the second
# try (tools/ci-download.sh), so no workflow or action step may use actions/download-artifact itself: its stalled
# connection stands until the job limit (twice on 2026-12-22: a seed download for 30 minutes, an e2e harness download for
# 12, which ejected a merge-queue group). The local action's own steps are the only place the limit is written.
# Usage: tools/check-artifact-downloads.sh [--root DIR] [FILE.yml ...]
#   --root DIR: the repository to read (default: this one); FILE.yml default to DIR/.github/workflows/*.yml
#   and DIR/.github/actions/*/action.yml.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
if [[ ${1-} == --root ]]; then
  root=$(cd "${2:?--root needs a directory}" && pwd)
  shift 2
fi
if (( $# == 0 )); then
  shopt -s nullglob
  set -- "$root"/.github/workflows/*.yml "$root"/.github/actions/*/action.yml
fi

status=0
for file in "$@"; do
  violations=$(yq -o=json '.' "$file" | jq -r '
    ( [ (.jobs // {} | to_entries[]) as $job | ($job.value.steps // [])[] | { where: "job \($job.key)", step: . } ]
      + [ (.runs.steps // [])[] | { where: "action", step: . } ] )
    | .[]
    | select((.step.uses // "") | startswith("actions/download-artifact@"))
    | "\(.where): \(.step.name // .step.uses) downloads without the local download-artifact action"
  ')
  if [[ -n $violations ]]; then
    while IFS= read -r line; do echo "${file#"$root"/}: $line" >&2; done <<<"$violations"
    status=1
  fi
done
exit "$status"
