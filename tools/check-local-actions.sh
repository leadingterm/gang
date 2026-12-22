#!/usr/bin/env bash
# A job step `uses: ./<path>` resolves <path> in the job's workspace, so it needs an earlier checkout that puts the
# repository where <path> is: `path: .source` makes `./.source/.github/actions/x` the action, `./.github/actions/x` a
# file that is not there. Nothing runs a release job before its tag is pushed, so this static check is what catches it
# (the publish job of #307 called `./.github/actions/download-artifact` with only a `.source` checkout).
# Reusable-workflow calls (`uses` on the job) resolve in the caller's repository and are not steps. A local action
# nested in another action resolves in the same workspace and is covered by the job that runs it.
# Usage: tools/check-local-actions.sh [--root DIR] [FILE.yml ...]
#   --root DIR: the repository to read (default: this one); FILE.yml default to DIR/.github/workflows/*.yml.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
if [[ ${1-} == --root ]]; then
  root=$(cd "${2:?--root needs a directory}" && pwd)
  shift 2
fi
if (( $# == 0 )); then
  shopt -s nullglob
  set -- "$root"/.github/workflows/*.yml
fi

status=0
for file in "$@"; do
  violations=$(yq -o=json '.' "$file" | jq -r '
    def clean: sub("^\\./"; "") | sub("/+$"; "");
    (.jobs // {} | to_entries[]) as $job
    | reduce ($job.value.steps // [])[] as $step ({roots: [], bad: []};
        if ($step.uses // "" | startswith("actions/checkout@")) and ($step.with.repository // null) == null
        then .roots += [($step.with.path // "." | clean)]
        elif ($step.uses // "" | startswith("./"))
        then ($step.uses | clean) as $path
             | if any(.roots[]; . as $root | $root == "." or ($path | startswith($root + "/"))) then . else .bad += [$step.uses] end
        else . end)
    | .bad[] | "job \($job.key): \(.) is not in any checkout made before it"
  ')
  if [[ -n $violations ]]; then
    while IFS= read -r line; do echo "${file#"$root"/}: $line" >&2; done <<<"$violations"
    status=1
  fi
done
exit "$status"
