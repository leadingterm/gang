#!/usr/bin/env bash
# Every workflow and action step that runs `bazel` must run it in the devShell, which supplies the pinned
# Bazel and the `local` config the setup-bazel rc names. A step is in the devShell when its effective shell
# (the step's, else its job's defaults, else the workflow's) is a `nix develop ...` shell. A line that
# starts `nix develop -c bazel` is not running bazel itself and needs no such shell. A release job cannot
# be exercised before it merges, so this static check stands in for running it.
#
# A script under `tools/` or `infra/scripts/` that runs bazel does not trust its caller to be in the
# devShell: it sources `tools/devshell.sh` first, which enters it. So a step needs no knowledge of what
# its scripts run, and the only thing checked about a script is that it enters the devShell. (`*_test.sh`
# selftests run a fake bazel under a stand-in devShell and are not scripts a workflow runs.)
# Usage: tools/check-devshell-bazel.sh [--root DIR] [FILE.yml ...]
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
    def in_devshell: type == "string" and test("^nix develop( |$)");
    def runs_bazel: test("(^|[;&|(!]|\\$\\()\\s*bazel(\\s|$)");
    def lines: split("\n");
    . as $workflow
    | ( [ (.jobs // {} | to_entries[]) as $job
          | ($job.value.steps // [])[]
          | { where: "job \($job.key)",
              shell: (.shell // $job.value.defaults.run.shell // $workflow.defaults.run.shell),
              step: ., } ]
        + [ (.runs.steps // [])[] | { where: "action", shell: .shell, step: . } ] )
    | .[]
    | select((.step.run // "") | type == "string" and (lines | map(runs_bazel) | any))
    | select(.shell | in_devshell | not)
    | "\(.where), step \"\(.step.name // .step.run[0:40])\": runs bazel in shell \(.shell // "default bash")"
  ')
  if [[ -n $violations ]]; then
    while IFS= read -r violation; do
      echo "$file: $violation; run it in the devShell: shell: nix develop -c bash --noprofile --norc -euo pipefail {0}, or nix develop -c bazel" >&2
    done <<<"$violations"
    status=1
  fi
done

script_runs_bazel() {
  local code=$1
  local tokens=$'"?(\\$\\{(BAZEL|bazel)(:?-bazel)?\\}|\\$(BAZEL|bazel))"?|bazel'
  local assignment var
  while IFS= read -r assignment; do
    var=${assignment%%=*}
    var=${var##*[[:space:];&|({]}
    if [[ -n $var && $var != BAZEL && $var != bazel ]]; then
      tokens+="|\"?(\\\$\\{${var}(:?-bazel)?\\}|\\\$${var})\"?"
    fi
  done < <(grep -Eo '(^|[[:space:];&|({])[A-Za-z_][A-Za-z0-9_]*=["'\'']?(\$\{?(BAZEL|bazel)(:?-bazel)?\}?|bazel|\$\(command[[:space:]]+-v[[:space:]]+("?\$\{?(BAZEL|bazel)(:?-bazel)?\}?"?|bazel)\))["'\'']?([[:space:]]|$|[;&|)])' <<<"$code" || true)
  local cmd_re="(^|[;&|({]|\\\$\\()[[:space:]]*((if|then|elif|else|do)[[:space:]]+)?(![[:space:]]+)?([A-Za-z_][A-Za-z0-9_]*=[^[:space:];&|()]*[[:space:]]+)*((exec|command|bash)[[:space:]]+|(env|timeout)([[:space:]]+[^[:space:];&|()]+)*[[:space:]]+)?($tokens)([[:space:]]|\$)"
  grep -Eq "$cmd_re" <<<"$code"
}

shopt -s nullglob
for path in "$root"/tools/*.sh "$root"/infra/scripts/*.sh; do
  [[ $path == *_test.sh || $path == */devshell.sh ]] && continue
  code=$(grep -vE '^[[:space:]]*(#|$)' "$path" || true)
  if script_runs_bazel "$code" &&
    ! grep -Eq '^[[:space:]]*(\.|source)[[:space:]]+.*devshell\.sh' <<<"$code"; then
    rel=${path#"$root"/}
    hint=$'. "$(dirname "$0")/devshell.sh"'
    if [[ $rel == infra/scripts/* ]]; then
      hint=$'. "$(dirname "$0")/../../tools/devshell.sh"'
    fi
    echo "$rel: runs bazel without entering the devShell; start it with: $hint" >&2
    status=1
  fi
done
exit "$status"
