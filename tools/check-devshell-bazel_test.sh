#!/usr/bin/env bash
# The devShell guard against the form of #234's `macos_release` job: a step that runs `bazel` in a file
# whose default shell is plain bash. Each case is a workflow or action written to a scratch file.
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
guard="$script_dir/check-devshell-bazel.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

fail() { echo "$1" >&2; exit 1; }
accepts() { # NAME FILE
  "$guard" "$2" >"$scratch/out" 2>&1 || { cat "$scratch/out" >&2; fail "rejected: $1"; }
}
rejects() { # NAME FILE [expected text]
  if "$guard" "$2" >"$scratch/out" 2>&1; then fail "accepted: $1"; fi
  [[ -z ${3-} ]] || grep -qF -- "$3" "$scratch/out" || { cat "$scratch/out" >&2; fail "no message naming '$3': $1"; }
}
workflow() { # NAME DEFAULT_SHELL_OR_EMPTY JOB_SHELL_OR_EMPTY STEP_SHELL_OR_EMPTY RUN
  local file="$scratch/$1.yml"
  {
    echo "name: t"
    echo "on: push"
    [[ -z $2 ]] || printf 'defaults:\n  run:\n    shell: %s\n' "$2"
    echo "jobs:"
    echo "  build:"
    echo "    runs-on: macos-15"
    [[ -z $3 ]] || printf '    defaults:\n      run:\n        shell: %s\n' "$3"
    echo "    steps:"
    echo "      - name: Build"
    [[ -z $4 ]] || printf '        shell: %s\n' "$4"
    echo "        run: |"
    printf '%s\n' "$5" | sed 's/^/          /'
  } >"$file"
  echo "$file"
}
DEVSHELL='nix develop -c bash --noprofile --norc -euo pipefail {0}'

# #234's original form: release.yml's default shell is bash and the step runs bazel.
rejects "the original macos_release step" "$(workflow original bash '' '' 'bazel build --config=release //:gang')" 'job build, step "Build": runs bazel in shell bash'
rejects "no default shell at all" "$(workflow none '' '' '' 'bazel test //...')" 'default bash'
rejects "an inner line that runs bazel bare" "$(workflow inner bash '' '' $'nix develop -c bazel info\nbazel build //:gang')"
rejects "bazel after a command separator" "$(workflow sep bash '' '' 'cd x && bazel build //:gang')"
rejects "bazel in a pipeline" "$(workflow pipe bash '' '' 'echo | bazel run //:t')"

accepts "the workflow's devShell default" "$(workflow wf "$DEVSHELL" '' '' 'bazel build //:gang')"
accepts "a job-level devShell default" "$(workflow job bash "$DEVSHELL" '' 'bazel build //:gang')"
accepts "the step's own devShell" "$(workflow step bash '' "$DEVSHELL" 'bazel build //:gang')"
accepts "a step that enters the devShell for bazel" "$(workflow viadev bash '' '' 'nix develop -c bazel build //:gang')"
accepts "a step that never runs bazel" "$(workflow nobazel bash '' '' $'echo "build with bazel"\nmake')"
accepts "a step whose job default overrides a plain workflow default" "$(workflow override bash "$DEVSHELL" '' 'bazel test //...')"
rejects "a job default of plain bash over a devShell workflow default" "$(workflow reverse "$DEVSHELL" bash '' 'bazel test //...')"

action="$scratch/action.yml"
cat >"$action" <<'YAML'
name: a
description: a
runs:
  using: composite
  steps:
    - name: Build
      shell: bash
      run: bazel build //:gang
YAML
rejects "a composite action step in plain bash" "$action" 'action, step "Build"'
yq -i '.runs.steps[0].run = "nix develop -c bazel build //:gang"' "$action"
accepts "a composite action step through nix develop" "$action"
yq -i '.runs.steps[0].run = "bazel build //:gang" | .runs.steps[0].shell = "nix develop -c bash --noprofile --norc -euo pipefail {0}"' "$action"
accepts "a composite action step in the devShell" "$action"

# The workflows and actions checked in are the ones that must pass.
"$guard" || fail "a checked-in workflow runs bazel outside the devShell"
echo "check-devshell-bazel: a step that runs bazel outside the devShell is rejected, one inside it is not"
