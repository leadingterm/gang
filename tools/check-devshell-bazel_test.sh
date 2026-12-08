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

# Scripts: one that runs bazel enters the devShell itself by sourcing devshell.sh, so no step has to.
repo="$scratch/repo"
mkdir -p "$repo/tools" "$repo/infra/scripts"
script() { # PATH BODY
  printf '#!/usr/bin/env bash\nset -euo pipefail\n%s\n' "$2" >"$repo/$1"
}
flags_script() { # NAME PATH BODY
  script "$2" "$3"
  if "$guard" --root "$repo" "$scratch/action.yml" >"$scratch/out" 2>&1; then echo accepted; else echo rejected; fi
  rm -f "$repo/$2"
}
expect_script() { # EXPECTED NAME PATH BODY
  local got
  got=$(flags_script "$2" "$3" "$4")
  [[ $got == "$1" ]] || { cat "$scratch/out" >&2; fail "$got, expected $1: $2"; }
}
ENTER=$'. "$(dirname "$0")/devshell.sh"'
expect_script rejected "a script that runs bazel and does not enter the devShell" tools/builds.sh $'"${BAZEL:-bazel}" build //:gang'
expect_script rejected "a script that runs bare bazel" tools/builds.sh 'bazel build //:gang'
expect_script rejected "an exec of bazel" infra/scripts/execs.sh 'exec bazel test //...'
expect_script rejected "bazel after a command separator" tools/builds.sh 'cd x && bazel build //:gang'
expect_script rejected "bazel in a command substitution" tools/builds.sh $'out=$(bazel info output_base)'
expect_script rejected "a mention of devshell.sh that does not source it" tools/builds.sh $'echo devshell.sh\nbazel build //:gang'
expect_script accepted "a script that sources devshell.sh before bazel" tools/builds.sh "$ENTER"$'\n"${BAZEL:-bazel}" build //:gang'
expect_script accepted "a script that sources devshell.sh with source" infra/scripts/execs.sh $'source "$(dirname "$0")/devshell.sh"\nexec bazel test //...'
expect_script accepted "a script that only mentions bazel" tools/mentions.sh $'# bazel build is slow\necho "run bazel build"'
expect_script accepted "a script that calls another script" tools/calls.sh 'tools/builds.sh'
expect_script accepted "a selftest that runs a fake bazel" tools/builds_test.sh 'bazel build //:fake'
# The one owner of the rule: devshell.sh enters the devShell unless it is in it or the caller names a bazel.
printf '%s\n' 'name: t' >"$scratch/action.yml"
cp "$script_dir/devshell.sh" "$scratch/devshell.sh"
printf '#!/usr/bin/env bash\nset -euo pipefail\n. "%s/devshell.sh"\necho entered "$@"\n' "$scratch" >"$scratch/entry.sh"
chmod +x "$scratch/entry.sh"
mkdir "$scratch/nixbin"
cat >"$scratch/nixbin/nix" <<'SH'
#!/usr/bin/env bash
[[ $1 == develop && $2 == -c ]] || exit 9
shift 2
IN_NIX_SHELL=impure exec "$@"
SH
chmod +x "$scratch/nixbin/nix"
[[ $(env -u IN_NIX_SHELL -u BAZEL PATH="$scratch/nixbin:$PATH" "$scratch/entry.sh" a b) == "entered a b" ]] || fail "devshell.sh did not re-enter the devShell with the caller's arguments"
[[ $(env -u BAZEL IN_NIX_SHELL=1 PATH="$scratch/missing:/usr/bin:/bin" "$scratch/entry.sh" a) == "entered a" ]] || fail "devshell.sh re-entered the devShell from inside it"
[[ $(env -u IN_NIX_SHELL BAZEL=/fake PATH="$scratch/missing:/usr/bin:/bin" "$scratch/entry.sh" a) == "entered a" ]] || fail "devshell.sh entered the devShell for a caller that names its own bazel"

# The workflows and actions checked in are the ones that must pass.
"$guard" || fail "a checked-in workflow runs bazel outside the devShell"
echo "check-devshell-bazel: a step that runs bazel outside the devShell is rejected, one inside it is not"
