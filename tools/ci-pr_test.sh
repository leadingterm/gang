#!/usr/bin/env bash
# Exercise the PR driver with a fake selector and Bazel, without a build.
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/gang-ci-pr-test.XXXXXXXX")
trap 'rm -rf "$scratch"' EXIT
mkdir -p "$scratch/repo/tools" "$scratch/tmp"
cp "$script_dir/ci-pr.sh" "$script_dir/ci-targets.sh" "$script_dir/devshell.sh" "$scratch/repo/tools/"
# The fake bazel on PATH stands in for the devShell's, so tools/devshell.sh must not enter one.
export IN_NIX_SHELL=selftest
mkdir "$scratch/nix"
cat > "$scratch/nix/nix" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'nix %s\n' "$*" >> "$LOG"
[[ ${FAIL_DARWIN:-0} != 1 ]]
SH
chmod +x "$scratch/nix/nix"
cat > "$scratch/repo/tools/lint.sh" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'lint %s\n' "$*" >> "$LOG"
[[ ${FAIL_LINT:-0} != 1 ]]
SH
cat > "$scratch/repo/tools/check-ci-cache.sh" <<'SH'
printf 'cache probe\n' >> "$LOG"
[[ ${FAIL_PROBE:-0} != 1 ]]
SH
cat > "$scratch/repo/tools/ci_pr_targets.py" <<'PY'
import os
import sys

with open(os.environ["LOG"], "a", encoding="utf-8") as stream:
    stream.write("selector " + " ".join(sys.argv[1:]) + "\n")
if os.environ.get("FAIL_SELECTOR") == "1":
    sys.exit(1)
print(os.environ["MANIFEST"])
PY
cat > "$scratch/bazel" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'bazel %s\n' "$1" >> "$LOG"
if [[ $1 == build && -n ${GANG_CI_EXECUTION_LOG:-} ]]; then
  [[ $2 == "--execution_log_compact_file=$GANG_CI_EXECUTION_LOG" && $3 == //:gang ]]
  touch "$GANG_CI_EXECUTION_LOG"
fi
if [[ $1 == test ]]; then
  for arg in "$@"; do
    case $arg in
      --target_pattern_file=*) cat "${arg#*=}" >> "$LOG" ;;
    esac
  done
fi
[[ ${FAIL_BAZEL:-0} != 1 ]]
SH
chmod +x "$scratch/repo/tools/lint.sh" "$scratch/bazel"
export LOG="$scratch/log" BAZEL="$scratch/bazel" TMPDIR="$scratch/tmp"
script="$scratch/repo/tools/ci-pr.sh"
export PATH="$scratch/nix:$PATH"
# The Darwin phase compiles macOS-only code with nothing else: no selector, no Bazel, and its failure fails the phase.
: > "$LOG"
"$script" base head darwin
printf 'nix run .#darwin-check\n' > "$scratch/expected-darwin"
cmp "$scratch/expected-darwin" "$LOG"
if FAIL_DARWIN=1 "$script" base head darwin; then
  echo 'a failing Darwin check was accepted' >&2
  exit 1
fi
export MANIFEST='{"lint":["//bazel/opentofu/runner:runner_clippy_test","//crates/gang-e2e:local_clippy_test","//crates/gang-server:gang_server_clippy_test"],"tests":["//crates/gang-e2e:local_unit_test","//crates/gang-server:gang_server_unit_test"],"build_binary":true,"e2e":false,"e2e_reason":"no changed file reaches //crates/gang-e2e:bundle","vfs_vm":false,"vfs_vm_reason":"no changed file reaches //e2e:vfs_linux_vm"}'
for phase in checks-1 checks-2 checks-3 checks-4 checks-5 checks-fixtures-1 checks-fixtures-2; do
  : > "$LOG"
  "$script" base head "$phase"
  awk '/^\/\// { print }' "$LOG" > "$scratch/$phase"
done
cat > "$scratch/expected-fixtures" <<'EOF'
//bazel/opentofu/runner:runner_clippy_test
//crates/gang-e2e:local_clippy_test
//crates/gang-e2e:local_unit_test
EOF
cat > "$scratch/expected-regular" <<'EOF'
//crates/gang-server:gang_server_clippy_test
//crates/gang-server:gang_server_unit_test
EOF
cat "$scratch/checks-fixtures-"[12] | LC_ALL=C sort > "$scratch/fixtures"
cmp "$scratch/expected-fixtures" "$scratch/fixtures"
# The fixture labels are dealt out in sorted order, so neither shard repeats or drops one.
printf '%s\n' //bazel/opentofu/runner:runner_clippy_test //crates/gang-e2e:local_unit_test > "$scratch/expected-fixtures-1"
printf '%s\n' //crates/gang-e2e:local_clippy_test > "$scratch/expected-fixtures-2"
cmp "$scratch/expected-fixtures-1" "$scratch/checks-fixtures-1"
cmp "$scratch/expected-fixtures-2" "$scratch/checks-fixtures-2"
cat "$scratch/checks-"[1-4] | LC_ALL=C sort > "$scratch/regular"
cmp "$scratch/expected-regular" "$scratch/regular"
printf '//crates/gang-server:gang_server_clippy_test\n' > "$scratch/expected-checks-4"
printf '//crates/gang-server:gang_server_unit_test\n' > "$scratch/expected-checks-1"
cmp "$scratch/expected-checks-4" "$scratch/checks-4"
cmp "$scratch/expected-checks-1" "$scratch/checks-1"
test ! -s "$scratch/checks-5"
# OpenTofu contracts need the toolchain seed that only the fixtures phases install.
MANIFEST='{"lint":["//crates/gang-server:gang_server_clippy_test"],"tests":["//infra/terraform/environments/example:example_contract","//infra/terraform/modules/deployment:deployment_contract"],"build_binary":false,"e2e":false,"e2e_reason":"no changed file reaches //crates/gang-e2e:bundle","vfs_vm":false,"vfs_vm_reason":"no changed file reaches //e2e:vfs_linux_vm"}'
for phase in checks-{1..5} checks-fixtures-{1,2}; do
  : > "$LOG"
  "$script" base head "$phase"
  awk '/^\/\/infra\// { print }' "$LOG" > "$scratch/infra-$phase"
done
printf '%s\n' //infra/terraform/environments/example:example_contract //infra/terraform/modules/deployment:deployment_contract > "$scratch/expected-infra"
cat "$scratch/infra-checks-fixtures-"[12] > "$scratch/infra-fixtures"
cmp "$scratch/expected-infra" "$scratch/infra-fixtures"
printf '%s\n' //infra/terraform/environments/example:example_contract > "$scratch/expected-infra-1"
printf '%s\n' //infra/terraform/modules/deployment:deployment_contract > "$scratch/expected-infra-2"
cmp "$scratch/expected-infra-1" "$scratch/infra-checks-fixtures-1"
cmp "$scratch/expected-infra-2" "$scratch/infra-checks-fixtures-2"
for phase in checks-{1..5}; do test ! -s "$scratch/infra-$phase"; done
MANIFEST='{"lint":["//crates/gang-engine:gang_engine_clippy_test"],"tests":["//crates/gang-engine:gang_engine_unit_test"],"build_binary":true,"e2e":false,"e2e_reason":"no changed file reaches //crates/gang-e2e:bundle","vfs_vm":false,"vfs_vm_reason":"no changed file reaches //e2e:vfs_linux_vm"}'
: > "$LOG"
for phase in checks-{1..5} checks-fixtures-{1,2}; do "$script" base head "$phase"; done
printf '%s\n' '//crates/gang-engine:gang_engine_clippy_test' '//crates/gang-engine:gang_engine_unit_test' > "$scratch/expected-moved"
awk '/^\/\// { print }' "$LOG" | LC_ALL=C sort > "$scratch/moved"
cmp "$scratch/expected-moved" "$scratch/moved"
: > "$LOG"
export MANIFEST='{"lint":["//crate:crate_clippy_test","//crate:crate_rustfmt_test"],"tests":["//crate:crate_unit_test"],"build_binary":true,"e2e":false,"e2e_reason":"no changed file reaches //crates/gang-e2e:bundle","vfs_vm":false,"vfs_vm_reason":"no changed file reaches //e2e:vfs_linux_vm"}'
"$script" base head portable
"$script" base head binary
GANG_CI_EXECUTION_LOG="$scratch/build.zst" "$script" base head binary
test -f "$scratch/build.zst"
for shard in 1 2 3 4; do
  "$script" base head "checks-$shard"
done
cat > "$scratch/expected" <<'EOF'
lint --portable
cache probe
selector base head
bazel build
selector base head
bazel build
selector base head
bazel test
//crate:crate_clippy_test
selector base head
bazel test
//crate:crate_rustfmt_test
selector base head
bazel test
//crate:crate_unit_test
selector base head
EOF
cmp "$scratch/expected" "$LOG"
: > "$LOG"
export MANIFEST='{"lint":["//:root_clippy_test"],"tests":[],"build_binary":false,"e2e":false,"e2e_reason":"no changed file reaches //crates/gang-e2e:bundle","vfs_vm":false,"vfs_vm_reason":"no changed file reaches //e2e:vfs_linux_vm"}'
"$script" base head binary
"$script" base head checks-1
cat > "$scratch/expected" <<'EOF'
selector base head
selector base head
bazel test
//:root_clippy_test
EOF
cmp "$scratch/expected" "$LOG"

# The binary phase says whether the e2e scenarios and the VFS VM test run and why, in the job output and the step summary.
for case in 'true|true|a changed file reaches' 'false|false|documentation only: no changed file reaches' 'true|false|a changed file reaches' 'false|true|a changed file reaches'; do
  IFS='|' read -r e2e vfs reason <<<"$case"
  : > "$LOG"
  output="$scratch/github-output" summary="$scratch/github-summary"
  : > "$output"; : > "$summary"
  MANIFEST="{\"lint\":[\"//:root_clippy_test\"],\"tests\":[],\"build_binary\":false,\"e2e\":$e2e,\"e2e_reason\":\"$reason the e2e harness\",\"vfs_vm\":$vfs,\"vfs_vm_reason\":\"$reason the VFS VM test\"}" \
    GITHUB_OUTPUT="$output" GITHUB_STEP_SUMMARY="$summary" "$script" base head binary
  [[ $(<"$output") == $'e2e='"$e2e"$'\nvfs_vm='"$vfs" ]] || { echo "binary phase output was $(<"$output"), not e2e=$e2e and vfs_vm=$vfs" >&2; exit 1; }
  grep -qF -- "$reason the e2e harness" "$summary" || { echo "the step summary does not state the e2e reason: $reason" >&2; exit 1; }
  grep -qF -- "$reason the VFS VM test" "$summary" || { echo "the step summary does not state the VFS VM reason: $reason" >&2; exit 1; }
  for gate in "E2E scenarios:$e2e" "VFS VM test:$vfs"; do
    if [[ ${gate#*:} == false ]]; then
      grep -q "^${gate%%:*}: skipped" "$summary" || { echo "a skip of ${gate%%:*} must say that it is a skip" >&2; exit 1; }
    else
      grep -q "^${gate%%:*}: run" "$summary" || { echo "${gate%%:*} must say that it runs" >&2; exit 1; }
    fi
  done
done
# The e2e bundle phase builds the harness bundle and nothing else.
: > "$LOG"
"$script" base head e2e-bundle
printf 'bazel build\n' > "$scratch/expected"
cmp "$scratch/expected" "$LOG"
while IFS= read -r manifest; do
  : > "$LOG"
  if env MANIFEST="$manifest" "$script" base head checks-1; then
    echo 'Invalid manifest was accepted' >&2
    exit 1
  fi
  printf 'selector base head\n' > "$scratch/expected"
  cmp "$scratch/expected" "$LOG"
done <<'EOF'
{}
{"lint":[],"tests":[],"build_binary":false}
{"lint":["//pkg:ok"],"tests":[],"extra":[]}
{"lint":["//pkg:ok"],"lint":["//pkg:ok"],"tests":[],"build_binary":false}
{"lint":["//pkg:ok"],"tests":["//pkg:bad\n//:injected"],"build_binary":true}
{"lint":["//pkg:../bad"],"tests":[],"build_binary":false}
{"lint":[1],"tests":[],"build_binary":false}
{"lint":["//pkg:ok"],"tests":[],"build_binary":"false"}
{"lint":["//pkg:ok"],"tests":"//pkg:ok","build_binary":false}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":"true","e2e_reason":"x"}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true,"e2e_reason":""}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true,"e2e_reason":"x\n::set-output name=e2e::false"}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true,"e2e_reason":5}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true,"e2e_reason":"x"}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true,"e2e_reason":"x","vfs_vm":"true","vfs_vm_reason":"x"}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true,"e2e_reason":"x","vfs_vm":true}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true,"e2e_reason":"x","vfs_vm":true,"vfs_vm_reason":""}
{"lint":["//pkg:ok"],"tests":[],"build_binary":false,"e2e":true,"e2e_reason":"x","vfs_vm":true,"vfs_vm_reason":"x\n::set-output name=vfs_vm::false"}
not json
EOF
export MANIFEST='{"lint":["//:root_clippy_test"],"tests":[],"build_binary":true,"e2e":false,"e2e_reason":"no changed file reaches //crates/gang-e2e:bundle","vfs_vm":false,"vfs_vm_reason":"no changed file reaches //e2e:vfs_linux_vm"}'
for phase_failure in 'portable FAIL_LINT' 'portable FAIL_PROBE' 'binary FAIL_SELECTOR' 'binary FAIL_BAZEL' 'checks-1 FAIL_BAZEL'; do
  read -r phase failure <<<"$phase_failure"
  : > "$LOG"
  if env "$failure=1" "$script" base head "$phase"; then
    echo "$failure was ignored" >&2
    exit 1
  fi
done
for bad_phase in '' checks-0 checks-6 e2e; do
  if "$script" base head "$bad_phase"; then
    echo "Invalid preflight phase was accepted: $bad_phase" >&2
    exit 1
  fi
done
if [[ -n $(find "$TMPDIR" -mindepth 1 -print -quit) ]]; then
  echo 'Temporary files were not cleaned up' >&2
  exit 1
fi
