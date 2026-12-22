#!/usr/bin/env bash
# PR preflight and the queue run portable lint; the queue also runs a separate nix-vm job.
# Rustfmt and Clippy for every x86 Rust target run in PR preflight and the full test shards.
# Portable lint checks BUILD sync, infra, scripts, workflows and flake evaluation; no Darwin compilation.
# With no arguments, run portable lint plus VM checks (x86_64 Linux/KVM).
# Usage: tools/lint.sh [--portable|--nix-vm]  (enters the devShell itself)
# VM checks require GANG_CONTROLLER_BINARY to point to a qualified ARM64 static gang binary.
set -euo pipefail
# The portable checks share no state, so their groups run side by side: the step takes as long as its
# slowest group rather than the sum. Each group's output and duration print as one block, in a fixed order.
portable_build() { "${BAZEL:-bazel}" run --config=local --remote_executor= --remote_cache= //:gazelle.check; }

portable_flake() {
  nix flake check --no-build --all-systems
  nix eval --raw .#packages.aarch64-darwin.darwin-check.drvPath >/dev/null
}

portable_python() {
  python3 tools/changelog.py check
  python3 -m unittest discover -s tools -p '*_test.py'
}

portable_ci() {
  tools/lint_test.sh
  tools/check-required-jobs_test.sh
  tools/queue-cancel_test.sh
  tools/check-artifact-downloads.sh
  tools/check-artifact-downloads_test.sh
  tools/check-local-actions.sh
  tools/check-local-actions_test.sh
  tools/ci-download_test.sh
  tools/check-devshell-bazel.sh
  tools/check-devshell-bazel_test.sh
  tools/setup-nix_test.sh
  tools/nix-vm_test.sh
  tools/ci-pr_test.sh
  tools/ci-targets_test.sh
  tools/ci-seeds_test.sh
}

portable_cache() {
  tools/ci-cache_test.sh
  tools/check-ci-cache_test.sh
  tools/ci-cache-policy_test.sh
  tools/ci-cache-fanin_test.sh
  bash tools/ci-cache-retention_test.sh
}

portable_release() {
  tools/release-notes_test.sh
  tools/release-ci_test.sh
  tools/verify-deployment_test.sh
  tools/publish-controller-image_test.sh
  tools/verify-remote-build_test.sh
}

portable_static() (
  tools/check-action-shell.sh --check-config
  tools/check-opentofu-tests.sh
  alejandra --check .
  shellcheck infra/scripts/*.sh tools/*.sh
  # actionlint requires a .git entry beside its configuration, workflows, and local actions.
  scratch=$(mktemp -d)
  trap 'rm -rf "$scratch"' EXIT
  cp -R .github .shellcheckrc "$scratch/"
  mkdir "$scratch/.git"
  cd "$scratch"
  actionlint
)

# run_concurrently FUNCTION...: runs each function in its own subshell at once, then prints each one's
# output and duration in argument order. A function stops at its first failing command; every
# function runs to the end, and the exit status is nonzero when any of them failed. On INT/TERM it
# flushes every unprinted group's log (and marks still-running groups) before exiting so a step
# timeout never hides which group stalled. Call it as a plain command: bash ignores `set -e` under
# `if`, `||` and `&&`, which would let a group run past a failure.
run_concurrently() {
  if (( $# == 0 )); then
    echo 'no lint groups to run' >&2
    return 1
  fi
  local logs failed index group
  local -a groups=("$@") pids=()
  local printed=0
  logs=$(mktemp -d)
  flush_on_signal() {
    local code=$1 signal=$2 idx g
    trap - EXIT INT TERM
    for ((idx = printed; idx < ${#groups[@]}; idx += 1)); do
      g=${groups[idx]}
      if [[ ! -e $logs/$g.done ]] && (( idx < ${#pids[@]} )); then
        kill -TERM "${pids[idx]}" 2>/dev/null || true
      fi
      if [[ -s $logs/$g ]]; then
        cat "$logs/$g"
      fi
      if [[ ! -e $logs/$g.done ]]; then
        echo "lint group ${g#portable_}: interrupted by $signal"
      fi
    done
    rm -rf "$logs"
    exit "$code"
  }
  trap 'rm -rf "$logs"' EXIT
  trap 'flush_on_signal 130 INT' INT
  trap 'flush_on_signal 143 TERM' TERM
  for group in "${groups[@]}"; do
    (
      SECONDS=0
      set +e
      (set -e; "$group")
      status=$?
      echo "lint group ${group#portable_}: ${SECONDS} s, exit $status"
      : >"$logs/$group.done"
      exit "$status"
    ) >"$logs/$group" 2>&1 &
    pids+=($!)
  done
  failed=0
  for ((index = 0; index < ${#groups[@]}; index += 1)); do
    wait "${pids[index]}" || failed=1
    cat "$logs/${groups[index]}"
    printed=$((index + 1))
  done
  trap - EXIT INT TERM
  rm -rf "$logs"
  return "$failed"
}

# Prints the name of every `portable_*` function, one per line: each is one group, so adding one adds
# its checks to the run. `declare -F` is a builtin of every bash; `compgen` is missing from the devShell's.
lint_groups() {
  local name
  while read -r _ _ name; do
    if [[ $name == portable_* ]]; then echo "$name"; fi
  done < <(declare -F)
}

portable() {
  export PYTHONDONTWRITEBYTECODE=1
  local groups
  mapfile -t groups < <(lint_groups)
  run_concurrently "${groups[@]}"
}

nix_vm() (
  if [[ $(uname -sm) != 'Linux x86_64' ]]; then
    echo 'The Nix VM checks require Linux x86_64.' >&2
    return 1
  fi
  if [[ -z ${GANG_CONTROLLER_BINARY:-} || ! -f $GANG_CONTROLLER_BINARY || ! -r $GANG_CONTROLLER_BINARY ]]; then
    echo 'Set GANG_CONTROLLER_BINARY to a readable, qualified ARM64 static gang binary for Nix VM checks.' >&2
    return 1
  fi
  local names name staged
  staged=$(mktemp -d)
  trap 'rm -rf "$staged"' EXIT
  mkdir -p "$staged/x86_64-linux"
  if [[ -n ${GANG_X86_64_BINARY:-} && -n ${GANG_ACTION_NETWORK_BINARY:-} ]]; then
    if [[ ! -f $GANG_X86_64_BINARY || ! -r $GANG_X86_64_BINARY || ! -f $GANG_ACTION_NETWORK_BINARY || ! -r $GANG_ACTION_NETWORK_BINARY ]]; then
      echo 'Both x86 binaries must be readable regular files.' >&2
      return 1
    fi
    cp "$GANG_X86_64_BINARY" "$staged/x86_64-linux/gang"
    cp "$GANG_ACTION_NETWORK_BINARY" "$staged/x86_64-linux/action_network"
  elif [[ -n ${GANG_X86_64_BINARY:-} || -n ${GANG_ACTION_NETWORK_BINARY:-} ]]; then
    echo 'Set both GANG_X86_64_BINARY and GANG_ACTION_NETWORK_BINARY, or neither.' >&2
    return 1
  else
    "${BAZEL:-bazel}" build --config=local --config=release //:gang //crates/gang-e2e:action_network
    cp "$("${BAZEL:-bazel}" cquery --config=local --config=release --output=files //:gang)" "$staged/x86_64-linux/gang"
    cp "$("${BAZEL:-bazel}" cquery --config=local --config=release --output=files //crates/gang-e2e:action_network)" "$staged/x86_64-linux/action_network"
  fi
  mkdir -p "$staged/aarch64-linux"
  cp "$GANG_CONTROLLER_BINARY" "$staged/aarch64-linux/gang"
  chmod +x "$staged/x86_64-linux/gang" "$staged/x86_64-linux/action_network" "$staged/aarch64-linux/gang"
  local -a checks=() link_args=(--no-link)
  names=$(nix eval --json .#checks.x86_64-linux --apply builtins.attrNames | jq -er 'sort | .[]')
  if [[ -z $names ]]; then
    echo 'No x86_64-linux Nix checks found.' >&2
    return 1
  fi
  local -a all_names=()
  mapfile -t all_names <<< "$names"
  local index=1 total=1 position=0 count=${#all_names[@]}
  if [[ ${NIX_VM_SHARD+x} ]]; then
    if [[ ! $NIX_VM_SHARD =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]] ||
      (( ${#BASH_REMATCH[1]} > ${#count} || ${#BASH_REMATCH[2]} > ${#count} )); then
      echo 'NIX_VM_SHARD must be index/total with 1 <= index <= total <= number of checks.' >&2
      return 1
    fi
    index=${BASH_REMATCH[1]}
    total=${BASH_REMATCH[2]}
    if (( index > total || total > ${#all_names[@]} )); then
      echo 'NIX_VM_SHARD must be index/total with 1 <= index <= total <= number of checks.' >&2
      return 1
    fi
  fi
  for name in "${all_names[@]}"; do
    if (( position % total + 1 == index )); then
      checks+=(".#checks.x86_64-linux.$name")
    fi
    ((position += 1))
  done
  if (( ${#checks[@]} == 0 )); then
    echo 'NIX_VM_SHARD selected no checks.' >&2
    return 1
  fi
  if [[ -n ${NIX_CHECK_RESULTS:-} ]]; then
    link_args=(--out-link "$NIX_CHECK_RESULTS")
  fi
  nix build "${link_args[@]}" --print-build-logs --no-write-lock-file --override-input gang-binaries "path:$staged" "${checks[@]}"
)

main() {
  if (( $# == 0 )); then
    portable
    nix_vm
  elif (( $# == 1 )); then
    case "$1" in
      --portable) portable ;;
      --nix-vm) nix_vm ;;
      *) echo "Usage: $0 [--portable|--nix-vm]" >&2; exit 2 ;;
    esac
  else
    echo "Usage: $0 [--portable|--nix-vm]" >&2
    exit 2
  fi
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
  . "$(dirname "$0")/devshell.sh"
  cd "$(dirname "$0")/.."
  main "$@"
fi
