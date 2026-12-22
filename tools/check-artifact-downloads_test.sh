#!/usr/bin/env bash
# The download guard accepts this repository and rejects a download that bypasses the local action, in a workflow job or
# in another action.
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
guard="$script_dir/check-artifact-downloads.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

reset_root() {
  rm -rf "$scratch/root"
  mkdir -p "$scratch/root"
  cp -R "$script_dir/../.github" "$scratch/root/.github"
}
raw='{"uses": "actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333", "with": {"name": "x", "path": "y"}}'

reset_root
"$guard" --root "$scratch/root" || fail "this repository's downloads are rejected"

reset_root
yq -i ".jobs.nix-vm.steps += [$raw]" "$scratch/root/.github/workflows/ci.yml"
if "$guard" --root "$scratch/root" >"$scratch/output" 2>&1; then fail "a raw download in a job was accepted"; fi
grep -q 'ci.yml: job nix-vm:.*without the local download-artifact action' "$scratch/output" || fail "the job was not named: $(cat "$scratch/output")"

reset_root
yq -i ".runs.steps += [$raw]" "$scratch/root/.github/actions/run-e2e/action.yml"
if "$guard" --root "$scratch/root" >"$scratch/output" 2>&1; then fail "a raw download in an action was accepted"; fi
grep -q 'run-e2e/action.yml: action:' "$scratch/output" || fail "the action was not named: $(cat "$scratch/output")"
reset_root
yq -i ".jobs.publish.steps += [$raw]" "$scratch/root/.github/workflows/release.yml"
if "$guard" --root "$scratch/root" >"$scratch/output" 2>&1; then fail "a raw download in the release publish job was accepted"; fi
grep -q 'release.yml: job publish:' "$scratch/output" || fail "the publish job was not named: $(cat "$scratch/output")"
echo "check-artifact-downloads: every download goes through the local action"
