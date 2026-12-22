#!/usr/bin/env bash
# The local-action guard accepts this repository and rejects a step whose action is not in a checkout made before it.
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
guard="$script_dir/check-local-actions.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

reset_root() {
  rm -rf "$scratch/root"
  mkdir -p "$scratch/root"
  cp -R "$script_dir/../.github" "$scratch/root/.github"
}
workflow="$scratch/root/.github/workflows/release.yml"
expect_failure() {
  if "$guard" --root "$scratch/root" >"$scratch/output" 2>&1; then fail "$1: accepted"; fi
  grep -q "$2" "$scratch/output" || fail "$1: rejected without saying why: $(cat "$scratch/output")"
}

reset_root
"$guard" --root "$scratch/root" || fail "this repository's workflows are rejected"

# The publish job checks the repository out into .source, so its actions are under .source.
reset_root
yq -i '(.jobs.publish.steps[] | select(.uses == "./.source/.github/actions/download-artifact") | .uses) = "./.github/actions/download-artifact"' "$workflow"
expect_failure 'a path outside the checkout' 'release.yml: job publish: ./.github/actions/download-artifact is not in any checkout'
[[ $(grep -c 'job publish' "$scratch/output") == 5 ]] || fail "all five publish downloads should be named: $(cat "$scratch/output")"

reset_root
yq -i 'del(.jobs.publish.steps[] | select((.uses // "") | test("^actions/checkout@")))' "$workflow"
expect_failure 'no checkout at all' 'job publish: ./.source/.github/actions/download-artifact is not in any checkout'

reset_root
yq -i '.jobs.publish.steps = [{"uses": "./.source/.github/actions/download-artifact"}] + .jobs.publish.steps' "$workflow"
expect_failure 'a step before its checkout' 'job publish: ./.source/.github/actions/download-artifact is not in any checkout'

reset_root
yq -i '(.jobs.publish.steps[] | select((.uses // "") | test("^actions/checkout@")) | .with.repository) = "other/repo"' "$workflow"
expect_failure 'a checkout of another repository' 'job publish: ./.source/.github/actions/download-artifact is not in any checkout'

reset_root
yq -i '.jobs.publish.steps += [{"uses": "./.github/actions/setup-nix"}]' "$workflow"
expect_failure 'a root path beside a .source checkout' 'job publish: ./.github/actions/setup-nix is not in any checkout'
echo "check-local-actions: every local action of a job is in a checkout made before it"
