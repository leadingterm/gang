#!/usr/bin/env bash
# The regression list's grammar and the verdict on a `go test -v` run, which the Bazel regression
# test and the Nix check phase share. Builtins only.
set -euo pipefail

# shellcheck source=tools/opentofu-regressions.sh
. "$REGRESSIONS_LIB"

scratch=${TEST_TMPDIR:?}
list="$scratch/regressions"
results="$scratch/results"

write() { printf '%s' "$1" >"$list"; }
read_list() { regressions_read "$list"; }
verdict() {
  printf '%s' "$1" >"$results"
  read_list
  regressions_verify "$results"
}
expect_failure() {
  local description=$1
  shift
  if "$@" 2>/dev/null; then
    echo "accepted: $description" >&2
    exit 1
  fi
}

write $'TestAlpha\nTestBeta_\n'
read_list
[[ ${#REGRESSIONS[@]} -eq 2 && ${REGRESSIONS[1]} == TestBeta_ ]] || { echo "wrong names: ${REGRESSIONS[*]}" >&2; exit 1; }
[[ $(regressions_pattern) == '^(TestAlpha|TestBeta_)' ]] || { echo "wrong pattern: $(regressions_pattern)" >&2; exit 1; }

write ""
expect_failure 'an empty list' read_list
write $'\n'
expect_failure 'a list holding only a newline' read_list
write $'TestAlpha'
expect_failure 'a last line without its newline' read_list
write $'TestAlpha\n\nTestBeta\n'
expect_failure 'a blank line between names' read_list
write $'TestAlpha\n\n'
expect_failure 'a blank last line' read_list
write $'Alpha\n'
expect_failure 'a name that is not a Go test' read_list
write $'TestAlpha|TestBeta\n'
expect_failure 'a regular expression instead of a name' read_list
expect_failure 'a missing list' regressions_read "$scratch/absent"

write $'TestAlpha\nTestBeta_\n'
pass=$'=== RUN   TestAlpha\n--- PASS: TestAlpha (0.00s)\n=== RUN   TestBeta_one\n    --- PASS: TestBeta_one (0.00s)\n--- PASS: TestBeta_one (0.00s)\nPASS\n'
verdict "$pass"
expect_failure 'a regression that never ran' verdict $'--- PASS: TestAlpha (0.00s)\nPASS\n'
expect_failure 'a skipped regression' verdict "${pass}--- SKIP: TestAlpha (0.00s)"$'\n'
expect_failure 'a skipped subtest' verdict "${pass}    --- SKIP: TestBeta_two (0.00s)"$'\n'
expect_failure 'a failed regression' verdict "${pass}--- FAIL: TestBeta_two (0.00s)"$'\n'
expect_failure 'a failure on the last line without a newline' verdict "${pass}--- FAIL: TestAlpha (0.00s)"
verdict "${pass}--- FAIL: TestUnrelated (0.00s)"$'\n'
verdict "--- PASS: TestAlpha (0.00s)"$'\n--- PASS: TestBeta_x (0.00s)'
echo "OpenTofu regression list and verdict: grammar and verdicts hold"
