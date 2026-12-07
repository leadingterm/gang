#!/usr/bin/env bash
# The concurrent group runner of lint.sh: every group runs to its end, a group stops at its first
# failing command, any failure fails the run, and output comes back in argument order.
set -euo pipefail

# shellcheck source=tools/lint.sh
. "$(dirname "$0")/lint.sh"

stub_slow() { sleep 0.3; echo slow-ran; }
stub_fast() { echo fast-ran; }
stub_broken() { echo broken-before; false; echo broken-after; }

fail() { echo "$1" >&2; exit 1; }

# Bash ignores `set -e` for everything under a command that is part of `||`, `&&` or `if`, so these
# runs are plain commands whose status is read afterwards, as lint.sh runs them.
set +e
out=$(run_concurrently stub_slow stub_fast)
status=$?
(( status == 0 )) || fail "passing groups failed the run"
[[ $out == *"slow-ran"*"fast-ran"* ]] || fail "output is not in argument order: $out"
[[ $out == *"lint group stub_slow: "* && $out == *", exit 0"* ]] || fail "no duration and status line: $out"

out=$(run_concurrently stub_slow stub_broken stub_fast)
status=$?
(( status != 0 )) || fail "a failing group did not fail the run"
[[ $out == *"slow-ran"* && $out == *"fast-ran"* ]] || fail "a failure stopped the other groups: $out"
[[ $out == *"broken-before"* ]] || fail "the failing group's output is missing: $out"
[[ $out != *"broken-after"* ]] || fail "a group went on after its first failing command: $out"
[[ $out == *"lint group stub_broken: "*", exit 1"* ]] || fail "the failing group's status is not reported: $out"

out=$(run_concurrently 2>&1)
status=$?
[[ $out == *"no lint groups"* ]] || fail "an empty run did not say why: $out"
(( status != 0 )) || fail "a run without groups passed"

listed=" $(lint_groups | tr '\n' ' ')"
for group in build cache ci flake python release static; do
  [[ $listed == *" portable_$group "* ]] || fail "group $group is not listed: $listed"
done
[[ $listed != *" lint_groups "* && $listed != *" portable "* ]] || fail "the group list names its own plumbing: $listed"
echo "lint group runner: groups run concurrently, report in order, and fail the run when any fails"
