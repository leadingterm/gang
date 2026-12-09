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

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
stub_term_slow() {
  echo slow-started
  : >"$scratch/slow-ready"
  while [[ ! -e $scratch/stop ]]; do sleep 0.05; done
}
stub_term_fast() {
  echo fast-done
  : >"$scratch/fast-ready"
}
run_concurrently stub_term_slow stub_term_fast >"$scratch/term.out" 2>&1 &
runner_pid=$!
for _ in $(seq 1 100); do
  if [[ -e $scratch/slow-ready && -e $scratch/fast-ready ]]; then break; fi
  sleep 0.05
done
[[ -e $scratch/slow-ready && -e $scratch/fast-ready ]] || fail "interruption fixture did not become ready"
# Give the fast group's subshell a beat to write its completion line and .done marker.
sleep 0.2
kill -TERM "$runner_pid"
wait "$runner_pid"
status=$?
: >"$scratch/stop"
out=$(<"$scratch/term.out")
(( status == 143 )) || fail "TERM interruption exited $status instead of 143: $out"
[[ $out == *"slow-started"*"lint group stub_term_slow: interrupted by TERM"*"fast-done"*"lint group stub_term_fast: "*", exit 0"* ]] || fail "TERM interruption did not flush both in-flight and completed groups in order: $out"
[[ $out != *"lint group stub_term_fast: interrupted by TERM"* ]] || fail "completed group was misreported as interrupted: $out"

listed=" $(lint_groups | tr '\n' ' ')"
for group in build cache ci flake python release static; do
  [[ $listed == *" portable_$group "* ]] || fail "group $group is not listed: $listed"
done
[[ $listed != *" lint_groups "* && $listed != *" portable "* ]] || fail "the group list names its own plumbing: $listed"
echo "lint group runner: groups run concurrently, report in order, and fail the run when any fails"
