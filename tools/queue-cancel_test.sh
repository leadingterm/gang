#!/usr/bin/env bash
# The queue-cancel workflow cancels exactly the unfinished CI runs whose merge-queue branch is gone and
# whose commit never reached the default branch: a run of a merged commit, which is a re-run, is left alone.
# Its trigger and privileges are pinned, and its step runs against a fake `gh` that answers like the
# API (jq applied), so the decision is executed, not just read. The compare answers are the real ones,
# recorded 2026-12-22 from leadingterm/gang: `behind` for a commit already in main, `identical` for main's
# tip, `diverged`/`ahead` for a dead group's, and for an unknown commit exit 1 with "gh: Not Found (HTTP 404)".
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
workflow="$script_dir/../.github/workflows/queue-cancel.yml"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

fail() { echo "$1" >&2; exit 1; }

yq -o=json '.' "$workflow" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  def expect($found; $wanted; $message): require($found == $wanted; "\($message): expected \($wanted | tojson), found \($found | tojson)");
  expect(.on | keys; ["schedule", "workflow_dispatch", "workflow_run"]; "the workflow runs on a schedule, by hand and when a CI run is requested") |
  expect(.on.workflow_run; {"workflows": ["CI"], "types": ["requested"]}; "the workflow_run trigger") |
  expect(.permissions; {}; "no workflow-level permissions") |
  expect(.jobs | keys; ["cancel"]; "one job") |
  expect(.jobs.cancel.permissions; {"actions": "write", "contents": "read"}; "the permissions of the job") |
  expect([.jobs.cancel.steps[] | select(has("uses"))]; []; "no step uses an action") |
  expect(.jobs.cancel.steps | length; 1; "one step")
' >/dev/null || fail "queue-cancel workflow shape is wrong"
yq -er '.jobs.cancel.steps[0].run' "$workflow" >"$scratch/step.sh"

mkdir "$scratch/bin"
cat >"$scratch/bin/gh" <<'GH'
#!/usr/bin/env bash
# gh run list --workflow ci.yml --event merge_group ... | gh api --paginate .../matching-refs/... --jq E
# | gh api repos/org/repo --jq E | gh api repos/org/repo/compare/main...SHA --jq E
# | gh run cancel ID | gh run view ID --json status --jq E
set -euo pipefail
echo "$*" >>"$CALLS"
expr=
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do if [[ ${args[i]} == --jq ]]; then expr=${args[i + 1]}; fi; done
case "$1 $2" in
  "run list")
    [[ " $* " == *" --workflow ci.yml "* && " $* " == *" --event merge_group "* ]] || exit 1
    cat "$RUNS"
    ;;
  "api --paginate")
    [[ $3 == repos/org/repo/git/matching-refs/heads/gh-readonly-queue ]] || exit 1
    jq -r "$expr" "$REFS"
    ;;
  "api repos/org/repo")
    [[ $# == 4 ]] || exit 1
    jq -rn '{default_branch: "main"}' | jq -r "$expr"
    ;;
  "api repos/org/repo/compare/main..."*)
    sha=${2#repos/org/repo/compare/main...}
    relation=$(awk -v sha="$sha" '$1 == sha { print $2 }' "$COMPARE")
    if [[ -z $relation || $relation == error ]]; then
      echo 'gh: Not Found (HTTP 404)' >&2
      exit 1
    fi
    jq -rn --arg status "$relation" '{status: $status}' | jq -r "$expr"
    ;;
  "run cancel")
    [[ $3 != "$CANCEL_FAILS" ]] || exit 1
    echo "$3" >>"$CANCELLED"
    ;;
  "run view")
    jq -rn --arg status "${VIEW_STATUS:?}" '{status: $status}' | jq -r "$expr"
    ;;
  *) exit 2 ;;
esac
GH
chmod +x "$scratch/bin/gh"
export PATH="$scratch/bin:$PATH" GH_TOKEN=token GH_REPO=org/repo
export CALLS="$scratch/calls" CANCELLED="$scratch/cancelled" RUNS="$scratch/runs.json" REFS="$scratch/refs.json" COMPARE="$scratch/compare" CANCEL_FAILS=0
q=gh-readonly-queue/main
cat >"$REFS" <<JSON
[{"ref": "refs/heads/$q/pr-1-aaa"}, {"ref": "refs/heads/$q/pr-2-bbb"}]
JSON
cat >"$RUNS" <<JSON
[
  {"databaseId": 11, "status": "in_progress", "headBranch": "$q/pr-1-aaa", "headSha": "s11"},
  {"databaseId": 12, "status": "queued", "headBranch": "$q/pr-3-ccc", "headSha": "s12"},
  {"databaseId": 13, "status": "completed", "headBranch": "$q/pr-4-ddd", "headSha": "s13"},
  {"databaseId": 14, "status": "in_progress", "headBranch": "$q/pr-5-eee", "headSha": "s14"},
  {"databaseId": 15, "status": "waiting", "headBranch": "$q/pr-2-bbb", "headSha": "s15"},
  {"databaseId": 16, "status": "queued", "headBranch": "$q/pr-2-bbbb", "headSha": "s16"},
  {"databaseId": 17, "status": "queued", "headBranch": "$q/pr-6-fff", "headSha": "s17"},
  {"databaseId": 18, "status": "queued", "headBranch": "$q/pr-7-ggg", "headSha": "s18"}
]
JSON
# 12 is a dead group (ahead of main), 14 a re-run of a merged commit, 16 a dead group diverged from main,
# 17 a re-run of main's tip, 18 a commit the API does not know.
cat >"$COMPARE" <<TXT
s11 diverged
s12 ahead
s14 behind
s15 diverged
s16 diverged
s17 identical
s18 error
TXT

run_step() {
  : >"$CALLS"
  : >"$CANCELLED"
  DRY_RUN=${1:-false} bash --noprofile --norc -euo pipefail "$scratch/step.sh" >"$scratch/log" 2>&1
}
cancelled() { sort -n "$CANCELLED" | paste -sd, -; }

run_step || { cat "$scratch/log" >&2; fail "the step failed"; }
[[ $(cancelled) == 12,16 ]] || fail "only the dead groups are cancelled, not re-runs of merged commits nor runs whose commit is unknown: $(cancelled)"
grep -q 'Merged CI run 14 ' "$scratch/log" || fail "a re-run of a merged commit was not reported as left alone"
grep -q '::warning.*CI run 18 ' "$scratch/log" || fail "a run whose commit could not be compared was left alone silently"

run_step true || fail "the dry run failed"
[[ ! -s $CANCELLED ]] || fail "a dry run cancelled runs: $(cancelled)"
grep -q 'Superseded CI run 12 ' "$scratch/log" || fail "the dry run did not name the runs it would cancel"

printf '[]\n' >"$REFS"
run_step || fail "an empty queue failed the step"
[[ $(cancelled) == 11,12,15,16 ]] || fail "with no live group every unfinished run of an unmerged commit is superseded: $(cancelled)"

# A cancel can fail because the run finished in the meantime, which is fine, or for any other reason.
CANCEL_FAILS=12 VIEW_STATUS=queued run_step && fail "a failed cancel of a run that is still queued was ignored"
CANCEL_FAILS=12 VIEW_STATUS=completed run_step || { cat "$scratch/log" >&2; fail "a run that finished before its cancel failed the step"; }
echo "queue-cancel: cancels exactly the unfinished CI runs of dead groups and leaves re-runs of merged commits"
