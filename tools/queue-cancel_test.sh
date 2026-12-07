#!/usr/bin/env bash
# The queue-cancel workflow cancels exactly the unfinished CI runs whose merge-queue branch is gone.
# Its trigger and privileges are pinned, and its step runs against a fake `gh` that answers like the
# API (jq applied), so the decision is executed, not just read.
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
workflow="$script_dir/../.github/workflows/queue-cancel.yml"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

fail() { echo "$1" >&2; exit 1; }

yq -o=json '.' "$workflow" | jq -e '
  (.on | keys) == ["schedule", "workflow_dispatch", "workflow_run"]
  and .on.workflow_run == {"workflows": ["CI"], "types": ["requested"]}
  and .permissions == {} and (.jobs | keys) == ["cancel"]
  and .jobs.cancel.permissions == {"actions": "write", "contents": "read"}
  and ([.jobs.cancel.steps[] | select(has("uses"))] == [])
  and (.jobs.cancel.steps | length == 1)
' >/dev/null || fail "queue-cancel workflow shape is wrong"
yq -er '.jobs.cancel.steps[0].run' "$workflow" >"$scratch/step.sh"

mkdir "$scratch/bin"
cat >"$scratch/bin/gh" <<'GH'
#!/usr/bin/env bash
# gh run list --workflow ci.yml --event merge_group ... | gh api --paginate .../matching-refs/... --jq E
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
export CALLS="$scratch/calls" CANCELLED="$scratch/cancelled" RUNS="$scratch/runs.json" REFS="$scratch/refs.json" CANCEL_FAILS=0
q=gh-readonly-queue/main
cat >"$REFS" <<JSON
[{"ref": "refs/heads/$q/pr-1-aaa"}, {"ref": "refs/heads/$q/pr-2-bbb"}]
JSON
cat >"$RUNS" <<JSON
[
  {"databaseId": 11, "status": "in_progress", "headBranch": "$q/pr-1-aaa"},
  {"databaseId": 12, "status": "queued", "headBranch": "$q/pr-3-ccc"},
  {"databaseId": 13, "status": "completed", "headBranch": "$q/pr-4-ddd"},
  {"databaseId": 14, "status": "in_progress", "headBranch": "$q/pr-5-eee"},
  {"databaseId": 15, "status": "waiting", "headBranch": "$q/pr-2-bbb"},
  {"databaseId": 16, "status": "queued", "headBranch": "$q/pr-2-bbbb"}
]
JSON

run_step() {
  : >"$CALLS"
  : >"$CANCELLED"
  DRY_RUN=${1:-false} bash --noprofile --norc -euo pipefail "$scratch/step.sh" >"$scratch/log" 2>&1
}
cancelled() { sort -n "$CANCELLED" | paste -sd, -; }

run_step || { cat "$scratch/log" >&2; fail "the step failed"; }
[[ $(cancelled) == 12,14,16 ]] || fail "wrong runs cancelled: $(cancelled)"

run_step true || fail "the dry run failed"
[[ ! -s $CANCELLED ]] || fail "a dry run cancelled runs: $(cancelled)"
grep -q 'Superseded CI run 12 ' "$scratch/log" || fail "the dry run did not name the runs it would cancel"

printf '[]\n' >"$REFS"
run_step || fail "an empty queue failed the step"
[[ $(cancelled) == 11,12,14,15,16 ]] || fail "with no live group every unfinished run is superseded: $(cancelled)"

# A cancel can fail because the run finished in the meantime, which is fine, or for any other reason.
CANCEL_FAILS=12 VIEW_STATUS=queued run_step && fail "a failed cancel of a run that is still queued was ignored"
CANCEL_FAILS=12 VIEW_STATUS=completed run_step || { cat "$scratch/log" >&2; fail "a run that finished before its cancel failed the step"; }
echo "queue-cancel: cancels exactly the unfinished CI runs whose queue branch is gone"
