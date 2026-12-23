#!/usr/bin/env bash
# ci-download.sh against a fake `gh` that serves real responses recorded from leadingterm/gang on 2026-12-22:
# the first two pages (per_page=2, as `gh api --paginate` walks them) of run 51079952817's artifact listing, the zip of
# its gang-amis artifact (430 bytes, whose sha256 is the digest the listing reports) and the 404 for an unknown
# artifact. A stalled or failing `gh` is injected per case; the stall needs a real wait, one second long.
# Not recordable: GitHub's 403 for an exhausted rate limit, so its text is the documented one.
set -euo pipefail
script=$(cd "$(dirname "$0")" && pwd)/ci-download.sh
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

cat >"$scratch/page1.json" <<'JSON'
{"total_count":7,"artifacts":[{"id":17563753646,"node_id":"MDg6QXJ0aWZhY3QxNzU2Mzc1MzY0Ng==","name":"gang-amis","size_in_bytes":430,"url":"https://api.github.com/repos/leadingterm/gang/actions/artifacts/17563753646","archive_download_url":"https://api.github.com/repos/leadingterm/gang/actions/artifacts/17563753646/zip","expired":false,"digest":"sha256:dc78beb7f262b7771192e4832bdf09bf39e66b196130e56c3707ad52bcc28364","created_at":"2026-12-22T15:40:18Z","updated_at":"2026-12-22T15:40:18Z","expires_at":"2026-12-23T15:40:17Z","workflow_run":{"id":51079952817,"repository_id":1455871115,"head_repository_id":1455871115,"head_branch":"v0.4.14","head_sha":"2460cf4d54938e6cd73e2d5e90caad9b21e3a273"}},{"id":17562837867,"node_id":"MDg6QXJ0aWZhY3QxNzU2MjgzNzg2Nw==","name":"gang-aarch64-apple-darwin","size_in_bytes":23990451,"url":"https://api.github.com/repos/leadingterm/gang/actions/artifacts/17562837867","archive_download_url":"https://api.github.com/repos/leadingterm/gang/actions/artifacts/17562837867/zip","expired":false,"digest":"sha256:23a81cf520ea8e39add3f2722b4a4e208b6049c3c6bde92fa493bfafc2f9d7bf","created_at":"2026-12-22T15:36:44Z","updated_at":"2026-12-22T15:36:44Z","expires_at":"2027-03-22T15:05:01Z","workflow_run":{"id":51079952817,"repository_id":1455871115,"head_repository_id":1455871115,"head_branch":"v0.4.14","head_sha":"2460cf4d54938e6cd73e2d5e90caad9b21e3a273"}}]}
JSON
cat >"$scratch/page2.json" <<'JSON'
{"total_count":7,"artifacts":[{"id":17561381151,"node_id":"MDg6QXJ0aWZhY3QxNzU2MTM4MTE1MQ==","name":"image-x86_64","size_in_bytes":560558572,"url":"https://api.github.com/repos/leadingterm/gang/actions/artifacts/17561381151","archive_download_url":"https://api.github.com/repos/leadingterm/gang/actions/artifacts/17561381151/zip","expired":false,"digest":"sha256:706bffe51d06c34396a83aa76d3896193318fb0d3c6dccedda9304df073f1e82","created_at":"2026-12-22T15:10:01Z","updated_at":"2026-12-22T15:10:01Z","expires_at":"2026-12-23T15:09:58Z","workflow_run":{"id":51079952817,"repository_id":1455871115,"head_repository_id":1455871115,"head_branch":"v0.4.14","head_sha":"2460cf4d54938e6cd73e2d5e90caad9b21e3a273"}},{"id":17560985909,"node_id":"MDg6QXJ0aWZhY3QxNzU2MDk4NTkwOQ==","name":"gang-controller","size_in_bytes":38072774,"url":"https://api.github.com/repos/leadingterm/gang/actions/artifacts/17560985909","archive_download_url":"https://api.github.com/repos/leadingterm/gang/actions/artifacts/17560985909/zip","expired":false,"digest":"sha256:5f8c4f64f3a1c3094eb21d6d1564ad35a4928fd24448f1f30b8106f596717ed0","created_at":"2026-12-22T15:06:47Z","updated_at":"2026-12-22T15:06:47Z","expires_at":"2026-12-23T15:06:44Z","workflow_run":{"id":51079952817,"repository_id":1455871115,"head_repository_id":1455871115,"head_branch":"v0.4.14","head_sha":"2460cf4d54938e6cd73e2d5e90caad9b21e3a273"}}]}
JSON
base64 -d >"$scratch/amis.zip" <<'ZIP'
UEsDBBQACAAIAAh9ll0AAAAAAAAAAAAAAAAOAAAAZ2FuZy1hbWlzLmpzb27NkE1uWzEMBvfvFILWMUCJFEXlMgFFUrUXeQZs9wcIfPfATRt0UXTd/XxDcN62lLLqxY5M+Tm9bSmllK9HrY3zc8o+cRVfJkhmC8MUJgeGN6DSkBf3qg2k4UQZLtVnHSsgqEEfsPLTh1HtdjrvL7F/O13O+2vst4d9FJptzUYKVirp8imGY+DCwV4hUFtToJBupLXUpjaqQhnFRqP6236JL6fzfv18IKUcXw/7+XI7HsrjkL6eDuAETb2OQdWNAn+tP+Dvcb0d6ifLc7H1iEBj4Cn5J3rfUro/VvmH8MvfixXCIgTNFWLFAMK+us+GYwALiCBHsc7dzLlOmSa+fCKtMqIb/k/FihJXRXDUriH0r2IBbTFMdkCVLvWPYtt9ewdQSwcICZTC2yABAABoAgAAUEsBAi0DFAAIAAgACH2WXQmUwtsgAQAAaAIAAA4AAAAAAAAAAAAgAKSBAAAAAGdhbmctYW1pcy5qc29uUEsFBgAAAAABAAEAPAAAAFwBAAAAAA==
ZIP
digest="sha256:$(sha256sum <"$scratch/amis.zip" | cut -d ' ' -f 1)"
amis=17563753646 controller=17560985909
[[ $digest == "$(jq -r '.artifacts[0].digest' "$scratch/page1.json")" ]] || fail "the recorded zip is not the recorded digest's"

mkdir "$scratch/bin"
cat >"$scratch/bin/gh" <<'GH'
#!/usr/bin/env bash
# gh api --paginate repos/org/repo/actions/runs/7/artifacts?per_page=100 --jq E | gh api repos/org/repo/actions/artifacts/ID/zip
set -euo pipefail
echo "$*" >>"$CALLS"
[[ $1 == api ]] || exit 2
case $2 in
  --paginate)
    [[ $3 == 'repos/org/repo/actions/runs/7/artifacts?per_page=100' && $4 == --jq ]] || exit 2
    case $LIST_MODE in
      fail-first) if [[ ! -e $LIST_STATE ]]; then : >"$LIST_STATE"; echo 'gh: Bad Gateway (HTTP 502)' >&2; exit 1; fi ;;
      fail) echo 'gh: Bad Gateway (HTTP 502)' >&2; exit 1 ;;
      after-first-page) jq -r "$5" "$LISTING/page1.json"; echo 'gh: Bad Gateway (HTTP 502)' >&2; exit 1 ;;
      ok) ;;
    esac
    for page in "$LISTING"/page*.json; do jq -r "$5" "$page"; done
    ;;
  repos/org/repo/actions/artifacts/*/zip)
    id=${2#repos/org/repo/actions/artifacts/}; id=${id%/zip}
    case $ZIP_MODE in
      stall-first) if [[ ! -e $STATE ]]; then : >"$STATE"; exec sleep 30; fi ;;
      stall) exec sleep 30 ;;
      fail-first) if [[ ! -e $STATE ]]; then : >"$STATE"; echo 'gh: Bad Gateway (HTTP 502)' >&2; exit 1; fi ;;
      limited) echo 'gh: API rate limit exceeded for installation ID 1. (HTTP 403)' >&2; exit 1 ;;
      unknown) echo 'gh: Not Found (HTTP 404)' >&2; exit 1 ;;
      ok) ;;
    esac
    cat "$ZIP"
    ;;
  *) exit 2 ;;
esac
GH
chmod +x "$scratch/bin/gh"
export PATH="$scratch/bin:$PATH" CALLS="$scratch/calls" LISTING="$scratch" STATE="$scratch/state" LIST_STATE="$scratch/list-state" ZIP="$scratch/amis.zip"
export GH_TOKEN=token GH_REPO=org/repo RUN_ID=7

run() { # [LIMIT=SECONDS] ENV... ; runs the script with a limit of 60 s unless the case is about the limit
  local -a environment=()
  local limit=60 argument
  for argument in "$@"; do
    if [[ $argument == LIMIT=* ]]; then limit=${argument#LIMIT=}; else environment+=("$argument"); fi
  done
  : >"$CALLS"; rm -rf "$scratch/dest" "$STATE" "$LIST_STATE"
  env DEST="$scratch/dest" MERGE_MULTIPLE=false ZIP_MODE=ok LIST_MODE=ok "${environment[@]}" "$script" "$limit" >"$scratch/out" 2>&1 || return 1
}
zips() { grep -c '/zip$' "$CALLS" || true; }
listings() { grep -c -- '--paginate' "$CALLS" || true; }
files() { (cd "$scratch/dest" && find . -type f | sort | paste -sd ' ' -); }

run ARTIFACT_NAME=gang-amis || { cat "$scratch/out" >&2; fail "a named artifact failed"; }
[[ $(files) == ./gang-amis.json ]] || fail "a named artifact is extracted into the destination: $(files)"
[[ $(zips) == 1 ]] || fail "only the named artifact is fetched"

# Both pages are listed; the zip is the same recorded one, so only the named ones can verify.
run ARTIFACT_IDS="$amis" || fail "an artifact id failed"
[[ $(files) == ./gang-amis.json ]] || fail "one artifact by id goes into the destination: $(files)"

run ARTIFACT_PATTERN='gang-*' && fail "a recorded zip cannot satisfy the digests of other artifacts"
grep -q 'does not match its digest' "$scratch/out" || fail "a corrupt download did not say so: $(cat "$scratch/out")"
[[ $(zips) == 2 ]] || fail "a digest mismatch stops the try, which is made once more: $(zips)"

# The other artifacts' digests are made to match the recorded zip so the layout can be seen.
for page in page1 page2; do jq --arg digest "$digest" '.artifacts[].digest = $digest' "$scratch/$page.json" >"$scratch/$page.new" && mv "$scratch/$page.new" "$scratch/$page.json"; done
run ARTIFACT_PATTERN='gang-*' || { cat "$scratch/out" >&2; fail "a pattern failed"; }
[[ -d $scratch/dest/gang-controller && -d $scratch/dest/gang-aarch64-apple-darwin && -d $scratch/dest/gang-amis ]] || fail "several artifacts go one directory each: $(files)"
[[ ! -e $scratch/dest/image-x86_64 ]] || fail "the pattern selected an artifact it does not match"

run ARTIFACT_PATTERN='gang-*' MERGE_MULTIPLE=true || fail "merge-multiple failed"
[[ $(files) == ./gang-amis.json ]] || fail "merge-multiple extracts into the destination: $(files)"

run ARTIFACT_IDS="$amis,$controller" || fail "two ids failed"
[[ -d $scratch/dest/gang-controller && -d $scratch/dest/gang-amis ]] || fail "ids select exactly their artifacts: $(files)"
run || fail "no selector failed"
[[ -d $scratch/dest/image-x86_64 && -d $scratch/dest/gang-controller ]] || fail "no selector downloads every listed artifact: $(files)"

# The newest artifact of a name wins, as in the action: a seed job re-run leaves two of the same name.
jq --slurpfile first "$scratch/page1.json" '.artifacts += [($first[0].artifacts[0] | .id = 99 | .created_at = "2026-12-22T16:00:00Z")]' "$scratch/page2.json" >"$scratch/page2.new" && mv "$scratch/page2.new" "$scratch/page2.json"
run ARTIFACT_NAME=gang-amis || fail "a duplicated name failed"
grep -q 'artifacts/99/zip' "$CALLS" || fail "the newer duplicate was not the one fetched: $(cat "$CALLS")"
[[ $(zips) == 1 ]] || fail "both duplicates were fetched"

# The listing is the first thing fetched and a failure of it is a failure of the try, not an empty or partial run.
run ARTIFACT_NAME=gang-amis LIST_MODE=fail-first || { cat "$scratch/out" >&2; fail "one failed listing failed the download"; }
grep -q '::warning.*failed (exit 1).*Bad Gateway (HTTP 502)' "$scratch/out" || fail "the failed listing is not reported: $(cat "$scratch/out")"
[[ $(listings) == 2 && $(files) == ./gang-amis.json ]] || fail "a failed listing is listed again: $(listings) listings, $(files)"
run ARTIFACT_NAME=gang-amis LIST_MODE=fail && fail "two failed listings succeeded"
grep -q '::error.*failed twice.*Bad Gateway (HTTP 502)' "$scratch/out" || fail "GitHub's error is not shown: $(cat "$scratch/out")"
if grep -q 'No artifact of run' "$scratch/out"; then fail "a failed listing was reported as a missing artifact: $(cat "$scratch/out")"; fi
run ARTIFACT_PATTERN='gang-*' MERGE_MULTIPLE=true LIST_MODE=after-first-page && fail "a listing that failed after its first page succeeded with a partial set"
[[ $(listings) == 2 && $(zips) == 0 ]] || fail "a partial listing was acted on: $(listings) listings, $(zips) zips"

# Nothing to fetch is final: a second try cannot change it.
run ARTIFACT_NAME=nope && fail "a missing artifact succeeded"
grep -q '::error.*No artifact of run 7 matches nope' "$scratch/out" || fail "a missing artifact is not named: $(cat "$scratch/out")"
[[ $(listings) == 1 ]] || fail "a missing artifact was tried twice"
run ARTIFACT_IDS="$controller,1" && fail "a missing id succeeded"
grep -q 'Only 1 of the 2 artifact ids' "$scratch/out" || fail "a missing id is not said: $(cat "$scratch/out")"

# A stalled first try is cut at the limit, reported naming the artifact, and the second try succeeds.
start=$SECONDS
run LIMIT=1 ARTIFACT_NAME=gang-amis ZIP_MODE=stall-first || { cat "$scratch/out" >&2; fail "one stall failed the download"; }
grep -q '::warning.*Downloading gang-amis did not finish within 1 s; trying once more' "$scratch/out" || fail "the retry is not reported: $(cat "$scratch/out")"
[[ $(files) == ./gang-amis.json ]] || fail "the second try did not extract: $(files)"
(( SECONDS - start < 20 )) || fail "a stalled try was not cut at its limit: $((SECONDS - start)) s"

# A try that fails for any other reason is made once more as well, and the failure names what happened.
run ARTIFACT_NAME=gang-amis ZIP_MODE=fail-first || fail "one transient failure failed the download"
grep -q '::warning.*failed (exit 1).*Bad Gateway (HTTP 502)' "$scratch/out" || fail "the transient failure is not reported: $(cat "$scratch/out")"

# Two stalls fail the step by themselves, naming the artifact and the limit.
start=$SECONDS
run LIMIT=1 ARTIFACT_NAME=gang-amis ZIP_MODE=stall && fail "two stalls succeeded"
grep -q '::error.*Downloading gang-amis failed twice; the second try did not finish within 1 s' "$scratch/out" || fail "the stall is not named: $(cat "$scratch/out")"
(( SECONDS - start < 20 )) || fail "two stalls took $((SECONDS - start)) s"

# A rate limit ends in a clear error, with GitHub's own words.
run ARTIFACT_NAME=gang-amis ZIP_MODE=limited && fail "a rate limited run succeeded"
grep -q '::error.*API rate limit exceeded' "$scratch/out" || fail "the rate limit is not shown: $(cat "$scratch/out")"
run ARTIFACT_NAME=gang-amis ZIP_MODE=unknown && fail "a vanished artifact succeeded"
grep -q '::error.*Not Found (HTTP 404)' "$scratch/out" || fail "the 404 is not shown: $(cat "$scratch/out")"

run ARTIFACT_NAME=a ARTIFACT_IDS=1 && fail "name and ids together succeeded"
echo "ci-download: selects like the action, verifies digests, cuts a stalled try at its limit and tries once more"
