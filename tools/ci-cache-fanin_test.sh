#!/usr/bin/env bash
# Exercise the actual snapshot preparation step with download-artifact layouts.
set -euo pipefail
export TZ=UTC

script_dir=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$script_dir/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
body="$scratch/prepare.sh"
yq -er '.runs.steps[] | select(.name == "Prepare snapshot") | .run' \
  "$repo/.github/actions/save-bazel-cache/action.yml" >"$body"
export_body="$scratch/export.sh"
yq -er '.runs.steps[] | select(.name == "Export shard working set") | .run' \
  "$repo/.github/actions/save-bazel-cache/action.yml" >"$export_body"
# Exercise the actual promotion wiring as well as the shared merge implementation.
yq -o=json '.' "$repo/.github/workflows/cache-promotion.yml" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  [.jobs.promote.steps[] | select(.name == "Download validated working sets")] as $download |
  [.jobs.promote.steps[] | select(.name == "Promote Bazel cache")] as $merge |
  require($download | length == 1; "promotion has one download step") |
  require($download[0].uses == "./.github/actions/download-artifact"; "promotion downloads through the local download action") |
  require($download[0].with["artifact-ids"] == "${{ needs.select.outputs[matrix.cache-set] }}"; "promotion downloads the selected artifact ids") |
  require($download[0].with["run-id"] == "${{ needs.select.outputs.run-id }}"; "promotion downloads from the selected run") |
  require($download[0].with["github-token"] == "${{ github.token }}"; "promotion downloads with the job token") |
  require($download[0].with["merge-multiple"] == false; "promotion keeps one directory per artifact") |
  require($merge | length == 1; "promotion has one merge step") |
  require($merge[0].uses == "./.github/actions/save-bazel-cache"; "promotion merges with save-bazel-cache") |
  require($merge[0].with.mode == "merge" and $merge[0].with.prune == "true"; "promotion merges and prunes") |
  require($merge[0].with["snapshot-budget"] == "${{ matrix.snapshot-budget }}"; "promotion uses the matrix snapshot budget") |
  require(([.jobs.promote.strategy.matrix.include[] | [.arch, .["cache-set"], .["compilation-mode"]]] | sort) ==
    [["arm","arm","fastbuild"], ["arm","arm-opt","opt"], ["x86","x86","fastbuild"], ["x86","x86-opt","opt"]]; "promotion covers both architectures in both modes") |
  require($merge[0].with["merge-path"] == $download[0].with.path; "promotion merges from the directory it downloaded to")
' >/dev/null
cd "$repo"

key1=$(printf '%064x' 1)
key2=$(printf '%064x' 2)
key3=$(printf '%064x' 3)
key4=$(printf '%064x' 4)
key5=$(printf '%064x' 5)
key6=$(printf '%064x' 6)
fixture="$scratch/fixture"
mkdir -p "$fixture/disk/ac/00" "$fixture/repository/content_addressable/sha256/$key2"
printf 'action entry\n' >"$fixture/disk/ac/00/$key1"
printf 'repository archive\n' >"$fixture/repository/content_addressable/sha256/$key2/file"
printf 'marker\n' >"$fixture/repository/content_addressable/sha256/$key2/id-test"
touch -t 202312312359.59 "$fixture/disk/ac/00/$key1" \
  "$fixture/repository/content_addressable/sha256/$key2/"*
mkdir -p "$scratch/working-set"
tools/ci-cache.sh export "$fixture/disk" "$fixture/repository" 0 "$scratch/working-set/files"
tools/ci-cache.sh manifest "$scratch/working-set/files/disk" \
  "$scratch/working-set/files/repository" >"$scratch/working-set/used"
printf '%s\0' "disk/cas/00/$key3" \
  "repository/content_addressable/sha256/$key3/file" >>"$scratch/working-set/used"
sort -zu "$scratch/working-set/used" -o "$scratch/working-set/used"

setup_case() {
  local case_dir=$1
  export HOME="$case_dir/home" RUNNER_TEMP="$case_dir/runner"
  export BAZEL_DISK_CACHE="$HOME/.cache/bazel-disk"
  export BAZEL_REPOSITORY_CACHE="$HOME/.cache/bazel-repository"
  export BAZEL_CACHE_SNAPSHOT="$HOME/.cache/bazel-snapshot"
  export GITHUB_OUTPUT="$case_dir/output" GITHUB_STEP_SUMMARY="$case_dir/summary"
  export GITHUB_ENV="$case_dir/env"
  export MERGE_PATH="$case_dir/download" SNAPSHOT_BUDGET=1000000
  export BAZEL_DISK_CACHE_KEY=test-key
  export BAZEL_DISK_CACHE_EPOCH_SECONDS=1704067200
  unset BAZEL_RESTORED_MANIFEST
  mkdir -p "$RUNNER_TEMP" "$BAZEL_DISK_CACHE/cas/00" \
    "$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key3" \
    "$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key4"
  printf 'live base\n' >"$BAZEL_DISK_CACHE/live-base"
  printf 'used restored CAS\n' >"$BAZEL_DISK_CACHE/cas/00/$key3"
  printf 'unused restored CAS\n' >"$BAZEL_DISK_CACHE/cas/00/$key4"
  printf 'used restored repository\n' >"$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key3/file"
  printf 'used restored marker\n' >"$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key3/id-used"
  printf 'unused restored repository\n' >"$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key4/file"
  touch -t 202312312359.59 "$BAZEL_DISK_CACHE/cas/00/"* \
    "$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key3/"* \
    "$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key4/"*
  : >"$GITHUB_OUTPUT"
  : >"$GITHUB_STEP_SUMMARY"
  : >"$GITHUB_ENV"
}

run_prepare() {
  setup_case "$1"
  bash -euo pipefail "$body"
}

assert_snapshot() {
  local disk="$BAZEL_CACHE_SNAPSHOT/disk" repository="$BAZEL_CACHE_SNAPSHOT/repository"
  [[ $(<"$GITHUB_OUTPUT") == $'has-snapshot=false\nhas-snapshot=true' ]]
  cmp "$fixture/disk/ac/00/$key1" "$disk/ac/00/$key1"
  cmp "$fixture/repository/content_addressable/sha256/$key2/file" \
    "$repository/content_addressable/sha256/$key2/file"
  cmp "$fixture/repository/content_addressable/sha256/$key2/id-test" \
    "$repository/content_addressable/sha256/$key2/id-test"
  [[ $(<"$disk/cas/00/$key3") == 'used restored CAS' ]]
  [[ -f $repository/content_addressable/sha256/$key3/file ]]
  [[ -f $repository/content_addressable/sha256/$key3/id-used ]]
  [[ ! -e $disk/cas/00/$key4 ]]
  [[ ! -e $repository/content_addressable/sha256/$key4 ]]
  [[ ! -e $disk/live-base && -f $BAZEL_DISK_CACHE/live-base ]]
}

zero="$scratch/zero"
run_prepare "$zero"
[[ $(<"$GITHUB_OUTPUT") == 'has-snapshot=false' ]]
[[ $(<"$BAZEL_DISK_CACHE/live-base") == 'live base' ]]
[[ -s $GITHUB_STEP_SUMMARY ]]
empty="$scratch/empty"
mkdir -p "$empty/download"
run_prepare "$empty"
[[ $(<"$GITHUB_OUTPUT") == 'has-snapshot=false' ]]

one="$scratch/one"
mkdir -p "$one/download"
cp -pR "$scratch/working-set/." "$one/download/"
run_prepare "$one"
assert_snapshot

two="$scratch/two"
mkdir -p "$two/download/shard-a/files/disk" "$two/download/shard-b/files/repository"
cp -pR "$scratch/working-set/files/disk/." "$two/download/shard-a/files/disk/"
cp -pR "$scratch/working-set/files/repository/." "$two/download/shard-b/files/repository/"
printf '%s\0' "disk/ac/00/$key1" "disk/cas/00/$key3" >"$two/download/shard-a/used"
printf '%s\0' "repository/content_addressable/sha256/$key3/file" \
  "repository/content_addressable/sha256/$key2/id-test" \
  "repository/content_addressable/sha256/$key2/file" \
  "disk/cas/00/$key3" >"$two/download/shard-b/used"
run_prepare "$two"
assert_snapshot
cmp "$scratch/working-set/used" "$RUNNER_TEMP/bazel-merged-used"

# The real x86 fan-in includes four checks shards plus lint.
five="$scratch/five"
for shard in 1 2 3 4 lint; do
  mkdir -p "$five/download/bazel-working-set-x86-$shard"
  cp "$scratch/working-set/used" "$five/download/bazel-working-set-x86-$shard/used"
done
cp -pR "$scratch/working-set/files" "$five/download/bazel-working-set-x86-1/"
lint_files="$five/download/bazel-working-set-x86-lint/files/disk/cas/00"
shard_files="$five/download/bazel-working-set-x86-4/files/repository/content_addressable/sha256/$key6"
mkdir -p "$lint_files" "$shard_files"
printf 'lint output\n' >"$lint_files/$key5"
printf 'shard output\n' >"$shard_files/file"
printf '%s\0' "disk/cas/00/$key5" >>"$five/download/bazel-working-set-x86-lint/used"
printf '%s\0' "repository/content_addressable/sha256/$key6/file" >>"$five/download/bazel-working-set-x86-4/used"
run_prepare "$five"
assert_snapshot
[[ $(<"$BAZEL_CACHE_SNAPSHOT/disk/cas/00/$key5") == 'lint output' ]]
[[ $(<"$BAZEL_CACHE_SNAPSHOT/repository/content_addressable/sha256/$key6/file") == 'shard output' ]]

metadata="$scratch/metadata"
for child in shard-a shard-b; do
  mkdir -p "$metadata/download/$child"
  if [[ $child == shard-b ]]; then
    tools/ci-cache.sh export "$scratch/absent-disk" "$scratch/absent-repo" 0 "$metadata/download/$child/files"
  fi
  cp "$scratch/working-set/used" "$metadata/download/$child/used"
done
run_prepare "$metadata"
[[ $(<"$GITHUB_OUTPUT") == 'has-snapshot=false' ]]
[[ $(<"$BAZEL_DISK_CACHE/live-base") == 'live base' ]]
[[ -f $BAZEL_DISK_CACHE/cas/00/$key4 ]]
[[ -f $BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key4/file ]]

truly_empty="$scratch/truly-empty"
mkdir -p "$truly_empty/download"
: >"$truly_empty/download/used"
run_prepare "$truly_empty"
[[ $(<"$GITHUB_OUTPUT") == 'has-snapshot=false' ]]

# A malformed later manifest cannot be repaired by unioning or sorting records.
bad="$scratch/bad"
mkdir -p "$bad/download"
cp -pR "$scratch/working-set/." "$bad/download/"
printf 'repository/content_addressable/sha256/%s/id-unterminated' "$key2" >"$bad/download/used"
setup_case "$bad"
if bash -euo pipefail "$body" >"$bad/rejection.log" 2>&1; then
  cat "$bad/rejection.log" >&2
  echo 'FAIL: unterminated artifact manifest accepted' >&2
  exit 1
fi
if [[ $(<"$bad/rejection.log") != '::error::Unterminated used manifest' ]]; then
  cat "$bad/rejection.log" >&2
  echo 'FAIL: malformed artifact failed for an unexpected reason' >&2
  exit 1
fi
[[ $(<"$BAZEL_DISK_CACHE/live-base") == 'live base' ]]

# Export records the complete used set without copying restored payloads.
producer="$scratch/producer"
setup_case "$producer"
cp -pR "$fixture/disk/." "$BAZEL_DISK_CACHE/"
cp -pR "$fixture/repository/." "$BAZEL_REPOSITORY_CACHE/"
tools/ci-cache.sh manifest "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" >"$producer/restored"
cp "$producer/restored" "$producer/restored-before"
export BAZEL_RESTORED_MANIFEST="$producer/restored"
printf 'new action\n' >"$BAZEL_DISK_CACHE/cas/00/$key5"
printf 'new restored-checksum marker\n' >"$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key2/id-new"
find "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" -type f -exec touch -t 202401010000.01 {} +
tools/ci-cache.sh manifest "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" >"$producer/expected-used"
bash -euo pipefail "$export_body"
cmp "$producer/expected-used" "$RUNNER_TEMP/bazel-working-set/used"
[[ $(find "$RUNNER_TEMP/bazel-working-set/files" -type f | wc -l) -eq 1 ]]
[[ -f $RUNNER_TEMP/bazel-working-set/files/disk/cas/00/$key5 ]]
[[ ! -e $RUNNER_TEMP/bazel-working-set/files/repository/content_addressable/sha256/$key2 ]]
cmp "$producer/restored-before" "$producer/restored"

# A fully restored working set still produces a manifest artifact with no payload.
zero_delta="$scratch/zero-delta"
setup_case "$zero_delta"
find "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" -type f -exec touch -t 202401010000.01 {} +
tools/ci-cache.sh manifest "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" >"$zero_delta/restored"
export BAZEL_RESTORED_MANIFEST="$zero_delta/restored"
bash -euo pipefail "$export_body"
cmp "$zero_delta/restored" "$RUNNER_TEMP/bazel-working-set/used"
[[ -z $(find "$RUNNER_TEMP/bazel-working-set/files" -type f -print -quit) ]]

# With no restored snapshot (including forks), every used unit is exported.
fresh_producer="$scratch/fresh-producer"
setup_case "$fresh_producer"
cp -pR "$fixture/disk/." "$BAZEL_DISK_CACHE/"
cp -pR "$fixture/repository/." "$BAZEL_REPOSITORY_CACHE/"
find "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" -type f -exec touch -t 202401010000.01 {} +
tools/ci-cache.sh manifest "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" >"$fresh_producer/expected-used"
bash -euo pipefail "$export_body"
tools/ci-cache.sh manifest "$RUNNER_TEMP/bazel-working-set/files/disk" \
  "$RUNNER_TEMP/bazel-working-set/files/repository" >"$fresh_producer/payload-used"
cmp "$fresh_producer/expected-used" "$RUNNER_TEMP/bazel-working-set/used"
cmp "$fresh_producer/expected-used" "$fresh_producer/payload-used"

# A bad final restored record must fail before creating files/ or used.
bad_producer="$scratch/bad-producer"
setup_case "$bad_producer"
printf '%s\0' "disk/cas/00/$key3" "disk//cas/00/$key4" >"$bad_producer/restored"
export BAZEL_RESTORED_MANIFEST="$bad_producer/restored"
if bash -euo pipefail "$export_body" >"$bad_producer/rejection.log" 2>&1; then
  echo 'FAIL: invalid restored producer manifest accepted' >&2
  exit 1
fi
[[ ! -e $RUNNER_TEMP/bazel-working-set/files ]]
[[ ! -e $RUNNER_TEMP/bazel-working-set/used ]]
[[ $(<"$BAZEL_DISK_CACHE/cas/00/$key3") == 'used restored CAS' ]]

for cap in 1000000000 2000000000 2250000000; do
  budget_case="$scratch/budget-$cap"
  mkdir -p "$budget_case/download"
  cp -pR "$scratch/working-set/." "$budget_case/download/"
  setup_case "$budget_case"
  SNAPSHOT_BUDGET=$cap bash -euo pipefail "$body"
  [[ $(<"$GITHUB_OUTPUT") == $'has-snapshot=false\nhas-snapshot=true' ]]
  [[ $(<"$GITHUB_STEP_SUMMARY") == *" limit=$cap;"* ]]
done
# Under budget pressure the unit most jobs used survives, whatever its kind and age.
popular="$scratch/popular"
archive_dir="repository/content_addressable/sha256/$key6"
for shard in a b; do mkdir -p "$popular/download/shard-$shard/files"; done
mkdir -p "$popular/download/shard-a/files/$archive_dir" "$popular/download/shard-a/files/disk/cas/00"
head -c 90000 /dev/urandom >"$popular/download/shard-a/files/$archive_dir/file"
head -c 90000 /dev/urandom >"$popular/download/shard-a/files/disk/cas/00/$key5"
touch -t 202401010000.00 "$popular/download/shard-a/files/$archive_dir/file"
touch -t 202401010000.01 "$popular/download/shard-a/files/disk/cas/00/$key5"
printf '%s\0' "$archive_dir/file" "disk/cas/00/$key5" >"$popular/download/shard-a/used"
printf '%s\0' "$archive_dir/file" >"$popular/download/shard-b/used"
setup_case "$popular"
SNAPSHOT_BUDGET=120000 bash -euo pipefail "$body"
[[ -f $BAZEL_CACHE_SNAPSHOT/$archive_dir/file ]]
[[ ! -e $BAZEL_CACHE_SNAPSHOT/disk/cas/00/$key5 ]]

# A promotion that main has overtaken ends green with one summary line and publishes nothing.
current_body="$scratch/current.sh"
yq -er '.runs.steps[] | select(.name == "Check the promotion is current") | .run' \
  "$repo/.github/actions/save-bazel-cache/action.yml" >"$current_body"
mkdir -p "$scratch/fake-gh"
cat >"$scratch/fake-gh/gh" <<'SH'
#!/usr/bin/env bash
[[ $1 == api && $2 == repos/example/gang/git/ref/heads/main ]] || exit 2
printf '%s\n' "$FAKE_MAIN_HEAD"
SH
chmod +x "$scratch/fake-gh/gh"
promotion_current() {
  : >"$GITHUB_OUTPUT"
  : >"$GITHUB_STEP_SUMMARY"
  PATH="$scratch/fake-gh:$PATH" GH_REPO=example/gang GITHUB_SHA=aaaa FAKE_MAIN_HEAD=$1 \
    bash -euo pipefail "$current_body" >"$scratch/current.log"
}
setup_case "$scratch/current-case"
promotion_current aaaa
[[ $(<"$GITHUB_OUTPUT") == 'current=true' && ! -s $GITHUB_STEP_SUMMARY ]]
promotion_current bbbb
[[ $(<"$GITHUB_OUTPUT") == 'current=false' ]]
grep -qx 'Bazel snapshot superseded: main moved from aaaa to bbbb; the published baseline is unchanged' "$GITHUB_STEP_SUMMARY"
grep -qx '::notice::Cache promotion superseded: main moved to bbbb' "$scratch/current.log"

refused="$scratch/refused"
mkdir -p "$refused/download"
cp -pR "$scratch/working-set/." "$refused/download/"
setup_case "$refused"
if SNAPSHOT_BUDGET=1 bash -euo pipefail "$body"; then exit 1; fi
[[ $(<"$GITHUB_OUTPUT") == has-snapshot=false && ! -e $BAZEL_CACHE_SNAPSHOT ]]
grep -qx 'Bazel snapshot refused; key: test-key' "$GITHUB_STEP_SUMMARY"
printf 'Bazel cache fan-in: four x86 shards and lint; artifact layouts; exact used sets; producer deltas; and compressed budget caps passed\n'
