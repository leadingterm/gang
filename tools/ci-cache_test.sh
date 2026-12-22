#!/usr/bin/env bash
# Exercise cache export, manifest, selection, subtraction, merge and limit using local fixtures.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
cache="$script_dir/ci-cache.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export TZ=UTC
cases=0
failures=0

check() {
  local description=$1
  shift
  cases=$((cases + 1))
  if ! "$@"; then
    echo "FAIL: $description" >&2
    failures=$((failures + 1))
  fi
}

reject() {
  local description=$1
  shift
  cases=$((cases + 1))
  if "$@" >"$scratch/output" 2>"$scratch/error"; then
    echo "FAIL: $description" >&2
    failures=$((failures + 1))
  fi
}

# Incompressible bytes that are the same on every run: the compressed sizes the budgets below are derived from, and the
# margins between them, are then a property of the test and not of a random source. Each label is a distinct stream.
random_bytes() { # size, label
  python3 -I -c 'import random, sys; sys.stdout.buffer.write(random.Random(sys.argv[2]).randbytes(int(sys.argv[1])))' "$1" "$2"
}

key1=$(printf '%064x' 1)
key2=$(printf '%064x' 2)
key3=$(printf '%064x' 3)
key4=$(printf '%064x' 4)
key5=$(printf '%064x' 5)
key6=$(printf '%064x' 6)
epoch=1704067200

disk="$scratch/disk input"
repo="$scratch/repository input"
exported="$scratch/exported"
expected="$scratch/expected"
mkdir -p "$disk/ac/00" "$disk/ac/ff" "$disk/cas/00" "$disk/tmp" "$disk/gc" \
  "$disk/unknown/00" "$repo/content_addressable/sha256/$key1" \
  "$repo/content_addressable/sha256/$key2" "$repo/content_addressable/sha256/$key3" \
  "$expected/disk/ac/00" "$expected/disk/cas/00" \
  "$expected/repository/content_addressable/sha256/$key1" \
  "$expected/repository/content_addressable/sha256/$key2"
printf 'active ac\n' >"$disk/ac/00/$key1"
printf 'wrong shard\n' >"$disk/ac/ff/$key1"
printf 'boundary ac\n' >"$disk/ac/00/$key2"
printf 'old ac\n' >"$disk/ac/00/$key3"
printf 'active cas\n' >"$disk/cas/00/$key4"
printf 'old cas\n' >"$disk/cas/00/$key5"
printf 'temporary\n' >"$disk/tmp/$key1"
printf 'garbage\n' >"$disk/gc/$key1"
printf 'unknown\n' >"$disk/unknown/00/$key1"
printf 'bad key\n' >"$disk/ac/00/not-a-digest"
ln -s "$disk/ac/00/$key1" "$disk/ac/00/$key6"
printf 'repository active\n' >"$repo/content_addressable/sha256/$key1/file"
printf 'active marker\n' >"$repo/content_addressable/sha256/$key1/id-active"
printf 'repository boundary\n' >"$repo/content_addressable/sha256/$key2/file"
printf 'boundary marker\n' >"$repo/content_addressable/sha256/$key2/id-boundary"
printf 'repository old\n' >"$repo/content_addressable/sha256/$key3/file"
printf 'old marker\n' >"$repo/content_addressable/sha256/$key3/id-old"
touch -t 202312312359.59 "$disk/ac/00/$key3" "$disk/cas/00/$key5" \
  "$repo/content_addressable/sha256/$key3/file" \
  "$repo/content_addressable/sha256/$key1/id-active" \
  "$repo/content_addressable/sha256/$key2/id-boundary"
touch -t 202401010000.00 "$disk/ac/00/$key2" "$repo/content_addressable/sha256/$key2/file"
touch -t 202401010000.01 "$disk/ac/00/$key1" "$disk/cas/00/$key4" \
  "$repo/content_addressable/sha256/$key1/file" \
  "$repo/content_addressable/sha256/$key3/id-old"
cp "$disk/ac/00/$key1" "$disk/ac/00/$key2" "$expected/disk/ac/00/"
cp "$disk/cas/00/$key4" "$expected/disk/cas/00/"
cp "$repo/content_addressable/sha256/$key1/"* "$expected/repository/content_addressable/sha256/$key1/"
cp "$repo/content_addressable/sha256/$key2/"* "$expected/repository/content_addressable/sha256/$key2/"
check 'export succeeds' "$cache" export "$disk" "$repo" "$epoch" "$exported"
check 'export selects only active cache entries and complete repository entries' diff -r "$expected" "$exported"
check 'export preserves disk payload' cmp -s "$disk/ac/00/$key1" "$exported/disk/ac/00/$key1"
check 'export preserves repository marker' cmp -s "$repo/content_addressable/sha256/$key1/id-active" "$exported/repository/content_addressable/sha256/$key1/id-active"
check 'missing input directories export as empty' "$cache" export "$scratch/no-disk" "$scratch/no-repo" "$epoch" "$scratch/empty"
check 'empty export destination exists' test -d "$scratch/empty"
check 'empty export contains no files' test -z "$(find "$scratch/empty" -type f -print 2>/dev/null)"
reject 'export requires arguments' "$cache" export
reject 'export rejects extra arguments' "$cache" export "$disk" "$repo" "$epoch" "$scratch/extra" "$scratch/extra-used" '' extra
reject 'export rejects invalid epoch' "$cache" export "$disk" "$repo" invalid "$scratch/bad-epoch"
reject 'unknown command fails' "$cache" unknown
reject 'missing command fails' "$cache"

# Compare the optimized producer against the original full-export/subtract result.
printf 'new marker\n' >"$repo/content_addressable/sha256/$key1/id-new"
"$cache" export "$disk" "$repo" "$epoch" "$scratch/full-export"
"$cache" manifest "$scratch/full-export/disk" "$scratch/full-export/repository" >"$scratch/full-used"
check 'snapshot counts exclude repository markers' test \
  "$("$cache" counts "$scratch/full-used")" = 'AC=2 CAS=1 repository archives=2'
: >"$scratch/empty-manifest"
check 'empty snapshot counts are zero' test \
  "$("$cache" counts "$scratch/empty-manifest")" = 'AC=0 CAS=0 repository archives=0'
printf '%s\0' "repository/content_addressable/sha256/$key1/file" \
  "disk/ac/00/$key1" "disk/ac/00/$key1" >"$scratch/restored"
cp -pR "$scratch/full-export" "$scratch/expected-delta"
"$cache" subtract "$scratch/expected-delta" "$scratch/restored"
cp -pR "$disk" "$scratch/export-disk-before"
cp -pR "$repo" "$scratch/export-repo-before"
cp "$scratch/restored" "$scratch/restored-before"

# Intercept the existing copy boundary: even a later subtraction cannot hide a
# forbidden copy of restored payloads or their checksum's new markers.
mkdir -p "$scratch/copy-bin"
real_cp=$(command -v cp)
cat >"$scratch/copy-bin/cp" <<'EOF'
#!/usr/bin/env bash
for arg in "$@"; do
  if [[ $arg == "$BLOCKED_DISK" || $arg == "$BLOCKED_REPO"/* ]]; then
    printf '%s\n' "$arg" >>"$COPY_VIOLATIONS"
    exit 93
  fi
done
exec "$REAL_CP" "$@"
EOF
chmod +x "$scratch/copy-bin/cp"
check 'delta export never copies restored units' env PATH="$scratch/copy-bin:$PATH" \
  REAL_CP="$real_cp" BLOCKED_DISK="$disk/ac/00/$key1" \
  BLOCKED_REPO="$repo/content_addressable/sha256/$key1" \
  COPY_VIOLATIONS="$scratch/restored-copies" \
  "$cache" export "$disk" "$repo" "$epoch" "$scratch/producer-delta" "$scratch/producer-used" "$scratch/restored"
check 'restored copy boundary has no side effects' test ! -e "$scratch/restored-copies"
check 'delta bytes equal full export followed by subtraction' diff -r "$scratch/expected-delta" "$scratch/producer-delta"
check 'used set includes every restored input and new marker' cmp -s "$scratch/full-used" "$scratch/producer-used"
check 'delta export preserves new payload timestamps' test \
  "$(stat -c %Y "$disk/cas/00/$key4")" -eq "$(stat -c %Y "$scratch/producer-delta/disk/cas/00/$key4")"
check 'delta export leaves disk inputs immutable' diff -r "$scratch/export-disk-before" "$disk"
check 'delta export leaves repository inputs immutable' diff -r "$scratch/export-repo-before" "$repo"
check 'delta export leaves restored manifest immutable' cmp -s "$scratch/restored-before" "$scratch/restored"
ln "$scratch/restored" "$scratch/export-hardlinked-used"
check 'export replaces hardlinked output without overwriting restored metadata' "$cache" export \
  "$disk" "$repo" "$epoch" "$scratch/export-hardlinked" \
  "$scratch/export-hardlinked-used" "$scratch/restored"
check 'hardlinked used output contains complete used set' cmp -s "$scratch/full-used" "$scratch/export-hardlinked-used"
check 'hardlinked output leaves restored metadata immutable' cmp -s "$scratch/restored-before" "$scratch/restored"

: >"$scratch/export-empty-restored"
check 'export accepts an empty restored manifest' "$cache" export "$disk" "$repo" "$epoch" \
  "$scratch/export-no-base" "$scratch/export-no-base-used" "$scratch/export-empty-restored"
check 'empty restored manifest exports every used byte' diff -r "$scratch/full-export" "$scratch/export-no-base"
check 'empty restored manifest retains complete used set' cmp -s "$scratch/full-used" "$scratch/export-no-base-used"
check 'export accepts a fully restored used set' "$cache" export "$disk" "$repo" "$epoch" \
  "$scratch/export-all-base" "$scratch/export-all-base-used" "$scratch/full-used"
check 'fully restored export has no payloads' test -z "$(find "$scratch/export-all-base" -type f -print)"
check 'fully restored export retains complete used set' cmp -s "$scratch/full-used" "$scratch/export-all-base-used"
printf '%s\0' "repository/content_addressable/sha256/$key1/id-active" >"$scratch/export-marker-only"
check 'export accepts marker-only restored metadata' "$cache" export "$disk" "$repo" "$epoch" \
  "$scratch/export-marker-delta" "$scratch/export-marker-used" "$scratch/export-marker-only"
check 'restored marker alone does not omit its atomic checksum' diff -r "$scratch/full-export" "$scratch/export-marker-delta"
check 'empty inputs emit an empty used manifest with restored metadata' "$cache" export \
  "$scratch/no-disk" "$scratch/no-repo" "$epoch" "$scratch/export-empty-delta" \
  "$scratch/export-empty-used" "$scratch/full-used"
check 'empty inputs have no used records' test ! -s "$scratch/export-empty-used"
check 'empty inputs have no delta bytes' test -z "$(find "$scratch/export-empty-delta" -type f -print)"

mkdir -p "$scratch/export-unchanged"
printf 'unchanged used\n' >"$scratch/export-unchanged-used"
cp "$scratch/export-unchanged-used" "$scratch/export-used-before"
for invalid in "/disk/ac/00/$key1" "disk/../disk/ac/00/$key1" \
  "disk//ac/00/$key1" "disk/./ac/00/$key1" "disk/ac/ff/$key1" \
  "repository/content_addressable/sha256/$key1" ""; do
  printf '%s\0' "disk/ac/00/$key1" "$invalid" >"$scratch/export-invalid-restored"
  reject 'export validates every restored record before touching output' "$cache" export \
    "$disk" "$repo" "$epoch" "$scratch/export-unchanged" \
    "$scratch/export-unchanged-used" "$scratch/export-invalid-restored"
  check 'invalid restored record leaves destination empty' test -z "$(find "$scratch/export-unchanged" -mindepth 1 -print)"
  check 'invalid restored record leaves used manifest unchanged' cmp -s "$scratch/export-used-before" "$scratch/export-unchanged-used"
done
printf 'disk/ac/00/%s' "$key1" >"$scratch/export-invalid-restored"
reject 'export rejects unterminated restored manifest before destination creation' "$cache" export \
  "$disk" "$repo" "$epoch" "$scratch/export-not-created" \
  "$scratch/export-unchanged-used" "$scratch/export-invalid-restored"
check 'unterminated restored manifest creates no destination' test ! -e "$scratch/export-not-created"
ln -s "$scratch/restored" "$scratch/export-restored-link"
reject 'export rejects restored manifest symlink' "$cache" export "$disk" "$repo" "$epoch" \
  "$scratch/export-not-created" "$scratch/export-unchanged-used" "$scratch/export-restored-link"
mkdir -p "$scratch/export-path-component"
reject 'export rejects restored manifest traversal' "$cache" export "$disk" "$repo" "$epoch" \
  "$scratch/export-not-created" "$scratch/export-unchanged-used" "$scratch/export-path-component/../restored"
reject 'export rejects restored manifest inside destination' "$cache" export "$disk" "$repo" "$epoch" \
  "$scratch/export-unchanged" "$scratch/export-unchanged-used" "$scratch/export-unchanged/restored"
ln -s "$scratch/restored" "$scratch/export-used-link"
reject 'export rejects symlink used manifest destination' "$cache" export "$disk" "$repo" "$epoch" \
  "$scratch/export-not-created" "$scratch/export-used-link" "$scratch/restored"
reject 'export rejects aliased used and restored manifests' "$cache" export "$disk" "$repo" "$epoch" \
  "$scratch/export-not-created" "$scratch/restored" "$scratch/restored"
check 'rejected manifest paths create no destination' test ! -e "$scratch/export-not-created"
check 'rejected manifest paths leave used output unchanged' cmp -s "$scratch/export-used-before" "$scratch/export-unchanged-used"
rm -- "$repo/content_addressable/sha256/$key1/id-new"
reject 'merge requires a destination and source' "$cache" merge "$scratch/no-source"

source1="$scratch/source one"
source2="$scratch/source two"
for source in "$source1" "$source2"; do
  mkdir -p "$source/disk/ac/00" "$source/disk/cas/00" \
    "$source/repository/content_addressable/sha256/$key1"
done
printf 'old action\n' >"$source1/disk/ac/00/$key1"
printf 'new action\n' >"$source2/disk/ac/00/$key1"
printf 'same cas\n' >"$source1/disk/cas/00/$key2"
printf 'same cas\n' >"$source2/disk/cas/00/$key2"
printf 'only first\n' >"$source1/disk/cas/00/$key3"
printf 'only second\n' >"$source2/disk/cas/00/$key4"
printf 'repository payload\n' >"$source1/repository/content_addressable/sha256/$key1/file"
printf 'repository payload\n' >"$source2/repository/content_addressable/sha256/$key1/file"
printf 'first marker\n' >"$source1/repository/content_addressable/sha256/$key1/id-first"
printf 'second marker\n' >"$source2/repository/content_addressable/sha256/$key1/id-second"
touch -t 202401010000.00 "$source1/disk/ac/00/$key1"
touch -t 202401010000.01 "$source2/disk/ac/00/$key1"
cp -pR "$source1" "$scratch/source1-before"
cp -pR "$source2" "$scratch/source2-before"
merged="$scratch/merged"
check 'merge accepts disjoint and equal-content entries' "$cache" merge "$merged" "$source1" "$source2"
check 'merge picks newest action' cmp -s "$source2/disk/ac/00/$key1" "$merged/disk/ac/00/$key1"
check 'merge retains shared CAS' cmp -s "$source1/disk/cas/00/$key2" "$merged/disk/cas/00/$key2"
check 'merge retains first disjoint CAS' cmp -s "$source1/disk/cas/00/$key3" "$merged/disk/cas/00/$key3"
check 'merge retains second disjoint CAS' cmp -s "$source2/disk/cas/00/$key4" "$merged/disk/cas/00/$key4"
check 'reverse merge accepts disjoint and equal-content entries' "$cache" merge "$scratch/merged-reverse" "$source2" "$source1"
check 'newest action is independent of source order' cmp -s "$source2/disk/ac/00/$key1" "$scratch/merged-reverse/disk/ac/00/$key1"
check 'merge retains repository payload' cmp -s "$source1/repository/content_addressable/sha256/$key1/file" "$merged/repository/content_addressable/sha256/$key1/file"
check 'merge retains first repository marker' cmp -s "$source1/repository/content_addressable/sha256/$key1/id-first" "$merged/repository/content_addressable/sha256/$key1/id-first"
check 'merge retains second repository marker' cmp -s "$source2/repository/content_addressable/sha256/$key1/id-second" "$merged/repository/content_addressable/sha256/$key1/id-second"
check 'first source remains unchanged' diff -r "$scratch/source1-before" "$source1"
check 'second source remains unchanged' diff -r "$scratch/source2-before" "$source2"

reject 'seed overlay rejects different results for one action' "$cache" overlay "$scratch/seed-conflict" "$source1" "$source2"
check 'seed conflict identifies the action and both producers' grep -F \
  "conflicting cache entry: disk/ac/00/$key1 ($(realpath "$source1") and $(realpath "$source2"))" "$scratch/error"
rm -- "$source2/disk/ac/00/$key1"
check 'seed overlay combines disjoint actions and shared CAS' "$cache" overlay "$scratch/seed-merged" "$source1" "$source2"
check 'seed overlay retains the action from its owner' cmp -s "$source1/disk/ac/00/$key1" "$scratch/seed-merged/disk/ac/00/$key1"
cp -p -- "$scratch/source2-before/disk/ac/00/$key1" "$source2/disk/ac/00/$key1"

# Equal timestamps must resolve identically regardless of source order.
touch -t 202401010000.00 "$source2/disk/ac/00/$key1"
check 'merge accepts equal-time actions' "$cache" merge "$scratch/tie-forward" "$source1" "$source2"
check 'reverse merge accepts equal-time actions' "$cache" merge "$scratch/tie-reverse" "$source2" "$source1"
check 'equal-time action choice is deterministic' cmp -s "$scratch/tie-forward/disk/ac/00/$key1" "$scratch/tie-reverse/disk/ac/00/$key1"

printf 'different cas\n' >"$source2/disk/cas/00/$key2"
reject 'merge rejects different content for the same CAS key' "$cache" merge "$scratch/cas-collision" "$source1" "$source2"
printf 'same cas\n' >"$source2/disk/cas/00/$key2"
printf 'different repository payload\n' >"$source2/repository/content_addressable/sha256/$key1/file"
reject 'merge rejects different repository payload for the same checksum' "$cache" merge "$scratch/repo-collision" "$source1" "$source2"
ln -s "$scratch/outside" "$source1/disk/cas/00/$key5"
reject 'merge rejects symlink entries' "$cache" merge "$scratch/symlink-merge" "$source1"
mkdir -p "$scratch/path-component"
reject 'merge rejects traversal in source path' "$cache" merge "$scratch/traversal-merge" "$scratch/path-component/../source two"

# The devShell supplies tar, zstd and coreutils for the actual compressed budget.
compressed_size() {
  tar -C "$1" -cf - . | zstd -q -3 -T0 | wc -c
}

payload="$scratch/large-payload"
for ((i = 0; i < 2300; i++)); do
  printf '%s\n' "$i" | sha256sum
done >"$payload"

limit_source="$scratch/limit-source"
mkdir -p "$limit_source/disk/cas/00"
cp "$payload" "$limit_source/disk/cas/00/$key1"
printf 'newer entry\n' >"$limit_source/disk/cas/00/$key2"
touch -t 202401010000.00 "$limit_source/disk/cas/00/$key1"
touch -t 202401010000.01 "$limit_source/disk/cas/00/$key2"
cp -pR "$limit_source" "$scratch/limit-source-before"
cp -pR "$limit_source" "$scratch/limit-under-budget"
check 'limit accepts a stage already under budget' "$cache" limit "$scratch/limit-under-budget" 1048576
check 'under-budget stage is unchanged' diff -r "$limit_source" "$scratch/limit-under-budget"
check 'under-budget stage fits compressed budget' test "$(compressed_size "$scratch/limit-under-budget")" -le 1048576

cp -pR "$limit_source" "$scratch/limit-disk"
check 'disk eviction fixture exceeds compressed budget' test "$(compressed_size "$scratch/limit-disk")" -gt 65536
check 'limit evicts disk entries to fit' "$cache" limit "$scratch/limit-disk" 65536
check 'oldest disk entry is evicted first' test ! -e "$scratch/limit-disk/disk/cas/00/$key1"
check 'newer disk entry remains' cmp -s "$limit_source/disk/cas/00/$key2" "$scratch/limit-disk/disk/cas/00/$key2"
check 'disk stage fits compressed budget' test "$(compressed_size "$scratch/limit-disk")" -le 65536
check 'limiting stage leaves source unchanged' diff -r "$scratch/limit-source-before" "$limit_source"

repo_stage="$scratch/limit-repository"
mkdir -p "$repo_stage/repository/content_addressable/sha256/$key1" \
  "$repo_stage/repository/content_addressable/sha256/$key2"
cp "$payload" "$repo_stage/repository/content_addressable/sha256/$key1/file"
printf 'old marker\n' >"$repo_stage/repository/content_addressable/sha256/$key1/id-old"
printf 'new repository payload\n' >"$repo_stage/repository/content_addressable/sha256/$key2/file"
printf 'new marker one\n' >"$repo_stage/repository/content_addressable/sha256/$key2/id-one"
printf 'new marker two\n' >"$repo_stage/repository/content_addressable/sha256/$key2/id-two"
touch -t 202401010000.00 "$repo_stage/repository/content_addressable/sha256/$key1/file" \
  "$repo_stage/repository/content_addressable/sha256/$key1/id-old"
touch -t 202401010000.01 "$repo_stage/repository/content_addressable/sha256/$key2/file" \
  "$repo_stage/repository/content_addressable/sha256/$key2/id-one" \
  "$repo_stage/repository/content_addressable/sha256/$key2/id-two"
cp -pR "$repo_stage" "$scratch/repository-before"
check 'repository eviction fixture exceeds compressed budget' test "$(compressed_size "$repo_stage")" -gt 65536
check 'limit evicts repository entries to fit' "$cache" limit "$repo_stage" 65536
check 'evicted repository checksum has no payload or markers' test ! -e "$repo_stage/repository/content_addressable/sha256/$key1"
check 'retained repository checksum keeps payload and every marker' diff -r \
  "$scratch/repository-before/repository/content_addressable/sha256/$key2" \
  "$repo_stage/repository/content_addressable/sha256/$key2"
check 'repository stage fits compressed budget' test "$(compressed_size "$repo_stage")" -le 65536

# An action result as Bazel stores it: one output, and the seconds its execution took (1..126).
action_result() {
  printf '\x12\x49\x0a\x01x\x12\x44\x0a\x40%s\x10\x01\x4a\x08\x3a\x02\x08\x01\x42\x02\x08' "$2"
  printf '%b' "\\x$(printf '%02x' "$(($1 + 1))")"
}
cached_result() { # seconds, output key, result key, stage: a result and its blob, the blob holding payload $5
  mkdir -p "$4/disk/ac/00" "$4/disk/cas/00"
  action_result "$1" "$2" >"$4/disk/ac/00/$3"
  cp "$5" "$4/disk/cas/00/$2"
}

cold_stage="$scratch/limit-cold-pr"
cp -pR "$scratch/repository-before" "$cold_stage"
printf 'compiled action output\n' >"$scratch/cold-output"
cached_result 30 "$key2" "$key1" "$cold_stage" "$scratch/cold-output"
cold_archive="$scratch/cold-pr.tar.zst"
check 'cold PR stage fits by evicting cheap downloads first' "$cache" limit "$cold_stage" 65536 "$cold_archive"
check 'cold PR keeps action result' test -f "$cold_stage/disk/ac/00/$key1"
check 'cold PR keeps action output' test -f "$cold_stage/disk/cas/00/$key2"
check 'cold PR drops repository checksum as a unit' test ! -e "$cold_stage/repository/content_addressable/sha256/$key1"
check 'cold PR archive fits compressed budget' test "$(stat -c %s "$cold_archive")" -le 65536
mkdir "$scratch/cold-archive-restored"
check 'cold PR archive can be extracted' tar --zstd -xf "$cold_archive" -C "$scratch/cold-archive-restored"
check 'cold PR archive contains exactly the pruned stage' diff -r "$cold_stage" "$scratch/cold-archive-restored"

# Only as many units go as the budget needs: archives compress far worse than the action results
# around them, so the stage's mean ratio would misjudge how many bytes an archive eviction frees.
exact="$scratch/limit-exact"
archive_path() { printf '%s/repository/content_addressable/sha256/%064x' "$exact" "$((0x100 + $1))"; }
head -c 400000 /dev/zero >"$scratch/zeros"
for n in 0 1 2; do
  cached_result 30 "$(printf '%064x' $((0x200 + n)))" "$(printf '%064x' $((0x300 + n)))" "$exact" "$scratch/zeros"
done
for n in 0 1 2 3 4 5; do
  mkdir -p "$(archive_path "$n")"
  random_bytes 65536 "exact-archive-$n" >"$(archive_path "$n")/file"
  touch -t "202401010000.0$n" "$(archive_path "$n")/file"
done
exact_budget=$(( $(compressed_size "$exact") - 3 * 65536 + 1000 ))
check 'limit fits a budget that needs three archives gone' "$cache" limit "$exact" "$exact_budget"
for n in 0 1 2; do
  check "limit evicts archive $n, among the oldest" test ! -e "$(archive_path "$n")"
done
for n in 3 4 5; do
  check "limit keeps archive $n, which the budget leaves room for" test -f "$(archive_path "$n")/file"
done
check 'limit keeps every action result while archives remain to evict' test "$(find "$exact/disk" -type f | wc -l)" -eq 6
check 'exact limit fits compressed budget' test "$(compressed_size "$exact")" -le "$exact_budget"

# Eviction is one order over every unit, whatever its kind: the jobs that used a unit, times the
# seconds its loss costs, per compressed byte. A result of one second holding 2 MB is worth about
# 0.5 s/MB; an archive refetches at 13 MB/s, so about 0.08 s/MB for each job that used it.
random_bytes 2000000 blob-two-mb >"$scratch/blob-two-mb"
random_bytes 2000000 archive-two-mb >"$scratch/archive-two-mb"
archive_dir="repository/content_addressable/sha256/$key1"
contested="$scratch/limit-contested"
cached_result 1 "$key2" "$key3" "$contested" "$scratch/blob-two-mb"
mkdir -p "$contested/$archive_dir"
cp "$scratch/archive-two-mb" "$contested/$archive_dir/file"
contested_budget=$(( $(compressed_size "$contested") - 1500000 ))
uses() {
  while (( $# > 0 )); do
    printf '%7d %s\0' "$1" "$2"
    shift 2
  done
}

kind="$scratch/limit-kind"
cp -pR "$contested" "$kind"
touch -t 202401010000.00 "$kind/disk/cas/00/$key2"
touch -t 202401010000.01 "$kind/$archive_dir/file"
check 'a costly result outlives a newer archive' "$cache" limit "$kind" "$contested_budget"
check 'the archive is evicted' test ! -e "$kind/$archive_dir"
check 'the result and its blob are kept' test -f "$kind/disk/ac/00/$key3" -a -f "$kind/disk/cas/00/$key2"

shared="$scratch/limit-shared"
cp -pR "$contested" "$shared"
uses 7 "$archive_dir/file" 1 "disk/ac/00/$key3" >"$scratch/shared-uses"
check 'limit with use counts fits the budget' "$cache" limit --uses "$scratch/shared-uses" "$shared" "$contested_budget"
check 'an archive seven jobs used is kept' test -f "$shared/$archive_dir/file"
check 'the result one job used is evicted with its blob' test ! -e "$shared/disk/ac/00/$key3" -a ! -e "$shared/disk/cas/00/$key2"

free="$scratch/limit-free"
cp -pR "$contested" "$free"
rm "$free/disk/ac/00/$key3"
check 'a blob no result needs fits the budget' "$cache" limit "$free" "$contested_budget"
check 'the blob no result needs is evicted' test ! -e "$free/disk/cas/00/$key2"
check 'the archive is kept' test -f "$free/$archive_dir/file"

# A result whose blob is gone is a miss to Bazel, however long it took: it goes first, and no
# result is left naming a blob that is not there. A result file is small, so the dead one names
# 400 outputs whose hashes, being digests, do not compress: its compressed weight is some
# kilobytes, far over the few bytes by which the tar headers and mtimes move a measurement.
dead_result() { # seconds, result key, stage: a result naming 400 blobs that are not stored
  mkdir -p "$3/disk/ac/00"
  {
    for n in $(seq 1 400); do
      printf '\x12\x49\x0a\x01x\x12\x44\x0a\x40%s\x10\x01' "$(printf 'dead-output-%s' "$n" | sha256sum | cut -d' ' -f1)"
    done
    printf '\x4a\x08\x3a\x02\x08\x01\x42\x02\x08'
    printf '%b' "\\x$(printf '%02x' "$(($1 + 1))")"
  } >"$3/disk/ac/00/$2"
}
dead="$scratch/limit-dead"
cp -pR "$contested" "$dead"
dead_result 120 "$key5" "$dead"
dead_weight=$(( $(compressed_size "$dead") - $(compressed_size "$contested") ))
check 'the dead result weighs kilobytes of the stage' test "$dead_weight" -gt 8000
dead_budget=$(( $(compressed_size "$contested") + dead_weight / 2 ))
check 'a stage with a dead result fits' "$cache" limit "$dead" "$dead_budget"
check 'the dead result is evicted' test ! -e "$dead/disk/ac/00/$key5"
check 'the live result and its blob are kept' test -f "$dead/disk/ac/00/$key3" -a -f "$dead/disk/cas/00/$key2"
check 'the archive is kept' test -f "$dead/$archive_dir/file"

whole="$scratch/limit-whole"
for n in 1 2 3 4 5 6; do
  random_bytes 300000 "whole-blob-$n" >"$scratch/blob-$n"
  cached_result "$n" "$(printf '%064x' $((0x500 + n)))" "$(printf '%064x' $((0x600 + n)))" "$whole" "$scratch/blob-$n"
done
cached_result 3 "$(printf '%064x' 0x503)" "$(printf '%064x' 0x700)" "$whole" "$scratch/blob-3"
whole_budget=$(( $(compressed_size "$whole") * 6 / 10 ))
check 'a stage of results sharing a blob fits' "$cache" limit "$whole" "$whole_budget"
check 'no result names a blob that is gone' test -z "$(python3 -I "$script_dir/ci_cache_order.py" --dangling "$whole" | tr '\0' '\n')"
check 'some results survive the limit' test "$(find "$whole/disk/ac" -type f | wc -l)" -gt 0
check 'some results were evicted by the limit' test "$(find "$whole/disk/ac" -type f | wc -l)" -lt 7

reject 'limit rejects a missing use counts file' "$cache" limit --uses "$scratch/absent-uses" "$shared" "$contested_budget"
printf '%s\0' "$archive_dir/file" >"$scratch/uncounted-uses"
reject 'limit rejects a use count record without a count' "$cache" limit --uses "$scratch/uncounted-uses" "$shared" "$contested_budget"
reject 'limit rejects --uses without a file' "$cache" limit --uses

reject 'limit requires a budget' "$cache" limit "$scratch/limit-under-budget"
reject 'limit rejects extra arguments' "$cache" limit "$scratch/limit-under-budget" 65536 "$scratch/unexpected.tar.zst" extra
check 'invalid limit invocation creates no archive' test ! -e "$scratch/unexpected.tar.zst"
reject 'limit rejects zero budget' "$cache" limit "$scratch/limit-under-budget" 0
reject 'limit rejects negative budget' "$cache" limit "$scratch/limit-under-budget" -1
reject 'limit rejects non-integer budget' "$cache" limit "$scratch/limit-under-budget" 1.5
reject 'limit rejects nonnumeric budget' "$cache" limit "$scratch/limit-under-budget" invalid
mkdir -p "$scratch/limit-symlink/disk/cas/00"
ln -s "$payload" "$scratch/limit-symlink/disk/cas/00/$key1"
reject 'limit rejects symlink entries' "$cache" limit "$scratch/limit-symlink" 65536

# Manifest captures all reusable entries regardless of age, but ignores noise and symlinks.
manifest="$scratch/base-manifest"
check 'manifest accepts live cache roots' "$cache" manifest "$disk" "$repo" >"$scratch/live-manifest"
printf '%s\0' \
  "disk/ac/00/$key1" "disk/ac/00/$key2" "disk/ac/00/$key3" \
  "disk/cas/00/$key4" "disk/cas/00/$key5" \
  "repository/content_addressable/sha256/$key1/file" \
  "repository/content_addressable/sha256/$key1/id-active" \
  "repository/content_addressable/sha256/$key2/file" \
  "repository/content_addressable/sha256/$key2/id-boundary" \
  "repository/content_addressable/sha256/$key3/file" \
  "repository/content_addressable/sha256/$key3/id-old" >"$scratch/expected-manifest"
check 'manifest is sorted and contains only reusable entries' cmp -s "$scratch/expected-manifest" "$scratch/live-manifest"
mkdir -p "$repo/content_addressable/sha256/$key4" "$repo/content_addressable/sha256/$key5"
printf 'orphan' >"$repo/content_addressable/sha256/$key4/id-orphan"
ln -s "$repo/content_addressable/sha256/$key1/file" "$repo/content_addressable/sha256/$key5/file"
printf 'linked payload marker' >"$repo/content_addressable/sha256/$key5/id-linked"
"$cache" manifest "$disk" "$repo" >"$scratch/no-orphans"
check 'manifest excludes markers without regular payloads' cmp -s "$scratch/expected-manifest" "$scratch/no-orphans"
"$cache" manifest "$exported/disk" "$exported/repository" >"$manifest"
cp "$manifest" "$scratch/base-manifest-before"
cp -pR "$exported" "$scratch/base-before"
cp -pR "$exported" "$scratch/delta"
printf 'new CAS\n' >"$scratch/delta/disk/cas/00/$key6"
printf 'new marker\n' >"$scratch/delta/repository/content_addressable/sha256/$key2/id-new"
mkdir -p "$scratch/delta/repository/content_addressable/sha256/$key3"
printf 'unrelated payload\n' >"$scratch/delta/repository/content_addressable/sha256/$key3/file"
printf 'unrelated marker\n' >"$scratch/delta/repository/content_addressable/sha256/$key3/id-new"
check 'subtract accepts valid base manifest' "$cache" subtract "$scratch/delta" "$manifest"
check 'subtract removes duplicate action' test ! -e "$scratch/delta/disk/ac/00/$key1"
check 'subtract removes duplicate CAS' test ! -e "$scratch/delta/disk/cas/00/$key4"
check 'subtract keeps new CAS' test -f "$scratch/delta/disk/cas/00/$key6"
check 'subtract removes whole base repository unit' test ! -e "$scratch/delta/repository/content_addressable/sha256/$key1"
check 'new marker does not retain base repository unit' test ! -e \
  "$scratch/delta/repository/content_addressable/sha256/$key2"
check 'unrelated checksum payload remains' test -f \
  "$scratch/delta/repository/content_addressable/sha256/$key3/file"
check 'unrelated checksum marker remains' test -f \
  "$scratch/delta/repository/content_addressable/sha256/$key3/id-new"
check 'base cache remains unchanged' diff -r "$scratch/base-before" "$exported"
check 'base manifest remains unchanged' cmp -s "$scratch/base-manifest-before" "$manifest"
cp -pR "$exported" "$scratch/all-base"
check 'all-base subtraction succeeds' "$cache" subtract "$scratch/all-base" "$manifest"
check 'all-base subtraction leaves no files' test -z "$(find "$scratch/all-base" -type f -print)"
check 'empty delta retains disk root' test -d "$scratch/all-base/disk"
check 'empty delta retains repository root' test -d "$scratch/all-base/repository/content_addressable"
: >"$scratch/empty-manifest"
cp -pR "$exported" "$scratch/no-base"
check 'empty manifest subtracts nothing' "$cache" subtract "$scratch/no-base" "$scratch/empty-manifest"
check 'empty manifest retains all files' diff -r "$exported" "$scratch/no-base"
cp -pR "$exported" "$scratch/marker-only-base"
printf 'new marker\n' >"$scratch/marker-only-base/repository/content_addressable/sha256/$key1/id-new"
cp -pR "$scratch/marker-only-base" "$scratch/marker-only-before"
printf '%s\0' "repository/content_addressable/sha256/$key1/id-active" >"$scratch/marker-only-manifest"
check 'marker-only manifest subtraction succeeds' "$cache" subtract "$scratch/marker-only-base" "$scratch/marker-only-manifest"
check 'marker-only manifest preserves payload and all markers' diff -r "$scratch/marker-only-before" "$scratch/marker-only-base"
reject 'manifest requires both roots' "$cache" manifest "$disk"
reject 'manifest rejects filesystem root' "$cache" manifest / "$repo"
reject 'manifest rejects root traversal' "$cache" manifest "$scratch/path-component/../disk input" "$repo"
ln -s "$disk" "$scratch/disk-link"
reject 'manifest rejects symlink root' "$cache" manifest "$scratch/disk-link" "$repo"
reject 'subtract rejects staging root symlink' "$cache" subtract "$scratch/disk-link" "$manifest"
ln -s "$manifest" "$scratch/manifest-link"
reject 'subtract rejects manifest symlink' "$cache" subtract "$scratch/no-base" "$scratch/manifest-link"
reject 'subtract rejects staging symlink entries' "$cache" subtract "$scratch/limit-symlink" "$manifest"
reject 'subtract rejects traversal in staging root' "$cache" subtract "$scratch/path-component/../no-base" "$manifest"
for invalid in "/disk/ac/00/$key1" "disk/../disk/ac/00/$key1" \
  "disk/ac/ff/$key1" "disk/tmp/$key1" "repository/content_addressable/sha256/$key1" ""; do
  printf '%s\0' "$invalid" >"$scratch/invalid-manifest"
  reject 'subtract rejects invalid manifest path' "$cache" subtract "$scratch/no-base" "$scratch/invalid-manifest"
done
printf 'disk/ac/00/%s' "$key1" >"$scratch/invalid-manifest"
reject 'subtract rejects unterminated manifest' "$cache" subtract "$scratch/no-base" "$scratch/invalid-manifest"
printf '%s\0' "disk/ac/00/$key1" \
  "repository/content_addressable/sha256/$key1/file" "disk/../invalid" >"$scratch/invalid-manifest"
reject 'subtract validates all records before removing disk or repository entries' \
  "$cache" subtract "$scratch/no-base" "$scratch/invalid-manifest"
check 'invalid manifests do not mutate stage' diff -r "$exported" "$scratch/no-base"

# Selection is age-independent and validates every input before creating a stage.
printf '%s\0' "disk/cas/00/$key5" \
  "repository/content_addressable/sha256/$key2/id-boundary" \
  "repository/content_addressable/sha256/$key2/id-boundary" \
  "disk/cas/00/$key6" "repository/content_addressable/sha256/$key6/file" \
  "repository/content_addressable/sha256/$key4/id-orphan" >"$scratch/selected-manifest"
selected="$scratch/selected"
check 'select accepts duplicates and genuine cache misses' \
  "$cache" select "$disk" "$repo" "$scratch/selected-manifest" "$selected"
mkdir -p "$scratch/selected-expected/disk/cas/00" \
  "$scratch/selected-expected/repository/content_addressable/sha256/$key2"
cp -p "$disk/cas/00/$key5" "$scratch/selected-expected/disk/cas/00/"
cp -p "$repo/content_addressable/sha256/$key2/"* \
  "$scratch/selected-expected/repository/content_addressable/sha256/$key2/"
check 'select retains only chosen disk entries and atomic repository units' \
  diff -r "$scratch/selected-expected" "$selected"
check 'select preserves old file timestamp' test \
  "$(stat -c %Y "$disk/cas/00/$key5")" -eq "$(stat -c %Y "$selected/disk/cas/00/$key5")"
check 'select empty manifest succeeds' \
  "$cache" select "$disk" "$repo" "$scratch/empty-manifest" "$scratch/selected-empty"
check 'select empty manifest produces no files' test -z "$(find "$scratch/selected-empty" -type f -print)"
reject 'select requires destination' "$cache" select "$disk" "$repo" "$manifest"
reject 'select rejects extra arguments' "$cache" select "$disk" "$repo" "$manifest" "$scratch/extra-select" extra
reject 'select rejects filesystem root' "$cache" select / "$repo" "$manifest" "$scratch/root-select"
reject 'select rejects overlapping roots' "$cache" select "$disk" "$disk/sub" "$manifest" "$scratch/overlap-select"
reject 'select rejects destination inside source' "$cache" select "$disk" "$repo" "$manifest" "$disk/selected"
reject 'select rejects destination containing source' "$cache" select "$disk" "$repo" "$manifest" "$scratch"
reject 'select rejects symlink root' "$cache" select "$scratch/disk-link" "$repo" "$manifest" "$scratch/link-select"
reject 'select rejects symlink manifest' "$cache" select "$disk" "$repo" "$scratch/manifest-link" "$scratch/link-manifest-select"
reject 'select rejects root traversal' "$cache" select "$scratch/path-component/../disk input" "$repo" "$manifest" "$scratch/traversal-select"
mkdir -p "$scratch/selection-unchanged"
for invalid in "/disk/ac/00/$key1" "disk/../disk/ac/00/$key1" \
  "disk/ac/ff/$key1" "disk/tmp/$key1" ""; do
  printf '%s\0' "disk/ac/00/$key1" "$invalid" >"$scratch/invalid-selection"
  reject 'select validates all manifest records before destination mutation' \
    "$cache" select "$disk" "$repo" "$scratch/invalid-selection" "$scratch/selection-unchanged"
  check 'invalid manifest leaves destination empty' test -z "$(find "$scratch/selection-unchanged" -mindepth 1 -print)"
done
printf 'disk/ac/00/%s' "$key1" >"$scratch/invalid-selection"
reject 'select rejects unterminated manifest without creating destination' \
  "$cache" select "$disk" "$repo" "$scratch/invalid-selection" "$scratch/selection-not-created"
check 'invalid selection destination remains absent' test ! -e "$scratch/selection-not-created"
printf '%s\0' "disk/ac/00/$key1" "disk/ac/00/$key6" >"$scratch/invalid-selection"
reject 'select rejects selected disk symlink before any copies' \
  "$cache" select "$disk" "$repo" "$scratch/invalid-selection" "$scratch/selection-unchanged"
printf '%s\0' "disk/ac/00/$key1" "repository/content_addressable/sha256/$key5/id-linked" >"$scratch/invalid-selection"
reject 'select rejects symlink repository payload before any copies' \
  "$cache" select "$disk" "$repo" "$scratch/invalid-selection" "$scratch/selection-unchanged"
ln -s "$repo/content_addressable/sha256/$key2/id-boundary" "$repo/content_addressable/sha256/$key2/id-linked"
printf '%s\0' "disk/ac/00/$key1" "repository/content_addressable/sha256/$key2/file" >"$scratch/invalid-selection"
reject 'select validates every marker in a selected atomic checksum' \
  "$cache" select "$disk" "$repo" "$scratch/invalid-selection" "$scratch/selection-unchanged"
check 'source validation failures leave destination empty' test -z "$(find "$scratch/selection-unchanged" -mindepth 1 -print)"
mkdir -p "$scratch/parent-links" "$disk/linked"
ln -s "$disk/cas" "$disk/linked/cas"
printf '%s\0' "disk/linked/cas/00/$key5" >"$scratch/linked-selection"
reject 'select rejects symlink ancestor below canonical cache root' \
  "$cache" select "$disk" "$repo" "$scratch/linked-selection" "$scratch/selection-unchanged"
check 'linked selection leaves destination empty' test -z "$(find "$scratch/selection-unchanged" -mindepth 1 -print)"
ln -s "$scratch/selection-unchanged" "$scratch/parent-links/destination"
reject 'select rejects symlink destination root' \
  "$cache" select "$disk" "$repo" "$manifest" "$scratch/parent-links/destination"
ln -s "$scratch" "$scratch/parent-links/workspace"
printf '%s\0' "disk/cas/00/$key5" >"$scratch/trusted-selection"
alias_root="$scratch/parent-links/workspace"
check 'select canonicalizes trusted ancestor aliases for all inputs' \
  "$cache" select "$alias_root/disk input" "$alias_root/repository input" \
  "$alias_root/trusted-selection" "$alias_root/ancestor-selected"
check 'ancestor alias selection copies the selected payload' \
  cmp -s "$disk/cas/00/$key5" "$scratch/ancestor-selected/disk/cas/00/$key5"
check 'ancestor alias selection copies no unselected entries' test \
  "$(find "$scratch/ancestor-selected" -type f | wc -l)" -eq 1

printf '%d cases, %d failures\n' "$cases" "$failures"
exit "$((failures > 0))"
