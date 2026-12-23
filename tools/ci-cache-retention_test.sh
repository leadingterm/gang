#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export GH_REPO=example/gang INVENTORY="$scratch/inventory" DELETIONS="$scratch/deletions"
ref=refs/heads/main
prefix=bazel-v3-linux-x86_64-Linux-X64-opt-default-
key="${prefix}hash-new"

gh() {
  case "$*" in
    'api repos/example/gang/actions/caches?per_page=100 --paginate') jq -c '{actions_caches: .}' "$INVENTORY" ;;
    'api --method DELETE repos/example/gang/actions/caches/'*' --silent')
      local cache_id=${4##*/}
      jq -e --argjson id "$cache_id" 'any(.[]; .id == $id)' "$INVENTORY" >/dev/null ||
        { echo "deleted cache $cache_id, which the inventory does not hold: $(jq -c 'map(.id)' "$INVENTORY")" >&2; return 1; }
      jq --argjson id "$cache_id" 'map(select(.id != $id))' "$INVENTORY" > "$INVENTORY.new"
      mv "$INVENTORY.new" "$INVENTORY"
      printf '%s\n' "$cache_id" >> "$DELETIONS"
      ;;
    *) return 2 ;;
  esac
}
export -f gh

inventory_ids() { # JSON array of the cache ids the inventory must hold, in order
  local found
  found=$(jq -c 'map(.id)' "$INVENTORY")
  [[ $found == "$1" ]] || { echo "expected the inventory to hold cache ids $1, found $found" >&2; exit 1; }
}

reset_inventory() {
  : > "$DELETIONS"
  jq -n --arg prefix "$prefix" --arg ref "$ref" '[
    {id:1, ref:$ref, key:($prefix+"hash-old"), size_in_bytes:800000000},
    {id:2, ref:$ref, key:"bazel-v3-linux-x86_64-Linux-X64-default-legacy", size_in_bytes:1600000000},
    {id:3, ref:$ref, key:"bazel-v3-linux-x86_64-Linux-X64-fastbuild-default-other", size_in_bytes:2000000000},
    {id:4, ref:"refs/pull/99/merge", key:($prefix+"hash-old"), size_in_bytes:1000000000}
  ]' > "$INVENTORY"
}

publish() {
  jq --arg ref "$ref" --arg key "$key" --argjson bytes "$1" \
    '. + [{id:5, ref:$ref, key:$key, size_in_bytes:$bytes}]' "$INVENTORY" > "$INVENTORY.new"
  mv "$INVENTORY.new" "$INVENTORY"
}

retention() { bash tools/ci-cache-retention.sh "$1" "$ref" "$prefix" "$key" "${2:-1000000000}"; }

reset_inventory
retention admit
[[ ! -s $DELETIONS ]]
if retention replace; then exit 1; fi
[[ ! -s $DELETIONS ]]
publish 900000000
retention replace
[[ $(<"$DELETIONS") == 1 ]]
inventory_ids '[2,3,4,5]'

reset_inventory
retention reject
[[ ! -s $DELETIONS ]]
publish 900000000
if retention admit; then exit 1; fi
retention reject
[[ $(<"$DELETIONS") == 5 ]]
inventory_ids '[1,2,3,4]'

# `limit` owns the snapshot's budget; GitHub stores a few hundredths of a percent more than it measures (run 51013394035:
# 1000079198 stored against 999890095 measured), and only the totals decide whether the replacement holds.
reset_inventory
publish 1009999999
retention replace
[[ $(<"$DELETIONS") == 1 ]]
inventory_ids '[2,3,4,5]'

# A refusal names the condition that failed and deletes only the published generation.
refused() { # message fragment: the replacement is refused for it, and only generation 5 goes
  if retention replace 2>"$scratch/refusal"; then echo "replacement must be refused: $1" >&2; exit 1; fi
  grep -qF -- "$1" "$scratch/refusal" || { echo "refusal does not say '$1':" >&2; cat "$scratch/refusal" >&2; exit 1; }
  [[ $(<"$DELETIONS") == 5 ]]
  inventory_ids '[1,2,3,4]'
}
reset_inventory
publish 0
refused 'the saved snapshot is empty'

reset_inventory
jq '. + [{id:6, ref:"refs/heads/other", key:"unrelated", size_in_bytes:8800000000}]' "$INVENTORY" > "$INVENTORY.new"
mv "$INVENTORY.new" "$INVENTORY"
publish 900000000
if retention replace 2>"$scratch/refusal"; then exit 1; fi
grep -qF 'the repository holds 15100000000 bytes, over its budget of 9750000000 bytes' "$scratch/refusal"

reset_inventory
jq 'map(if .id == 3 then .key = "nix-v3-Linux-X64-big" | .size_in_bytes = 6600000000 elif .id == 2 then .size_in_bytes = 100000000 else . end)' "$INVENTORY" > "$INVENTORY.new"
mv "$INVENTORY.new" "$INVENTORY"
publish 900000000
if retention replace 2>"$scratch/refusal"; then exit 1; fi
grep -qF 'the Bazel and Nix caches of main hold 7600000000 bytes' "$scratch/refusal"

reset_inventory
publish 5500000000
if retention admit; then exit 1; fi
[[ ! -s $DELETIONS ]]
if retention admit 5000000000; then exit 1; fi
[[ ! -s $DELETIONS ]]

reset_inventory
if GITHUB_REF=refs/heads/build/config-gang GITHUB_EVENT_NAME=push GITHUB_RUN_ID=123 \
  bash tools/ci-cache-retention.sh admit refs/heads/build/config-gang gang-cache-proof-123- gang-cache-proof-123-new 1000000; then
  echo 'Cache retention must reject a non-main publisher' >&2
  exit 1
fi
[[ ! -s $DELETIONS ]]
# A repository filled by generations whose keys no job can restore must not stop the first current generation.
# These are the entries that blocked every promotion after the compilation mode joined the key.
jq -n --arg ref "$ref" --arg prefix "$prefix" '[
  {id:21, ref:$ref, key:"bazel-v3-linux-x86_64-Linux-X64-default-37cd", size_in_bytes:1900000000},
  {id:22, ref:$ref, key:"bazel-v3-linux-x86_64-Linux-X64-default-38ce", size_in_bytes:1900000000},
  {id:23, ref:$ref, key:"bazel-v3-linux-x86_64-Linux-X64-default-39df", size_in_bytes:1900000000},
  {id:24, ref:$ref, key:"bazel-v3-linux-arm64-Linux-ARM64-default-37cd", size_in_bytes:1800000000},
  {id:25, ref:$ref, key:"bazel-v3-linux-arm64-Linux-ARM64-default-38ce", size_in_bytes:1800000000},
  {id:26, ref:"refs/pull/178/merge", key:"bazel-v3-linux-x86_64-Linux-X64-pr178-37cd", size_in_bytes:170000000},
  {id:27, ref:$ref, key:"nix-v3-Linux-X64-abc", size_in_bytes:930000000},
  {id:28, ref:$ref, key:($prefix+"hash-current"), size_in_bytes:600000000},
  {id:29, ref:$ref, key:"bazel-v3-linux-x86_64-Linux-X64-fastbuild-default-hash-current", size_in_bytes:1000000000}
]' > "$INVENTORY"
: > "$DELETIONS"
if retention admit; then echo 'a repository full of unrestorable caches must refuse admission before the purge' >&2; exit 1; fi
retention purge
[[ $(<"$DELETIONS") == $'21\n22\n23\n24\n25' ]]
inventory_ids '[26,27,28,29]'
retention admit
: > "$DELETIONS"
retention purge
[[ ! -s $DELETIONS ]]
if bash tools/ci-cache-retention.sh purge refs/heads/build/config-gang gang-cache-proof-123- gang-cache-proof-123-new 1000000; then
  echo 'Cache purge must reject a non-main publisher' >&2
  exit 1
fi

printf 'Cache retention: purge of unrestorable generations, admission, verified replacement, exact-ID isolation and failure preservation passed\n'
