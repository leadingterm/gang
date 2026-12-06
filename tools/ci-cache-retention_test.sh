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
      jq -e --argjson id "$cache_id" 'any(.[]; .id == $id)' "$INVENTORY" >/dev/null
      jq --argjson id "$cache_id" 'map(select(.id != $id))' "$INVENTORY" > "$INVENTORY.new"
      mv "$INVENTORY.new" "$INVENTORY"
      printf '%s\n' "$cache_id" >> "$DELETIONS"
      ;;
    *) return 2 ;;
  esac
}
export -f gh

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
[[ $(<"$DELETIONS") == $'1\n2' ]]
jq -e 'map(.id) == [3,4,5]' "$INVENTORY" >/dev/null

reset_inventory
retention reject
[[ ! -s $DELETIONS ]]
publish 900000000
if retention admit; then exit 1; fi
retention reject
[[ $(<"$DELETIONS") == 5 ]]
jq -e 'map(.id) == [1,2,3,4]' "$INVENTORY" >/dev/null

reset_inventory
publish 1000000001
if retention replace; then exit 1; fi
[[ $(<"$DELETIONS") == 5 ]]
jq -e 'map(.id) == [1,2,3,4]' "$INVENTORY" >/dev/null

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
printf 'Cache retention: admission, verified replacement, exact-ID isolation and failure preservation passed\n'
