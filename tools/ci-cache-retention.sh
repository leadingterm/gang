#!/usr/bin/env bash
set -euo pipefail

(( $# == 5 )) || { echo 'Usage: ci-cache-retention.sh admit|replace|reject REF PREFIX KEY BUDGET' >&2; exit 2; }
operation=$1 ref=$2 prefix=$3 key=$4 budget=$5
[[ $key == "$prefix"?* && $budget =~ ^[1-9][0-9]{0,9}$ ]] && (( budget <= 2250000000 )) || exit 2
case $ref in
  refs/heads/main) [[ $prefix =~ ^bazel-v3-linux-(x86_64-Linux-X64|arm64-Linux-ARM64)-(fastbuild|opt)-default-$ ]] ;;
  refs/heads/build/config-gang) [[ $ref == "${GITHUB_REF:-}" && ${GITHUB_EVENT_NAME:-} == push && $prefix == "gang-cache-proof-${GITHUB_RUN_ID:?}-" && $budget -le 1000000 ]] ;;
  *) exit 2 ;;
esac

inventory() {
  gh api "repos/$GH_REPO/actions/caches?per_page=100" --paginate |
    jq -cs '[.[].actions_caches[]]'
}

entries=$(inventory)
entries_total() { jq '[.[].size_in_bytes] | add // 0' <<< "$1"; }
total=$(entries_total "$entries")
owned_total() {
  jq --arg ref "$ref" --arg prefix "$prefix" '
    [.[] | select(.ref == $ref) |
      select(if $ref == "refs/heads/main" then
          (.key | startswith("bazel-v3-") or startswith("nix-"))
        else (.key | startswith($prefix)) end) | .size_in_bytes] | add // 0
  ' <<< "$1"
}
owned=$(owned_total "$entries")
superseded=$(jq -c --arg ref "$ref" --arg prefix "$prefix" --arg key "$key" '
  ($prefix | sub("-opt-default-$"; "-default-")) as $legacy |
  [.[] | select(.ref == $ref and .key != $key and
    ((.key | startswith($prefix)) or
     ($legacy != $prefix and (.key | startswith($legacy)))))] | sort_by(.id)
' <<< "$entries")
old_bytes=$(entries_total "$superseded")
replacement_budget=9750000000
steady_budget=7500000000

published=$(jq -c --arg ref "$ref" --arg key "$key" \
  '[.[] | select(.ref == $ref and .key == $key)]' <<< "$entries")

case $operation in
  admit)
    printf 'Cache admission: repository=%s owned=%s incoming_cap=%s superseded=%s\n' "$total" "$owned" "$budget" "$old_bytes"
    if [[ $published != '[]' ]] || (( total + budget > replacement_budget || owned + budget - old_bytes > steady_budget )); then
      echo 'Cache admission refused: key already exists or byte budget exceeded' >&2
      exit 1
    fi
    ;;
  reject)
    if [[ $published == '[]' ]]; then exit 0; fi
    fresh_id=$(jq -er 'select(length == 1) | .[0].id' <<< "$published")
    gh api --method DELETE "repos/$GH_REPO/actions/caches/$fresh_id" --silent
    printf 'Rejected unverified cache ID %s; previous generation retained\n' "$fresh_id"
    ;;
  replace)
    fresh=$(jq -er 'select(length == 1) | .[0] | [.id, .size_in_bytes] | @tsv' <<< "$published")
    IFS=$'\t' read -r fresh_id fresh_bytes <<< "$fresh"
    if (( fresh_bytes <= 0 || fresh_bytes > budget || total > replacement_budget || owned - old_bytes > steady_budget )); then
      gh api --method DELETE "repos/$GH_REPO/actions/caches/$fresh_id" --silent
      printf 'Cache replacement refused: removed unverified generation %s; old generation retained\n' "$fresh_id" >&2
      exit 1
    fi
    printf 'Cache replacement: key=%s bytes=%s repository_before_delete=%s\n' "$key" "$fresh_bytes" "$total"
    while IFS=$'\t' read -r cache_id size; do
      gh api --method DELETE "repos/$GH_REPO/actions/caches/$cache_id" --silent
      printf 'Retired cache ID %s (%s bytes)\n' "$cache_id" "$size"
    done < <(jq -r '.[] | [.id, .size_in_bytes] | @tsv' <<< "$superseded")
    after=$(inventory)
    jq -e --argjson deleted "$superseded" --arg ref "$ref" --arg key "$key" '
      any(.[]; .ref == $ref and .key == $key) and
      ([.[].id] - [$deleted[].id] == [.[].id])
    ' <<< "$after" >/dev/null
    after_bytes=$(entries_total "$after")
    after_owned=$(owned_total "$after")
    printf 'Cache repository after replacement: %s bytes (%s owned)\n' "$after_bytes" "$after_owned"
    (( after_bytes <= replacement_budget && after_owned <= steady_budget ))
    ;;
  *) exit 2 ;;
esac
