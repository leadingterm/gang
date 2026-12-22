#!/usr/bin/env bash
set -euo pipefail

(( $# == 5 )) || { echo 'Usage: ci-cache-retention.sh purge|admit|replace|reject REF PREFIX KEY BUDGET' >&2; exit 2; }
operation=$1 ref=$2 prefix=$3 key=$4 budget=$5
[[ $key == "$prefix"?* && $budget =~ ^[1-9][0-9]{0,9}$ ]] && (( budget <= 2250000000 )) || exit 2
[[ $ref == refs/heads/main && $prefix =~ ^bazel-v3-linux-(x86_64-Linux-X64|arm64-Linux-ARM64)-(fastbuild|opt)-default-$ ]] || exit 2

inventory() {
  gh api "repos/$GH_REPO/actions/caches?per_page=100" --paginate |
    jq -cs '[.[].actions_caches[]]'
}

entries=$(inventory)
entries_total() { jq '[.[].size_in_bytes] | add // 0' <<< "$1"; }
total=$(entries_total "$entries")
owned_total() {
  jq --arg ref "$ref" '
    [.[] | select(.ref == $ref and (.key | startswith("bazel-v3-") or startswith("nix-"))) | .size_in_bytes] | add // 0
  ' <<< "$1"
}
owned=$(owned_total "$entries")
superseded=$(jq -c --arg ref "$ref" --arg prefix "$prefix" --arg key "$key" '
  [.[] | select(.ref == $ref and .key != $key and (.key | startswith($prefix)))] | sort_by(.id)
' <<< "$entries")
old_bytes=$(entries_total "$superseded")
replacement_budget=9750000000
steady_budget=7500000000

# A Bazel cache key that names neither compilation mode is from before the mode joined the key (#152): no job
# restores it, and while it stays it can fill the budget so that no new generation is ever admitted.
unrestorable=$(jq -c --arg ref "$ref" '
  [.[] | select(.ref == $ref and (.key | startswith("bazel-v3-")) and ((.key | test("-(fastbuild|opt)-default-")) | not))] | sort_by(.id)
' <<< "$entries")

published=$(jq -c --arg ref "$ref" --arg key "$key" \
  '[.[] | select(.ref == $ref and .key == $key)]' <<< "$entries")

case $operation in
  purge)
    while IFS=$'\t' read -r cache_id size; do
      gh api --method DELETE "repos/$GH_REPO/actions/caches/$cache_id" --silent
      printf 'Retired unrestorable cache ID %s (%s bytes)\n' "$cache_id" "$size"
    done < <(jq -r '.[] | [.id, .size_in_bytes] | @tsv' <<< "$unrestorable")
    ;;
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
    # `limit` measures a plain tar; GitHub stores tar --posix with pax headers and a long-range zstd window, which makes
    # a few hundredths of a percent more (run 51013394035: 1000079198 stored against 999890095 measured).
    framing_slack=$((budget / 100))
    refusal=
    if (( fresh_bytes <= 0 )); then
      refusal='the saved snapshot is empty'
    elif (( fresh_bytes > budget + framing_slack )); then
      refusal="the saved snapshot is $fresh_bytes bytes, over its budget of $budget bytes plus 1%"
    elif (( total > replacement_budget )); then
      refusal="the repository holds $total bytes, over its budget of $replacement_budget bytes"
    elif (( owned - old_bytes > steady_budget )); then
      refusal="the Bazel and Nix caches of main hold $((owned - old_bytes)) bytes once the previous generation goes, over their budget of $steady_budget bytes"
    fi
    if [[ -n $refusal ]]; then
      gh api --method DELETE "repos/$GH_REPO/actions/caches/$fresh_id" --silent
      printf 'Cache replacement refused: %s; removed generation %s, old generation retained\n' "$refusal" "$fresh_id" >&2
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
