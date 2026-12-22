#!/usr/bin/env bash
# shellcheck disable=SC2329 # the functions are exported and run by `bash -c try` under the limit
# Download artifacts of a workflow run as actions/download-artifact does, but with a time limit per try and one more try.
#
# A download is an idempotent read of immutable artifacts from storage outside our control, and it can stall: on
# 2026-12-22 one shard's seed download stood for 30 minutes and one e2e job's harness download for 12 until its job limit
# ejected a merge-queue group, while the same artifacts took seconds for every sibling. The action ends an attempt only
# after 30 s without data, so a connection that stalls or trickles stands for the job (actions/toolkit#2584 proposes the
# same remedy this script applies: abandon the attempt and fetch again on a new connection). The first try is therefore
# cut at LIMIT_SECONDS and reported as a warning naming the artifact; the second try fails the step, naming it again.
#
# The action's selection and layout are kept: the newest artifact of each name in the run; `name`, `artifact-ids` or
# `pattern` narrow it; one artifact, or `merge-multiple`, extracts into the destination, several into one directory per
# name. Each zip is checked against the sha256 digest the API reports.
#
# Usage: tools/ci-download.sh LIMIT_SECONDS
# Environment: GH_TOKEN, GH_REPO (owner/name), RUN_ID, DEST, MERGE_MULTIPLE (true|false), and at most one of
# ARTIFACT_NAME, ARTIFACT_IDS (comma separated), ARTIFACT_PATTERN (a glob); with none, every artifact of the run.
# Needs the `actions: read` permission. Not a general client: it exists for the one place the limit lives.
set -euo pipefail

(( $# == 1 )) || { echo 'usage: ci-download.sh LIMIT_SECONDS' >&2; exit 2; }
limit=$1
: "${GH_TOKEN:?}" "${GH_REPO:?}" "${RUN_ID:?}" "${DEST:?}" "${MERGE_MULTIPLE:?}"
ARTIFACT_NAME=${ARTIFACT_NAME-} ARTIFACT_IDS=${ARTIFACT_IDS-} ARTIFACT_PATTERN=${ARTIFACT_PATTERN-}
export GH_TOKEN GH_REPO RUN_ID DEST MERGE_MULTIPLE ARTIFACT_NAME ARTIFACT_IDS ARTIFACT_PATTERN

if [[ -n $ARTIFACT_NAME && -n $ARTIFACT_IDS ]]; then
  echo '::error::artifact name and artifact ids cannot be used together' >&2
  exit 2
fi
label=${ARTIFACT_NAME:-${ARTIFACT_IDS:-${ARTIFACT_PATTERN:-all artifacts}}}
export label

# The newest artifact of each name that has not expired: id, name and digest, one tab-separated line each.
run_artifacts() {
  gh api --paginate "repos/$GH_REPO/actions/runs/$RUN_ID/artifacts?per_page=100" \
    --jq '.artifacts[] | select(.expired | not) | [.created_at, .id, .name, (.digest // "")] | @tsv' |
    sort -t $'\t' -k 3,3 -k 1,1r |
    awk -F '\t' '!seen[$3]++ { print $2 "\t" $3 "\t" $4 }'
}

# shellcheck disable=SC2053 # the pattern is a glob
wanted() {
  local id=$1 name=$2
  if [[ -n $ARTIFACT_NAME ]]; then [[ $name == "$ARTIFACT_NAME" ]]
  elif [[ -n $ARTIFACT_IDS ]]; then [[ ,${ARTIFACT_IDS// /}, == *,"$id",* ]]
  elif [[ -n $ARTIFACT_PATTERN ]]; then [[ $name == $ARTIFACT_PATTERN ]]
  fi
}

# One try, run under the limit: everything is fetched and extracted from scratch into DEST. Status 3 means the run
# has no such artifacts, which a second try cannot change.
try() {
  set -euo pipefail
  local selected id name digest target ids
  zips=$(mktemp -d)
  trap 'rm -rf "$zips"' EXIT
  # The listing lands in a file first: a process substitution would lose its failure, and a listing that stops after
  # some pages must fail the try rather than select from the pages that came.
  run_artifacts >"$zips/listing"
  : >"$zips/selected"
  while IFS=$'\t' read -r id name digest; do
    if [[ -z $ARTIFACT_NAME$ARTIFACT_IDS$ARTIFACT_PATTERN ]] || wanted "$id" "$name"; then
      printf '%s\t%s\t%s\n' "$id" "$name" "$digest" >>"$zips/selected"
    fi
  done <"$zips/listing"
  selected=$(wc -l <"$zips/selected")
  if (( selected == 0 )); then
    echo "No artifact of run $RUN_ID matches $label" >&2
    return 3
  fi
  ids=$(tr ',' '\n' <<<"$ARTIFACT_IDS" | grep -c . || true)
  if [[ -n $ARTIFACT_IDS ]] && (( selected != ids )); then
    echo "Only $selected of the $ids artifact ids $ARTIFACT_IDS are in run $RUN_ID" >&2
    return 3
  fi
  while IFS=$'\t' read -r id name digest; do
    target=$DEST
    if [[ $MERGE_MULTIPLE != true && -z $ARTIFACT_NAME && $selected -gt 1 ]]; then target=$DEST/$name; fi
    gh api "repos/$GH_REPO/actions/artifacts/$id/zip" >"$zips/$id.zip"
    if [[ -n $digest && sha256:$(sha256sum <"$zips/$id.zip" | cut -d ' ' -f 1) != "$digest" ]]; then
      echo "Artifact $name (id $id) does not match its digest $digest" >&2
      return 1
    fi
    mkdir -p "$target"
    unzip -q -o "$zips/$id.zip" -d "$target"
    rm "$zips/$id.zip"
  done <"$zips/selected"
}
export -f run_artifacts wanted try

failure=$(mktemp)
trap 'rm -f "$failure"' EXIT
for attempt in 1 2; do
  status=0
  timeout --kill-after=10 "$limit" bash -c try 2>"$failure" || status=$?
  if (( status == 0 )); then exit 0; fi
  if (( status == 3 )); then
    echo "::error title=Artifact download failed::$(cat "$failure")"
    exit 1
  fi
  if (( status == 124 )); then reason="did not finish within $limit s"; else reason="failed (exit $status): $(tail -n 3 "$failure" | paste -sd ' ' -)"; fi
  if (( attempt == 1 )); then
    echo "::warning title=Artifact download retried::Downloading $label $reason; trying once more."
  else
    echo "::error title=Artifact download failed::Downloading $label failed twice; the second try $reason."
  fi
done
exit 1
