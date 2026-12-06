#!/usr/bin/env bash
# Query CI roots or partition newline-delimited labels into one-based shards.
set -euo pipefail
export LC_ALL=C

if [[ ${1:-} == --query ]] && { (( $# == 1 )) || [[ $# == 2 && $2 == --cache-probe ]]; }; then
  query=$(cat <<'QUERY'
let roots = //... except attr("tags", "(^|, |\[)manual(, |\]$)", //...) in tests($roots) union (kind(".* rule", $roots) except kind(".*_test rule", $roots) except kind("test_suite rule", $roots))
QUERY
  )
  if [[ ${2:-} == --cache-probe ]]; then
    query+=" union @rust_crates//:aws-sdk-s3"
  fi
  exec "${BAZEL:-bazel}" query --output=label "$query"
fi

overrides=
if [[ ${1-} == --overrides && $# == 4 ]]; then
  overrides=$2
  shift 2
fi
if (( $# != 2 )) || [[ ! $1 =~ ^[0-9]+$ || ! $2 =~ ^[0-9]+$ ]]; then
  echo "Usage: $0 --query [--cache-probe] | [--overrides FILE] INDEX COUNT (positive decimal integers, INDEX <= COUNT)" >&2
  exit 2
fi

index=$1
count=$2
# Normalize without arithmetic so leading zeroes and large values are safe.
while [[ ${#index} -gt 1 && $index == 0* ]]; do index=${index#0}; done
while [[ ${#count} -gt 1 && $count == 0* ]]; do count=${count#0}; done
if [[ $index == 0 || $count == 0 ]] ||
  (( ${#index} > ${#count} )) ||
  { (( ${#index} == ${#count} )) && [[ $index > $count ]]; }; then
  echo 'INDEX and COUNT must be positive, and INDEX must not exceed COUNT' >&2
  exit 2
fi

workdir=$(mktemp -d "${TMPDIR:-/tmp}/ci-targets.XXXXXXXX")
trap 'rm -rf "$workdir"' EXIT

# Validate every input label before producing any shard output.
while IFS= read -r label || [[ -n $label ]]; do
  case $label in
    *[[:space:]]*) echo "Invalid target label: $label" >&2; exit 1 ;;
    //*:* | @*:*) printf '%s\n' "$label" ;;
    *) echo "Invalid target label: $label" >&2; exit 1 ;;
  esac
done >"$workdir/targets"

sort -u "$workdir/targets" >"$workdir/sorted"
awk -F '\t' -v index_wanted="$index" -v count="$count" '
  FILENAME == ARGV[1] {
    if (NF != 2 || $1 !~ /^(@[^[:space:]]+)?\/\/[^[:space:]]*:[^[:space:]]+$/ ||
        $2 !~ /^[1-9][0-9]*$/ || $2 > count || $1 in assigned) {
      print "Invalid shard override at " FILENAME ":" FNR > "/dev/stderr"
      exit 1
    }
    assigned[$1] = $2
    next
  }
  { shard = ($0 in assigned) ? assigned[$0] : ((FNR - 1) % count) + 1 }
  shard == index_wanted { print }
' "${overrides:-/dev/null}" "$workdir/sorted"
