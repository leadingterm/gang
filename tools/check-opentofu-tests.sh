#!/usr/bin/env bash
# Every native test file must be selected by a Bazel contract test, not merely in its runfiles,
# and a package with several test files must also run them all in one invocation.
set -euo pipefail
. "$(dirname "$0")/devshell.sh"
cd "$(dirname "$0")/.."
bazel=${BAZEL:-bazel}
declare -A file_counts

while IFS= read -r -d '' file; do
  if [[ $file == */tests/* ]]; then
    package=${file%/tests/*}
  else
    package=${file%/*}
  fi
  test_file=${file#"$package"/}
  file_counts[$package]=$((${file_counts[$package]:-0} + 1))
  pattern=
  for ((i = 0; i < ${#test_file}; i++)); do
    char=${test_file:i:1}
    case $char in
      [a-zA-Z0-9_/]) pattern+=$char ;;
      *) pattern+="\\$char" ;;
    esac
  done
  targets=$("$bazel" query "kind('_opentofu_contract_test rule', attr(test_file, '^${pattern}$', //${package}:*))" --output=label)
  if [[ -z $targets ]]; then
    printf 'No opentofu_module_tests target runs %s\n' "$file" >&2
    exit 1
  fi
done < <(find infra -type f -name '*.tftest.hcl' -print0)

for package in "${!file_counts[@]}"; do
  (( file_counts[$package] > 1 )) || continue
  targets=$("$bazel" query "kind('_opentofu_contract_test rule', attr(all_files, 1, //${package}:*))" --output=label)
  if [[ -z $targets ]]; then
    printf 'No opentofu_module_tests target runs all %s test files in one invocation\n' "$package" >&2
    exit 1
  fi
done
