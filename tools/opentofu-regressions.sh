#!/usr/bin/env bash
# The one owner of the OpenTofu regression list's grammar and of the verdict on a `go test -v` run.
# The Bazel regression test and the Nix check phase both source it. Builtins only, so no host tool
# can change a verdict.

# regressions_read FILE: fills REGRESSIONS with the Go test names (or name prefixes) in FILE, one per
# line. The file must end with a newline and hold no blank line, so every reader sees the same list.
regressions_read() {
  local file=$1 text name
  REGRESSIONS=()
  [[ -f $file ]] || { echo "regression list is missing: $file" >&2; return 1; }
  IFS= read -r -d '' text <"$file" || true
  [[ $text == *$'\n' ]] || { echo "regression list must end with a newline: $file" >&2; return 1; }
  # The here-string adds the newline that its last line lost to this strip.
  while IFS= read -r name; do
    [[ -n $name ]] || { echo "regression list has a blank line: $file" >&2; return 1; }
    [[ $name =~ ^Test[A-Za-z0-9_]*$ ]] || { echo "invalid regression name: $name" >&2; return 1; }
    REGRESSIONS+=("$name")
  done <<<"${text%$'\n'}"
}

# regressions_pattern: prints the `go test -run` pattern selecting REGRESSIONS.
regressions_pattern() {
  local IFS='|'
  printf '^(%s)' "${REGRESSIONS[*]}"
}

# regressions_verify RESULTS: succeeds only when every name in REGRESSIONS was seen passing in the
# `go test -v` output in RESULTS and nothing it selected was skipped or failed. A -run pattern that
# matches nothing passes, so the output, not the exit status, is the evidence.
regressions_verify() {
  local results=$1 line name passed=" "
  while IFS= read -r line || [[ -n $line ]]; do
    line=${line#"${line%%[![:space:]]*}"}
    for name in "${REGRESSIONS[@]}"; do
      case $line in
        "--- PASS: $name"*) passed+="$name " ;;
        "--- SKIP: $name"* | "--- FAIL: $name"*) echo "regression skipped or failed: $line" >&2; return 1 ;;
      esac
    done
  done <"$results"
  for name in "${REGRESSIONS[@]}"; do
    [[ $passed == *" $name "* ]] || { echo "regression did not pass: $name" >&2; return 1; }
  done
}
