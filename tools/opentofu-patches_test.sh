#!/usr/bin/env bash
# patches/opentofu holds the one patch list of the OpenTofu that Bazel and the deploy shell build.
# This fails when a patch file is unlisted, a listed patch is missing or listed twice, or either list
# is malformed, and it proves that each of those failures is caught. Builtins only. Who may apply a
# patch is not checked here: `opentofu_source` has no patch attribute of its own, and flake.nix
# fails evaluation when the derivation applies anything the series does not name.
set -euo pipefail

# shellcheck source=tools/opentofu-regressions.sh
. "$REGRESSIONS_LIB"

# check_series SERIES_TEXT PATCH_FILE...: SERIES_TEXT is the series file, the rest are the *.patch
# files next to it.
check_series() {
  local text=$1 name file
  shift
  local present=" $* " listed=" "
  [[ $text == *$'\n' ]] || { echo "the series must end with a newline" >&2; return 1; }
  while IFS= read -r name; do
    [[ -n $name ]] || { echo "the series has a blank line" >&2; return 1; }
    [[ $name == *.patch && $name != */* ]] || { echo "invalid series entry: $name" >&2; return 1; }
    [[ $listed != *" $name "* ]] || { echo "a patch is listed twice: $name" >&2; return 1; }
    [[ $present == *" $name "* ]] || { echo "listed patch is missing: $name" >&2; return 1; }
    listed+="$name "
  done <<<"${text%$'\n'}"
  for file in "$@"; do
    [[ $listed == *" $file "* ]] || { echo "patch is not listed in the series: $file" >&2; return 1; }
  done
}

expect_failure() {
  local description=$1
  shift
  if "$@" 2>/dev/null; then
    echo "the guard accepted: $description" >&2
    exit 1
  fi
}

IFS= read -r -d '' series <"$PATCH_DIR/series" || true
files=()
for path in "$PATCH_DIR"/*.patch; do files+=("${path##*/}"); done
check_series "$series" "${files[@]}"
regressions_read "$PATCH_DIR/regressions"

expect_failure 'a patch file the series does not list' check_series "$series" "${files[@]}" extra.patch
expect_failure 'a listed patch that does not exist' check_series "${series}ghost.patch"$'\n' "${files[@]}"
expect_failure 'a patch listed twice' check_series "${series}${files[0]}"$'\n' "${files[@]}"
expect_failure 'a series without its last newline' check_series "${series%$'\n'}" "${files[@]}"
expect_failure 'a blank line in the series' check_series "${series}"$'\n' "${files[@]}"
expect_failure 'an empty series' check_series ""
expect_failure 'a series that is only a newline' check_series $'\n'
expect_failure 'a path in the series' check_series $'../forget-references.patch\n' "${files[@]}"
echo "OpenTofu patch series: one list for Bazel and Nix, and the guard rejects every divergence"
