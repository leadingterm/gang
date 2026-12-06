#!/usr/bin/env bash
# The OpenTofu that Bazel and the deploy shell build has one patch list. This fails when a patch file
# is unlisted, a listed patch is missing, or MODULE.bazel or flake.nix names a patch of its own, and
# it proves that each of those failures is caught.
set -euo pipefail

check() {
  local dir=$1 module=$2 flake=$3 name file consumer listed
  listed=$(grep -c . "$dir/series" || true)
  (( listed > 0 )) || { echo "patch series is empty" >&2; return 1; }
  [[ -z $(sort "$dir/series" | uniq -d) ]] || { echo "a patch is listed twice" >&2; return 1; }
  while IFS= read -r name; do
    [[ -z $name ]] && continue
    [[ $name == *.patch && $name != */* && -f $dir/$name ]] || { echo "listed patch is missing: $name" >&2; return 1; }
  done <"$dir/series"
  for file in "$dir"/*.patch; do
    grep -qxF "${file##*/}" "$dir/series" || { echo "patch is not listed in the series: ${file##*/}" >&2; return 1; }
  done
  while IFS= read -r name; do
    [[ -z $name ]] && continue
    [[ $name =~ ^Test[A-Za-z0-9_]+$ ]] || { echo "invalid regression name: $name" >&2; return 1; }
  done <"$dir/regressions"
  [[ -s $dir/regressions ]] || { echo "no regression tests are listed" >&2; return 1; }
  for consumer in "$module" "$flake"; do
    if grep -qiE 'opentofu[^"]*\.patch' "$consumer"; then
      echo "$consumer names a patch instead of reading patches/opentofu/series" >&2
      return 1
    fi
    grep -q 'patches/opentofu/series' "$consumer" || { echo "$consumer does not read patches/opentofu/series" >&2; return 1; }
  done
}

check "$PATCH_DIR" "$MODULE_BAZEL" "$FLAKE_NIX"

expect_failure() {
  local description=$1
  shift
  if "$@" 2>/dev/null; then
    echo "the guard accepted: $description" >&2
    exit 1
  fi
}

scratch=$(mktemp -d "${TEST_TMPDIR:-/tmp}/opentofu-patches.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
fresh() {
  rm -rf "$scratch/case"
  mkdir -p "$scratch/case/patches"
  cp -R "$PATCH_DIR" "$scratch/case/patches/opentofu"
  cp "$MODULE_BAZEL" "$scratch/case/MODULE.bazel"
  cp "$FLAKE_NIX" "$scratch/case/flake.nix"
  chmod -R u+w "$scratch/case"
}
guard() { check "$scratch/case/patches/opentofu" "$scratch/case/MODULE.bazel" "$scratch/case/flake.nix"; }

fresh
guard
fresh; : >"$scratch/case/patches/opentofu/extra.patch"
expect_failure 'a patch file the series does not list' guard
fresh; echo 'ghost.patch' >>"$scratch/case/patches/opentofu/series"
expect_failure 'a listed patch that does not exist' guard
fresh; echo 'forget-references.patch' >>"$scratch/case/patches/opentofu/series"
expect_failure 'a patch listed twice' guard
fresh; echo 'patches = ["//:patches/opentofu/forget-references.patch"]' >>"$scratch/case/MODULE.bazel"
expect_failure 'MODULE.bazel naming a patch' guard
fresh; echo 'patches = [./patches/opentofu/extra.patch];' >>"$scratch/case/flake.nix"
expect_failure 'flake.nix naming a patch' guard
fresh; sed -i.bak 's|patches/opentofu/series|patches/other|' "$scratch/case/flake.nix"
expect_failure 'flake.nix not reading the series' guard
fresh; : >"$scratch/case/patches/opentofu/regressions"
expect_failure 'an empty regression list' guard
echo "OpenTofu patch series: one list for Bazel and Nix, and the guard rejects every divergence"
