# shellcheck shell=bash
# Sourced first by every script that runs `bazel`: the pinned Bazel and the `local` config that
# setup-bazel's rc names exist only in the devShell, so the script enters it instead of trusting its
# caller to have. A caller that names its own bazel (`BAZEL`, as the selftests do) needs no devShell.
if [[ -z ${IN_NIX_SHELL-} && -z ${BAZEL-} ]]; then
  exec nix develop -c "$0" "$@"
fi
