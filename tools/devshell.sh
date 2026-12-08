# shellcheck shell=bash
# Sourced first by every script that runs `bazel`: the pinned Bazel and the `local` config that
# setup-bazel's rc names exist only in the devShell, so the script enters it instead of trusting its
# caller to have. A caller that names its own bazel (`BAZEL`, as the selftests do) needs no devShell.
if [[ -z ${IN_NIX_SHELL-} && -z ${BAZEL-} ]]; then
  _devshell_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
  _devshell_source=${BASH_SOURCE[1]-$0}
  _devshell_script=$(cd -- "$(dirname -- "$_devshell_source")" && pwd -P)/${_devshell_source##*/}
  exec nix develop "$_devshell_root" -c bash "$_devshell_script" "$@"
fi
