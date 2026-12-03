#!/usr/bin/env bash
# Check the injected remote action environment against the shipped rootfs.
set -euo pipefail

: "${GANG_BAZELRC:?GANG_BAZELRC must be set by the Nix devShell}"
: "${GANG_E2E_ACTION_ROOTFS:?GANG_E2E_ACTION_ROOTFS must be set by the Nix devShell}"
: "${GANG_E2E_BWRAP:?GANG_E2E_BWRAP must be set by the Nix devShell}"
BAZEL=${BAZEL:-bazel}

scratch=$(mktemp -d /tmp/gang-action-shell.XXXXXX)
workspace=$(pwd -P)
startup=(--nosystem_rc --noworkspace_rc --nohome_rc --bazelrc="$scratch/workspace.bazelrc" --bazelrc="$GANG_BAZELRC")
cleanup() {
  local status=$?
  for base in "$scratch/bazel-output" "$scratch/other-output"; do
    if [[ -d $base ]] && ! "$BAZEL" "${startup[@]}" --output_base="$base" shutdown; then
      echo "failed to shut down the action-shell Bazel server: $base" >&2
      if (( status == 0 )); then status=1; fi
    fi
  done
  if ! rm -rf "$scratch"; then
    echo 'failed to remove action-shell temporary directory' >&2
    if (( status == 0 )); then status=1; fi
  fi
  exit "$status"
}
trap cleanup EXIT
grep -Fvx 'try-import %workspace%/.bazelrc.local' "$(dirname "${BASH_SOURCE[0]}")/../.bazelrc" >"$scratch/workspace.bazelrc"

query_args=(--remote_executor= --remote_cache=)
if [[ -n ${BAZEL_REPOSITORY_CACHE:-} ]]; then
  query_args+=(--repository_cache="$BAZEL_REPOSITORY_CACHE")
fi
client_path_actions() {
  jq -ec --arg workspace "$workspace" --arg scratch "$scratch" --arg home "$HOME" '
    if (.actions | length) == 0 then error("empty action graph") else
      [.actions[] | select(any(
        (.arguments[]?, .environmentVariables[]?.value, .paramFiles[]?.arguments[]?,
         .fileContents?, .templateContent?, .substitutions[]?.value) | strings;
        contains($workspace) or contains($scratch) or contains($home) or contains("/nix/store/"))) |
       .mnemonic] | unique
    end
  ' "$1"
}
for config in gang gang_x86_64; do
  cpu=aarch64
  if [[ $config == gang_x86_64 ]]; then cpu=k8; fi
  "$BAZEL" "${startup[@]}" --output_base="$scratch/bazel-output" \
    aquery 'mnemonic(".*", deps(//...))' --config="$config" "${query_args[@]}" \
    --repo_contents_cache="$scratch/bazel-output/repos" \
    --output=jsonproto --include_artifacts=false --include_param_files \
    --include_file_write_contents >"$scratch/graph.json"
  offenders=$(client_path_actions "$scratch/graph.json")
  if [[ $offenders != '[]' ]]; then
    echo "$config actions contain client filesystem paths: $offenders" >&2
    exit 1
  fi
  if ! jq -e '
    [.targets[] | select(.label | endswith("//:copy_validator")) | .id] as $targets |
    any(.actions[]; .mnemonic == "CopyFile" and (.targetId as $id | $targets | index($id)) != null and
      all(.executionInfo[]?; .key != "local" and .key != "no-remote" and .key != "no-remote-exec"))
  ' "$scratch/graph.json" >/dev/null; then
    echo "$config TypeScript validator copy must support remote execution" >&2
    exit 1
  fi
  if ! jq -e --arg output "$cpu-fastbuild" '
    . as $graph |
    [.targets[] | select(.label == "//ui:dist" or .label == "//crates/gang-ui:assets") | .id] as $targets |
    [.actions[] | select(.mnemonic == "JsRunBinary" or .mnemonic == "Genrule") |
     select(.targetId as $id | $targets | index($id))] as $shell |
    if any($shell[]; .mnemonic == "JsRunBinary") and any($shell[]; .mnemonic == "Genrule") and
      all($shell[]; . as $action |
      any($graph.configuration[];
        .id == $action.configurationId and (.mnemonic | test("^" + $output + "($|-)"))) and
      any(.arguments[]?; contains("bazel-out/" + $output + "-exec")) and
      ([.environmentVariables[]? | select(.key == "PATH") | .value] == ["/bin:/usr/bin"]) and
      (.mnemonic != "Genrule" or .arguments[0] == "/bin/bash")) then
      {actions: $shell}
    else
      false
    end
  ' "$scratch/graph.json" >"$scratch/actions.json"; then
    echo "$config dashboard build must use Linux $cpu fastbuild tools and the worker shell environment" >&2
    exit 1
  fi
done

js_path=$(jq -r '[.actions[] | select(.mnemonic == "JsRunBinary")][0].environmentVariables[] | select(.key == "PATH") | .value' "$scratch/actions.json")
genrule_shell=$(jq -r '[.actions[] | select(.mnemonic == "Genrule")][0].arguments[0]' "$scratch/actions.json")

case $(uname -m) in
  aarch64) config=gang ;;
  x86_64) config=gang_x86_64 ;;
  *) echo 'execution digest comparison requires a native Linux Gang execution architecture' >&2; exit 1 ;;
esac
mkdir "$scratch/other-workspace"
git archive HEAD | tar -xf - -C "$scratch/other-workspace"
(
  cd "$scratch/other-workspace"
  mkdir client_path_probe
  cat >client_path_probe/probe.bzl <<'STARLARK'
def _script_impl(ctx):
    output = ctx.actions.declare_file("probe.sh")
    ctx.actions.write(output, ctx.attr.content, is_executable = True)
    return [DefaultInfo(files = depset([output]))]

script = rule(implementation = _script_impl, attrs = {"content": attr.string()})
STARLARK
  printf 'load(":probe.bzl", "script")\nscript(name = "probe", content = %s)\n' \
    "$(jq -cn --arg home "$HOME" '"#!/bin/sh\nexec " + $home + "/tool\n"')" >client_path_probe/BUILD.bazel
  "$BAZEL" "${startup[@]}" --output_base="$scratch/other-output" \
    aquery //client_path_probe:probe --config="$config" "${query_args[@]}" \
    --repo_contents_cache="$scratch/other-output/repos" \
    --output=jsonproto --include_file_write_contents >"$scratch/probe.json"
)
if [[ $(client_path_actions "$scratch/probe.json") != '["FileWrite"]' ]]; then
  echo 'client-path audit missed the home directory written into a generated script' >&2
  exit 1
fi
compare_digests() (
  local_workspace=$1
  base=$2
  log=$3
  cd "$local_workspace"
  "$BAZEL" "${startup[@]}" --output_base="$base" test --config="$config" "${query_args[@]}" \
    --repo_contents_cache="$base/repos" \
    --spawn_strategy=sandboxed --strategy=TestRunner=sandboxed --jobs=2 --local_resources=cpu=2 \
    --disk_cache="$scratch/disk" --execution_log_json_file="$log" \
    //infra/scripts:import-image_test //bazel/opentofu:tofu_binary
  jq -e -s '
    map(select(.remotable and .cacheable)) |
    if any(.[]; (.digest.hash | type) != "string") or
       (any(.[]; .mnemonic == "TestRunner") | not) or
       (any(.[]; .mnemonic == "OpenTofuCompile") | not) then
      error("missing expected action-cache digests")
    else
      map([.targetLabel, .mnemonic, (.listedOutputs // []), .digest.hash, .digest.sizeBytes]) | sort
    end
  ' "$log" >"$log.keys"
)
compare_digests "$workspace" "$scratch/bazel-output" "$scratch/original.json"
compare_digests "$scratch/other-workspace" "$scratch/other-output" "$scratch/other.json"
diff -u "$scratch/original.json.keys" "$scratch/other.json.keys"
sha256sum "$scratch/original.json.keys" "$scratch/other.json.keys"

root=$(realpath "$GANG_E2E_ACTION_ROOTFS/root")
find "$root" -mindepth 1 -maxdepth 1 -print0 >"$scratch/roots"
LC_ALL=C sort -z "$scratch/roots" >"$scratch/sorted-roots"
args=(--unshare-all --unshare-user --uid 1000 --gid 1000 --die-with-parent --new-session --clearenv)
while IFS= read -r -d '' source; do
  destination="/${source##*/}"
  case "$destination" in
    /proc|/dev|/tmp|/gang-reset)
      printf 'reserved rootfs entry: %s\n' "$source" >&2
      exit 1
      ;;
  esac
  if [[ -L $source ]]; then
    target=$(readlink "$source")
    case "/$target/" in
      //*|*/../*)
        printf 'invalid rootfs symlink: %s -> %s\n' "$source" "$target" >&2
        exit 1
        ;;
    esac
    args+=(--symlink "$target" "$destination")
  elif [[ -d $source ]]; then
    args+=(--ro-bind "$source" "$destination")
  else
    printf 'unsupported rootfs entry: %s\n' "$source" >&2
    exit 1
  fi
done <"$scratch/sorted-roots"

printf '#!/usr/bin/env bash\nprintf shebang-ok\n' >"$scratch/script"
chmod +x "$scratch/script"
args+=(--proc /proc --dev /dev --tmpfs /tmp --ro-bind "$scratch/script" /script
  --setenv PATH "$js_path" --remount-ro / --)

# An external bwrap is required to exercise the product's actual rootfs; Nix pins it.
check_output() {
  local expected=$1
  shift
  printf '%s' "$expected" >"$scratch/expected"
  if ! "$GANG_E2E_BWRAP" "${args[@]}" "$@" >"$scratch/output"; then
    printf 'rootfs command failed: %s\n' "$*" >&2
    return 1
  fi
  if ! cmp -s "$scratch/expected" "$scratch/output"; then
    printf 'unexpected output from rootfs command: %s (expected %s)\n' "$*" "$expected" >&2
    return 1
  fi
}
check_output shebang-ok /script
check_output env-bash-ok /usr/bin/env bash -c 'printf env-bash-ok'
check_output genrule-ok "$genrule_shell" -c 'printf genrule-ok'
printf 'Action shell regression passed\n'
