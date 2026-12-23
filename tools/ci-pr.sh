#!/usr/bin/env bash
# Execute the real PR preflight against the selected synthetic merge tree.
set -euo pipefail
. "$(dirname "$0")/devshell.sh"
cd "$(dirname "$0")/.."
if (( $# != 3 )); then
  echo 'Usage: tools/ci-pr.sh BASE HEAD portable|darwin|binary|e2e-bundle|checks-{1,2,3,4,5}|checks-fixtures-{1,2}' >&2
  exit 2
fi
phase=$3
case $phase in
  portable)
    tools/lint.sh --portable
    exec bash tools/check-ci-cache.sh
    ;;
  darwin)
    # Compiles the macOS-only cfg code that no Linux build reaches, as the queue's darwin-check job does.
    exec nix run .#darwin-check
    ;;
  e2e-bundle)
    # The harness bundle that the e2e scenarios of .github/workflows/e2e.yml run on; the binary phase decided that they run.
    exec "${BAZEL:-bazel}" build //crates/gang-e2e:bundle
    ;;
  binary | checks-[1-5] | checks-fixtures-[12]) ;;
  *) echo "Invalid PR preflight phase: $phase" >&2; exit 2 ;;
esac

scratch=$(mktemp -d "${TMPDIR:-/tmp}/gang-ci-pr.XXXXXXXX")
trap 'rm -rf "$scratch"' EXIT

python3 tools/ci_pr_targets.py "$1" "$2" > "$scratch/manifest.json"
# Parse data, never shell code; validate the entire manifest before invoking Bazel.
python3 - "$scratch/manifest.json" "$scratch/lint" "$scratch/tests" "$scratch/build" "$scratch/e2e" "$scratch/e2e-reason" "$scratch/vfs-vm" "$scratch/vfs-vm-reason" <<'PY'
import json
import re
import sys
from pathlib import Path


def object_without_duplicates(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate key: {key}")
        result[key] = value
    return result


with open(sys.argv[1], encoding="utf-8") as stream:
    manifest = json.load(stream, object_pairs_hook=object_without_duplicates)
if not isinstance(manifest, dict) or set(manifest) != {"lint", "tests", "build_binary", "e2e", "e2e_reason", "vfs_vm", "vfs_vm_reason"}:
    raise ValueError("manifest must contain lint, tests, build_binary, e2e, e2e_reason, vfs_vm and vfs_vm_reason")
if not isinstance(manifest["build_binary"], bool):
    raise ValueError("invalid build_binary")
Path(sys.argv[4]).write_text("1" if manifest["build_binary"] else "0", encoding="utf-8")
for gate, decision, reason_file in (("e2e", 5, 6), ("vfs_vm", 7, 8)):
    if not isinstance(manifest[gate], bool):
        raise ValueError(f"invalid {gate}")
    reason = manifest[f"{gate}_reason"]
    if not isinstance(reason, str) or not re.fullmatch(r"[A-Za-z0-9 :/.,_-]{1,200}", reason):
        raise ValueError(f"invalid {gate}_reason")
    Path(sys.argv[decision]).write_text("true" if manifest[gate] else "false", encoding="utf-8")
    Path(sys.argv[reason_file]).write_text(reason, encoding="utf-8")
label_pattern = re.compile(r"(?:@@?[A-Za-z0-9._+~-]+)?//([A-Za-z0-9._+/-]*):([A-Za-z0-9._+@=-]+(?:/[A-Za-z0-9._+@=-]+)*)")
for key in ("lint", "tests"):
    labels = manifest[key]
    if not isinstance(labels, list) or (key == "lint" and not labels):
        raise ValueError(f"invalid {key} list")
    for label in labels:
        match = label_pattern.fullmatch(label) if isinstance(label, str) else None
        if not match or any(part in ("", ".", "..") for part in match.group(1).split("/") if match.group(1)) or any(part in (".", "..") for part in match.group(2).split("/")):
            raise ValueError(f"invalid {key} label")
    Path(sys.argv[2 if key == "lint" else 3]).write_text(
        "".join(label + "\n" for label in labels), encoding="utf-8"
    )
PY

bazel=${BAZEL:-bazel}
if [[ $phase == binary ]]; then
  # The e2e scenarios and the VFS VM test are separate jobs: say here whether each runs and why, so a skip is never silent.
  for gate in e2e:E2E\ scenarios:e2e vfs-vm:VFS\ VM\ test:vfs_vm; do
    IFS=: read -r file title output <<<"$gate"
    run=$(<"$scratch/$file")
    reason=$(<"$scratch/$file-reason")
    printf '%s=%s\n' "$output" "$run" >> "${GITHUB_OUTPUT:-/dev/null}"
    if [[ $run == true ]]; then
      printf '%s: run (%s).\n' "$title" "$reason" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
    else
      printf '%s: skipped (%s). The merge queue still runs it.\n' "$title" "$reason" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
    fi
  done
  if [[ $(<"$scratch/build") == 1 ]]; then
    log_args=()
    if [[ -n ${GANG_CI_EXECUTION_LOG:-} ]]; then log_args+=(--execution_log_compact_file="$GANG_CI_EXECUTION_LOG"); fi
    "$bazel" build "${log_args[@]}" //:gang
  fi
  exit 0
fi
LC_ALL=C sort -u "$scratch/lint" "$scratch/tests" > "$scratch/selected"
selection="$scratch/selected"
# The OpenTofu toolchain seed is installed only in the fixtures phases, so these labels run nowhere else.
fixture_label() {
  case $1 in
    //bazel/opentofu/runner:* | //crates/gang-e2e:* | //infra/*) return 0 ;;
    *) return 1 ;;
  esac
}
: > "$scratch/targets"
if [[ $phase == checks-fixtures-[12] ]]; then
  while IFS= read -r label; do
    if fixture_label "$label"; then printf '%s\n' "$label"; fi
  done < "$selection" > "$scratch/fixtures"
  tools/ci-targets.sh "${phase#checks-fixtures-}" 2 < "$scratch/fixtures" > "$scratch/targets"
else
  if [[ $phase == checks-[1-4] ]]; then
    tools/ci-targets.sh "${phase#checks-}" 4 < "$selection" > "$scratch/shard"
    selection="$scratch/shard"
  fi
  while IFS= read -r label; do
    if fixture_label "$label"; then continue; fi
    case $label in
      # Move the costly compiles observed in run 47466836801 without reshuffling unrelated labels.
      //bazel/architecture:workspace_architecture_unit_test | \
      //crates/gang-cgroup:gang_cgroup_unit_test | \
      //crates/gang-client:fake_credential_helper_unit_test | \
      //crates/gang-deploy:gang_deploy_unit_test | \
      //crates/gang-embed:gang_embed_unit_test | \
      //crates/gang-engine:gang_engine_unit_test | \
      //crates/gang-macros:gang_macros_unit_test | \
      //crates/gang-os:gang_os_unit_test | \
      //crates/gang-protogen:gang_protogen_unit_test | \
      //crates/vfs-mount:vfs_mount_unit_test)
        [[ $phase == checks-5 ]] || continue ;;
      *) [[ $phase == checks-[1-4] ]] || continue ;;
    esac
    printf '%s\n' "$label"
  done < "$selection" > "$scratch/targets"
fi
if [[ -s $scratch/targets ]]; then
  "$bazel" test --skip_incompatible_explicit_targets --target_pattern_file="$scratch/targets"
else
  printf 'No selected tests for %s.\n' "$phase"
fi
