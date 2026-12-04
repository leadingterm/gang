#!/usr/bin/env bash
# Execute the real PR preflight against the selected synthetic merge tree.
set -euo pipefail
cd "$(dirname "$0")/.."
if (( $# != 3 )); then
  echo 'Usage: tools/ci-pr.sh BASE HEAD portable|binary|checks-{1,2,3,4,fixtures}' >&2
  exit 2
fi
phase=$3
case $phase in
  portable)
    tools/lint.sh --portable
    exec bash tools/check-ci-cache.sh
    ;;
  binary | checks-[1-4] | checks-fixtures) ;;
  *) echo "Invalid PR preflight phase: $phase" >&2; exit 2 ;;
esac

scratch=$(mktemp -d "${TMPDIR:-/tmp}/gang-ci-pr.XXXXXXXX")
trap 'rm -rf "$scratch"' EXIT

python3 tools/ci_pr_targets.py "$1" "$2" > "$scratch/manifest.json"
# Parse data, never shell code; validate the entire manifest before invoking Bazel.
python3 - "$scratch/manifest.json" "$scratch/lint" "$scratch/unit" "$scratch/build" <<'PY'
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
if not isinstance(manifest, dict) or set(manifest) != {"lint", "unit", "build_binary"}:
    raise ValueError("manifest must contain lint, unit and build_binary")
if not isinstance(manifest["build_binary"], bool) or (manifest["unit"] and not manifest["build_binary"]):
    raise ValueError("invalid build_binary")
Path(sys.argv[4]).write_text("1" if manifest["build_binary"] else "0", encoding="utf-8")
label_pattern = re.compile(r"(?:@@?[A-Za-z0-9._+~-]+)?//([A-Za-z0-9._+/-]*):([A-Za-z0-9._+@=-]+(?:/[A-Za-z0-9._+@=-]+)*)")
for key in ("lint", "unit"):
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
  if [[ $(<"$scratch/build") == 1 ]]; then
    "$bazel" build //:gang
  fi
  exit 0
fi
if [[ $phase == checks-fixtures ]]; then
  LC_ALL=C sort -u "$scratch/lint" "$scratch/unit" > "$scratch/shard"
else
  tools/ci-targets.sh "${phase#checks-}" 4 < <(cat "$scratch/lint" "$scratch/unit") > "$scratch/shard"
fi
while IFS= read -r label; do
  case $label in
    //bazel/opentofu/runner:* | //crates/gang-e2e:*) [[ $phase == checks-fixtures ]] || continue ;;
    *) [[ $phase != checks-fixtures ]] || continue ;;
  esac
  printf '%s\n' "$label"
done < "$scratch/shard" > "$scratch/targets"
if [[ -s $scratch/targets ]]; then
  "$bazel" test --skip_incompatible_explicit_targets --target_pattern_file="$scratch/targets"
else
  printf 'No selected tests for %s.\n' "$phase"
fi
