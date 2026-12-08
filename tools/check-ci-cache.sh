#!/usr/bin/env bash
set -euo pipefail

. "$(dirname "$0")/devshell.sh"
cd "$(dirname "$0")/.."
BAZEL=${BAZEL:-bazel}
scratch=$(mktemp -d "${RUNNER_TEMP:-/tmp}/gang-cache-reuse.XXXXXXXX")
startup=(--install_base="$scratch/install")
base=
cleanup() {
  local status=$?
  if [[ -n $base ]] && ! "$BAZEL" "${startup[@]}" --output_base="$base" shutdown; then
    exit "$((status == 0 ? 1 : status))"
  fi
  if ! find "$scratch" -type d ! -perm -u+w -exec chmod u+w -- {} + || ! rm -rf -- "$scratch"; then
    exit "$((status == 0 ? 1 : status))"
  fi
  exit "$status"
}
trap cleanup EXIT

for slot in first second; do
  base="$scratch/$slot"
  log="$scratch/$slot.exec.zst"
  "$BAZEL" "${startup[@]}" --output_base="$base" build --config=ci --config=local \
    --repo_contents_cache="$base/repos" \
    --execution_log_compact_file="$log" @rust_crates//:aws-sdk-s3
  "$BAZEL" "${startup[@]}" --output_base="$base" shutdown
  base=
  nix shell --inputs-from . nixpkgs#jdk21_headless -c java -cp "$scratch/install/A-server.jar" \
    tools/CacheDigests.java "$log" aws_sdk_s3 >"$scratch/$slot.result"
  printf 'aws_sdk_s3 %s (label, digest, size, hit): ' "$slot"
  cat "$scratch/$slot.result"
done

IFS=$'\t' read -r label hash size _ <"$scratch/first.result"
[[ $(cat "$scratch/second.result") == "$label"$'\t'"$hash"$'\t'"$size"$'\ttrue' ]]
