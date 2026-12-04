#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
BAZEL=${BAZEL:-bazel}
scratch=$(mktemp -d "${RUNNER_TEMP:-/tmp}/gang-cache-reuse.XXXXXXXX")
startup=(--install_base="$scratch/install")
base=
cleanup() {
  local status=$?
  if [[ -n $base ]] && ! "$BAZEL" "${startup[@]}" --output_base="$base" shutdown; then
    status=1
  fi
  rm -rf -- "$scratch"
  exit "$status"
}
trap cleanup EXIT

count() {
  if [[ -d $1 ]]; then
    find "$1" -type f -path "$2" -printf '.\n' | wc -l
  else
    echo 0
  fi
}
printf 'Restored cache: AC=%d CAS=%d repository archives=%d\n' \
  "$(count "$BAZEL_DISK_CACHE" '*/ac/*')" \
  "$(count "$BAZEL_DISK_CACHE" '*/cas/*')" \
  "$(count "$BAZEL_REPOSITORY_CACHE" '*/sha256/*/file')"

for slot in first second; do
  base="$scratch/$slot"
  log="$scratch/$slot.exec.zst"
  "$BAZEL" "${startup[@]}" --output_base="$base" build --config=ci --config=local \
    --repo_contents_cache="$base/repos" \
    --execution_log_compact_file="$log" @rust_crates//:aws-sdk-s3
  "$BAZEL" "${startup[@]}" --output_base="$base" shutdown
  base=
  nix shell --inputs-from . nixpkgs#jdk21_headless -c java -cp "$scratch/install/A-server.jar" \
    tools/CacheDigests.java "$log" >"$scratch/$slot.result"
  printf 'aws_sdk_s3 %s (digest, size, hit): ' "$slot"
  cat "$scratch/$slot.result"
done

read -r hash size _ <"$scratch/first.result"
[[ $(cat "$scratch/second.result") == "$hash"$'\t'"$size"$'\ttrue' ]]
