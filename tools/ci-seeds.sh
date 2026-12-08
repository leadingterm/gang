#!/usr/bin/env bash
set -euo pipefail
. "$(dirname "$0")/devshell.sh"

cd "$(dirname "$0")/.."
cache=tools/ci-cache.sh
aws_ec2=(@rust_crates//:aws-sdk-ec2)
aws_storage=(@rust_crates//:aws-sdk-s3 @rust_crates//:aws-sdk-kms)
seed_root="$RUNNER_TEMP/preflight-seeds"

case ${1-} in
  build)
    (( $# == 2 )) || exit 2
    mkdir -p "$seed_root"
    case $2 in
      aws-common)
        roots="labels(actual, set(${aws_ec2[*]} ${aws_storage[*]}))"
        bazel query --consistent_labels "labels(deps, $roots) except $roots" > "$seed_root/aws-targets"
        test -s "$seed_root/aws-targets"
        targets=(--target_pattern_file="$seed_root/aws-targets")
        ;;
      aws-ec2) targets=("${aws_ec2[@]}") ;;
      aws-storage) targets=("${aws_storage[@]}") ;;
      tofu) targets=(//bazel/opentofu:tofu) ;;
      *) exit 2 ;;
    esac
    timeout --signal=INT --kill-after=30s 23m bazel build "${targets[@]}"
    bazel shutdown
    staging="$seed_root/export"
    restored=
    if [[ -f $seed_root/restored ]]; then restored=$seed_root/restored; fi
    "$cache" export "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" 0 "$staging" \
      "$seed_root/used" "$restored"
    disk_entries=$(find "$staging/disk" -type f -printf '.' | wc -c)
    "$cache" limit "$staging" 1000000000 "$RUNNER_TEMP/preflight-dependencies.tar.zst"
    if [[ $(find "$staging/disk" -type f -printf '.' | wc -c) != "$disk_entries" ]]; then
      echo '::error::Dependency seed cannot fit its archive cap without evicting action results' >&2
      exit 1
    fi
    ;;
  restore)
    (( $# >= 2 )) || exit 2
    shift
    sources=()
    for seed in "$@"; do
      artifact="$seed_root/preflight-dependencies-$seed-$GITHUB_RUN_ATTEMPT"
      mkdir "$artifact/unpacked"
      tar --zstd --extract --no-same-owner --no-same-permissions -C "$artifact/unpacked" -f "$artifact/preflight-dependencies.tar.zst"
      sources+=("$artifact/unpacked")
    done
    snapshot=${sources[0]}
    if (( ${#sources[@]} > 1 )); then
      snapshot=$BAZEL_CACHE_SNAPSHOT
      "$cache" overlay "$snapshot" "${sources[@]}"
      printf 'Seed overlay: %s archives, no conflicting entries\n' "${#sources[@]}"
    fi
    "$cache" manifest "$snapshot/disk" "$snapshot/repository" > "$seed_root/restored"
    "$cache" counts "$seed_root/restored"
    mv -T "$snapshot/disk" "$BAZEL_DISK_CACHE"
    if [[ -d $snapshot/repository ]]; then mv -T "$snapshot/repository" "$BAZEL_REPOSITORY_CACHE"; fi
    ;;
  verify)
    (( $# == 2 )) || exit 2
    targets=()
    for label in "${aws_ec2[@]}" "${aws_storage[@]}"; do
      crate=${label##*:}
      targets+=("${crate//-/_}")
    done
    install_base=$(bazel info install_base)
    nix shell --inputs-from . nixpkgs#jdk21_headless -c java -cp "$install_base/A-server.jar" \
      tools/CacheDigests.java "$2" "${targets[@]}" | tee "$seed_root/binary-digests"
    awk -F '\t' '$4 != "true" { print "::error::Seeded Rust action missed: " $1; failed=1 } END { exit failed }' "$seed_root/binary-digests"
    ;;
  pack-workspace)
    (( $# == 2 )) || exit 2
    case $2 in x86|arm) ;; *) exit 2 ;; esac
    bazel shutdown
    # A cold build links binaries, so an empty Zig cache means the sandboxes never shared it and every link rebuilt Zig's runtime.
    if [[ -z $(find "$ZIG_CACHE_DIR" -type f -print -quit) ]]; then
      echo "::error::Zig runtime cache $ZIG_CACHE_DIR is empty after a cold build: sandboxed links are not sharing it" >&2
      exit 1
    fi
    staging="$RUNNER_TEMP/workspace-working-set"
    "$cache" export "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" 0 "$staging"
    limit=$(yq -er '.jobs.promote.strategy.matrix.include[] | select(."cache-set" == "'"$2"'") | ."snapshot-budget"' .github/workflows/cache-promotion.yml)
    "$cache" limit "$staging" "$limit" "$RUNNER_TEMP/workspace-working-set.tar.zst"
    ;;
  install-workspace)
    (( $# <= 2 )) || exit 2
    snapshot="$RUNNER_TEMP/seeds/workspace/files"
    mkdir "$snapshot"
    tar --zstd --extract --no-same-owner --no-same-permissions -C "$snapshot" -f "$RUNNER_TEMP/seeds/workspace/workspace-working-set.tar.zst"
    if (( $# == 2 )); then
      [[ $2 == tofu ]] || exit 2
      tofu="$RUNNER_TEMP/seeds/tofu/files"
      mkdir "$tofu"
      tar --zstd --extract --no-same-owner --no-same-permissions -C "$tofu" -f "$RUNNER_TEMP/seeds/tofu/preflight-dependencies.tar.zst"
      "$cache" merge "$BAZEL_CACHE_SNAPSHOT" "$snapshot" "$tofu"
      snapshot=$BAZEL_CACHE_SNAPSHOT
    fi
    "$cache" manifest "$snapshot/disk" "$snapshot/repository" > "$RUNNER_TEMP/seed-manifest"
    printf 'Workspace seed entries: '
    "$cache" counts "$RUNNER_TEMP/seed-manifest"
    mv -T "$snapshot/disk" "$BAZEL_DISK_CACHE"
    if [[ -d $snapshot/repository ]]; then mv -T "$snapshot/repository" "$BAZEL_REPOSITORY_CACHE"; fi
    ;;
  *) echo 'usage: ci-seeds.sh {build SEED|restore SEED...|verify EXECUTION_LOG|pack-workspace x86|arm|install-workspace [tofu]}' >&2; exit 2 ;;
esac
