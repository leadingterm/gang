#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
mkdir -p "$scratch/bin"
export PATH="$scratch/bin:$PATH" GITHUB_RUN_ATTEMPT=2
# The fake bazel on PATH stands in for the devShell's, so tools/devshell.sh must not enter one.
export IN_NIX_SHELL=selftest
export RUNNER_TEMP="$scratch/runner" BAZEL_DISK_CACHE="$scratch/disk"
export BAZEL_REPOSITORY_CACHE="$scratch/repository" BAZEL_CACHE_SNAPSHOT="$scratch/snapshot"
export COMMON_KEY SDK_KEY
printf -v COMMON_KEY '%064x' 1
printf -v SDK_KEY '%064x' 2

cat > "$scratch/bin/bazel" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
case $1 in
  query) printf '//test:aws_dependency\n' ;;
  build)
    mkdir -p "$BAZEL_DISK_CACHE/ac/00"
    if [[ $2 == --target_pattern_file=* ]]; then
      grep -qxF '//test:aws_dependency' "${2#*=}"
      printf 'shared action\n' > "$BAZEL_DISK_CACHE/ac/00/$COMMON_KEY"
    else
      [[ $2 == @rust_crates//:aws-sdk-ec2 ]]
      grep -qxF 'shared action' "$BAZEL_DISK_CACHE/ac/00/$COMMON_KEY"
      printf 'sdk action\n' > "$BAZEL_DISK_CACHE/ac/00/$SDK_KEY"
    fi
    ;;
  shutdown) ;;
  *) exit 2 ;;
esac
SH
chmod +x "$scratch/bin/bazel"
mkdir -p "$RUNNER_TEMP"
seed_root="$RUNNER_TEMP/preflight-seeds"
seed="$seed_root/preflight-dependencies-aws-common-$GITHUB_RUN_ATTEMPT"
"$script_dir/ci-seeds.sh" build aws-common
mkdir "$seed"
mv "$RUNNER_TEMP/preflight-dependencies.tar.zst" "$seed/"
rm -r "$BAZEL_DISK_CACHE" "$seed_root/export"
"$script_dir/ci-seeds.sh" restore aws-common
"$script_dir/ci-seeds.sh" build aws-ec2
tar --zstd -tf "$RUNNER_TEMP/preflight-dependencies.tar.zst" > "$scratch/delta"
grep -qxF "./disk/ac/00/$SDK_KEY" "$scratch/delta"
if grep -qxF "./disk/ac/00/$COMMON_KEY" "$scratch/delta"; then
  echo 'SDK seed republished a shared action' >&2
  exit 1
fi
export ZIG_CACHE_DIR="$scratch/zig-cache"
mkdir -p "$ZIG_CACHE_DIR"
if "$script_dir/ci-seeds.sh" pack-workspace x86 2>"$scratch/empty-zig-cache.err"; then
  echo 'pack-workspace accepted an empty Zig cache' >&2
  exit 1
fi
grep -qF 'sandboxed links are not sharing it' "$scratch/empty-zig-cache.err"
printf 'runtime\n' > "$ZIG_CACHE_DIR/o"
"$script_dir/ci-seeds.sh" pack-workspace x86
mkdir -p "$RUNNER_TEMP/seeds/workspace"
mv "$RUNNER_TEMP/workspace-working-set.tar.zst" "$RUNNER_TEMP/seeds/workspace/"
rm -r "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE"
"$script_dir/ci-seeds.sh" install-workspace
grep -qxF 'shared action' "$BAZEL_DISK_CACHE/ac/00/$COMMON_KEY"
grep -qxF 'sdk action' "$BAZEL_DISK_CACHE/ac/00/$SDK_KEY"
