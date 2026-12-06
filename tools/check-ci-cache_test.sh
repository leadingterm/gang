#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
scratch=$(mktemp -d)
trap 'chmod -R u+w -- "$scratch"; rm -rf -- "$scratch"' EXIT
export RUNNER_TEMP="$scratch/runner" BAZEL="$scratch/bin/bazel"
export SENTINEL="$scratch/immutable"
mkdir -p "$RUNNER_TEMP" "$scratch/bin"
touch "$SENTINEL"
chmod 444 "$SENTINEL"
cat > "$BAZEL" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
base=${2#--output_base=}
case $3 in
  build)
    mkdir -p "$base/execroot/read-only/nested"
    ln "$SENTINEL" "$base/execroot/read-only/nested/file"
    chmod 555 "$base/execroot/read-only" "$base/execroot/read-only/nested"
    if [[ ${FAIL_BUILD:-false} == true ]]; then exit 17; fi
    ;;
  shutdown) printf '%s\n' "$base" >> "$RUNNER_TEMP/stopped" ;;
  *) exit 2 ;;
esac
SH
cat > "$scratch/bin/nix" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
[[ ${!#} == aws_sdk_s3 ]]
case ${@: -2:1} in
  */first.exec.zst) printf '//:aws_sdk_s3\tdigest\t148\tfalse\n' ;;
  */second.exec.zst) printf '//:aws_sdk_s3\tdigest\t148\ttrue\n' ;;
  *) exit 2 ;;
esac
SH
chmod +x "$BAZEL" "$scratch/bin/nix"
export PATH="$scratch/bin:$PATH"

check_cleanup() {
  [[ -z $(find "$RUNNER_TEMP" -type d -name 'gang-cache-reuse.*' -print -quit) ]]
  [[ $(stat -c '%a' -- "$SENTINEL") == 444 ]]
}

bash "$script_dir/check-ci-cache.sh"
check_cleanup
[[ $(wc -l < "$RUNNER_TEMP/stopped") -eq 2 ]]

status=0
FAIL_BUILD=true bash "$script_dir/check-ci-cache.sh" || status=$?
[[ $status -eq 17 ]]
check_cleanup
[[ $(wc -l < "$RUNNER_TEMP/stopped") -eq 3 ]]
