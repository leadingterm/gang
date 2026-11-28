#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
mkdir "$scratch/bin"
printf '#!/usr/bin/env bash\necho Linux x86_64\n' > "$scratch/bin/uname"
cat > "$scratch/bin/nix" <<'SCRIPT'
#!/usr/bin/env bash
if [[ $1 == eval ]]; then
  printf '%s\n' '["a","b","c","d","e"]'
else
  printf '%s\n' "$@" > "$TEST_OUTPUT"
  for arg in "$@"; do
    if [[ $arg == path:* && -n ${GANG_X86_64_BINARY:-} ]]; then
      cmp "$GANG_X86_64_BINARY" "${arg#path:}/x86_64-linux/gang"
      cmp "$GANG_ACTION_NETWORK_BINARY" "${arg#path:}/x86_64-linux/action_network"
      test -x "${arg#path:}/x86_64-linux/gang"
      test -x "${arg#path:}/x86_64-linux/action_network"
      test -x "${arg#path:}/aarch64-linux/gang"
    fi
  done
fi
SCRIPT
cat > "$scratch/bin/bazel" <<'SCRIPT'
#!/usr/bin/env bash
if [[ ${GANG_X86_64_BINARY:-} ]]; then
  exit 99
fi
printf '%s\n' "$1" >> "$TEST_BAZEL_LOG"
if [[ $1 == cquery ]]; then
  case ${*: -1} in
    //:gang) printf '%s\n' "$TEST_GANG" ;;
    //crates/gang-e2e:action_network) printf '%s\n' "$TEST_NETWORK" ;;
  esac
fi
SCRIPT
chmod +x "$scratch/bin/"*
printf gang > "$scratch/gang"
printf network > "$scratch/network"
printf controller > "$scratch/controller"
chmod 0644 "$scratch/gang" "$scratch/network" "$scratch/controller"
export PATH="$scratch/bin:$PATH" TEST_OUTPUT="$scratch/output" TEST_BAZEL_LOG="$scratch/bazel-log"
export TEST_GANG="$scratch/gang" TEST_NETWORK="$scratch/network"
export GANG_X86_64_BINARY="$scratch/gang" GANG_ACTION_NETWORK_BINARY="$scratch/network" GANG_CONTROLLER_BINARY="$scratch/controller"
for shard in 1 2 3; do
  NIX_VM_SHARD="$shard/3" tools/lint.sh --nix-vm
  grep '^\.#checks\.' "$TEST_OUTPUT" >> "$scratch/checks"
done
printf '%s\n' .#checks.x86_64-linux.{a,b,c,d,e} | sort > "$scratch/expected"
sort "$scratch/checks" | diff -u "$scratch/expected" -
env -u GANG_X86_64_BINARY -u GANG_ACTION_NETWORK_BINARY tools/lint.sh --nix-vm
printf '%s\n' build cquery cquery > "$scratch/expected-bazel"
diff -u "$scratch/expected-bazel" "$TEST_BAZEL_LOG"
for shard in '' 0/3 4/3 1/0 1/6 01/3 1/03 1/3x 999999999999999999999/3; do
  if NIX_VM_SHARD="$shard" tools/lint.sh --nix-vm >/dev/null 2>&1; then
    echo "accepted invalid shard: $shard" >&2
    exit 1
  fi
done
if GANG_ACTION_NETWORK_BINARY='' tools/lint.sh --nix-vm >/dev/null 2>&1; then
  echo 'accepted incomplete binary pair' >&2
  exit 1
fi
if GANG_ACTION_NETWORK_BINARY="$scratch" tools/lint.sh --nix-vm >/dev/null 2>&1; then
  echo 'accepted directory as binary' >&2
  exit 1
fi
