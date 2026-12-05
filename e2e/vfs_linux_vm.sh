#!/usr/bin/env bash
set -euo pipefail

: "${VFS_NIX:?pass the devshell nix executable with --test_env=VFS_NIX=/absolute/path/to/nix}"
[[ "$VFS_NIX" = /* && -x "$VFS_NIX" ]] || { printf 'VFS_NIX must be an absolute executable path\n' >&2; exit 1; }
[[ -c /dev/kvm && -r /dev/kvm && -w /dev/kvm ]] || { printf '/dev/kvm is unavailable\n' >&2; exit 1; }
features=$("$VFS_NIX" config show system-features)
[[ " $features " = *" kvm "* ]] || { printf 'Nix system-features lacks kvm: %s\n' "$features" >&2; exit 1; }

runfiles="$TEST_SRCDIR/$TEST_WORKSPACE"
lock="$runfiles/flake.lock"
coreutils=$(VFS_LOCK="$lock" "$VFS_NIX" --extra-experimental-features 'nix-command flakes' build --no-link --print-out-paths --impure --expr '
  let lock = builtins.fromJSON (builtins.readFile (/. + builtins.getEnv "VFS_LOCK"));
      source = builtins.fetchTree lock.nodes.nixpkgs.locked;
      pkgs = import source { system = "x86_64-linux"; };
  in pkgs.coreutils' --option substitute true)
stage="$TEST_TMPDIR/vfs-vm"
"$coreutils/bin/mkdir" -p "$stage/infra/nixos/action-rootfs" "$stage/e2e"
"$coreutils/bin/cp" -L "$runfiles/$VFS_GANG_BINARY" "$stage/gang"
"$coreutils/bin/cp" -L "$runfiles/$VFS_EMBEDDED_TEST" "$stage/embedded"
"$coreutils/bin/cp" -L "$runfiles/$VFS_ENGINE_TEST" "$stage/engine"
"$coreutils/bin/cp" -L "$lock" "$stage/flake.lock"
"$coreutils/bin/cp" -L "$runfiles/e2e/vfs_action.c" "$stage/e2e/vfs_action.c"
"$coreutils/bin/cp" -L "$runfiles/infra/nixos/vfs-linux-vm.nix" "$runfiles/infra/nixos/vfs-space.nix" "$stage/infra/nixos/"
"$coreutils/bin/cp" -L "$runfiles/infra/nixos/action-rootfs/"*.nix "$stage/infra/nixos/action-rootfs/"
"$coreutils/bin/timeout" --signal=TERM --kill-after=30s 3500s \
    "$VFS_NIX" --extra-experimental-features 'nix-command flakes' build --no-link --file "$stage/infra/nixos/vfs-linux-vm.nix" --argstr staging "$stage" -L
