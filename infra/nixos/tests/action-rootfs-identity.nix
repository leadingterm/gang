{
  pkgs,
  rootfs,
  identity,
}: let
  tree = name: tool:
    pkgs.runCommand "action-rootfs-tree-${name}" {allowedReferences = [];} ''
      mkdir -p "$out/usr/bin"
      printf '%s\n' ${pkgs.lib.escapeShellArg tool} > "$out/usr/bin/tar"
    '';
  digest = x86_64: aarch64: import ../action-rootfs/identity.nix {inherit pkgs;} {inherit x86_64 aarch64;};
  # Equal content under different store paths, and one changed tool.
  current = tree "current" "gnu tar 1.35";
  rebuilt = tree "rebuilt-elsewhere" "gnu tar 1.35";
  patched = tree "patched" "gnu tar 1.35-1";
in
  pkgs.runCommand "action-rootfs-identity" {} ''
    base=$(cat ${digest current current})
    same=$(cat ${digest rebuilt rebuilt})
    patched_x86=$(cat ${digest patched current})
    patched_arm=$(cat ${digest current patched})
    fail() { echo "action-rootfs-identity: $1" >&2; exit 1; }

    [ "$base" = "$same" ] || fail "equal trees at different store paths must give one identity ($base, $same)"
    [ "$base" != "$patched_x86" ] || fail "a changed x86_64 tool must change the identity"
    [ "$base" != "$patched_arm" ] || fail "a changed aarch64 tool must change the identity"
    [ "$patched_x86" != "$patched_arm" ] || fail "the identity must say which architecture changed"
    case "$base" in
      *[!0-9a-f]*) fail "the identity must be lowercase hexadecimal" ;;
    esac
    [ "''${#base}" = 64 ] || fail "the identity must be 64 characters"

    locked=$(cat ${identity})
    built=$(cat ${rootfs}/identity)
    if [ "$locked" != "$built" ]; then
      echo "infra/nixos/action-rootfs/identity is stale: locked $locked, built $built. Refresh it with: nix build .#action-rootfs --no-link --print-out-paths | xargs -I{} cat {}/identity > infra/nixos/action-rootfs/identity" >&2
      exit 1
    fi
    touch $out
  ''
