# The content identity of the action rootfs: SHA-256 over each ISA tree's NAR hash.
#
# It depends on the trees' contents only, never on their store paths, so identical inputs give the
# same identity on every build and any changed file gives a different one.
{pkgs}: trees:
pkgs.runCommand "gang-action-rootfs-identity" {
  nativeBuildInputs = [pkgs.nix];
  allowedReferences = [];
} ''
  export NIX_CONFIG='experimental-features = nix-command'
  {
    printf 'x86_64:%s\n' "$(nix hash path --type sha256 --base32 ${trees.x86_64})"
    printf 'aarch64:%s\n' "$(nix hash path --type sha256 --base32 ${trees.aarch64})"
  } | sha256sum | cut -d ' ' -f 1 > "$out"
''
