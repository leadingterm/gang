{staging}: let
  source = builtins.path {
    path = /. + staging;
    name = "gang-vfs-vm-inputs";
  };
  lock = builtins.fromJSON (builtins.readFile (source + "/flake.lock"));
  nixpkgs = builtins.fetchTree lock.nodes.nixpkgs.locked;
  pkgs = import nixpkgs {system = "x86_64-linux";};
  gang = source + "/gang";
  embeddedTests = source + "/embedded";
  engineTests = source + "/engine";
  rootfs = import (source + "/infra/nixos/action-rootfs") {inherit pkgs;};
  probe = pkgs.pkgsStatic.runCommand "gang-vfs-action" {nativeBuildInputs = [pkgs.pkgsStatic.stdenv.cc];} ''
    $CC -static -pthread -O2 -Wall -Wextra -Werror ${source}/e2e/vfs_action.c -o "$out"
  '';
in
  pkgs.testers.runNixOSTest {
    name = "gang-vfs-linux";
    globalTimeout = 3000;
    nodeDefaults.virtualisation = {
      memorySize = 4096;
      cores = 4;
      diskSize = 12 * 1024;
      useNixStoreImage = true;
      mountHostNixStore = false;
      sharedDirectories = pkgs.lib.mkForce {};
    };
    nodes.machine = {pkgs, ...}: {
      boot.kernelPackages = pkgs.linuxPackages_6_18;
      boot.kernelModules = ["fuse" "overlay"];
      users.groups.gang.gid = 1000;
      users.users.gang = {
        isNormalUser = true;
        uid = 1000;
        group = "gang";
      };
    };
    testScript =
      ''
        machine.wait_for_unit("multi-user.target")
        machine.succeed("test -c /dev/fuse && test -r /dev/fuse && test -w /dev/fuse")
        machine.succeed("${pkgs.util-linux}/bin/runuser -u gang -- test -r /dev/fuse && ${pkgs.util-linux}/bin/runuser -u gang -- test -w /dev/fuse")
        listed = machine.succeed("${pkgs.util-linux}/bin/runuser -u gang -- ${embeddedTests} --ignored --list")
        for case in ["lazy_vfs_vm_outputs_and_eio", "vfs::worker_death::lazy_worker_sigkill"]:
            with subtest(case):
                assert listed.splitlines().count(f"{case}: test") == 1, listed
                output = machine.succeed(f"${pkgs.systemd}/bin/systemd-run --wait --pipe --collect --uid=gang --gid=gang -p Delegate=yes -p LimitNOFILE=131072 --setenv=VFS_GANG=${gang} --setenv=VFS_PROBE=${probe} --setenv=VFS_ROOTFS=${rootfs} --setenv=VFS_BWRAP=${pkgs.bubblewrap}/bin/bwrap ${embeddedTests} --ignored --exact {case}")
                assert f"test {case} ... ok" in output.splitlines(), output
                assert "test result: ok. 1 passed; 0 failed; 0 ignored;" in output, output
      ''
      + import ./vfs-space.nix {inherit pkgs engineTests;};
  }
