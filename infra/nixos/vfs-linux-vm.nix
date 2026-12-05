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
  dump = pkgs.writeShellScript "gang-vfs-dump" ''
    export PATH=${pkgs.lib.makeBinPath [pkgs.coreutils pkgs.findutils pkgs.gdb pkgs.procps pkgs.systemd]}
    unit=gang-vfs-debug.service
    systemctl status "$unit" --no-pager || true
    journalctl --no-pager -o short-monotonic -u "$unit" -n 320
    group=$(systemctl show --property=ControlGroup --value "$unit")
    [[ "$group" == /system.slice/gang-vfs-debug.service ]] || exit 1
    find "/sys/fs/cgroup$group" \( -name pids.current -o -name pids.events \) -print -exec cat {} \;
    for waiting in /sys/fs/fuse/connections/*/waiting; do
      if [[ -f "$waiting" ]]; then printf '%s: ' "$waiting"; cat "$waiting"; fi
    done
    mapfile -t pids < <(find "/sys/fs/cgroup$group" -name cgroup.procs -exec cat {} + | sort -un)
    for pid in "''${pids[@]}"; do
      printf '\n--- process %s ---\n' "$pid"
      ps -p "$pid" -o pid,ppid,stat,comm
      while IFS= read -r info; do
        printf '%s: ' "$info"
        grep '^fuse_connection:' "$info" || true
      done < <(grep -l '^fuse_connection:' /proc/"$pid"/fdinfo/* 2>/dev/null || true)
      for task in /proc/"$pid"/task/*; do
        [[ -d "$task" ]] || continue
        printf '\n--- thread %s ---\n' "$task"
        for info in comm wchan syscall stack; do
          printf '%s: ' "$info"
          cat "$task/$info" || true
          printf '\n'
        done
      done
      case "$(readlink /proc/"$pid"/exe)" in
        */gang|*/embedded|*/gang-vfs-action)
          timeout -k 2s 10s gdb --nx --batch -iex 'set auto-load off' -ex 'set debuginfod enabled off' \
            -p "$pid" -ex 'thread apply all bt 16' -ex 'detach' || true
          ;;
      esac
    done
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
        overlap_tests = machine.succeed("${pkgs.util-linux}/bin/runuser -u gang -- ${embeddedTests} vfs_overlap_")
        print(overlap_tests, flush=True)
        assert "test result: ok. 2 passed; 0 failed;" in overlap_tests, overlap_tests
        fault_test = machine.succeed("${pkgs.util-linux}/bin/runuser -u gang -- ${embeddedTests} --exact vfs_fault_release_covers_repeat_reads")
        print(fault_test, flush=True)
        assert "test result: ok. 1 passed; 0 failed;" in fault_test, fault_test
        listed = machine.succeed("${pkgs.util-linux}/bin/runuser -u gang -- ${embeddedTests} --ignored --list")
        case = "lazy_vfs_vm_outputs_and_eio"
        assert listed.splitlines().count(f"{case}: test") == 1, listed
        machine.succeed("install -d -o gang -g gang -m 0700 /run/gang-vfs-debug")
        machine.succeed(f"${pkgs.systemd}/bin/systemd-run --unit=gang-vfs-debug --service-type=exec --uid=gang --gid=gang -p Delegate=yes -p RemainAfterExit=yes -p LimitNOFILE=131072 --setenv=VFS_GANG=${gang} --setenv=VFS_PROBE=${probe} --setenv=VFS_ROOTFS=${rootfs} --setenv=VFS_BWRAP=${pkgs.bubblewrap}/bin/bwrap ${embeddedTests} --ignored --exact {case} --nocapture")
        try:
            machine.wait_until_succeeds("test -f /run/gang-vfs-debug/deadline || test \"$(systemctl show -p SubState --value gang-vfs-debug.service)\" != running", timeout=205)
        except Exception:
            _, diagnostic = machine.execute("${dump}", timeout=170)
            print(diagnostic, flush=True)
            raise
        if machine.execute("test -f /run/gang-vfs-debug/deadline")[0] == 0:
            _, diagnostic = machine.execute("${dump}", timeout=170)
            print(diagnostic, flush=True)
            raise AssertionError("VFS scenario exceeded its own deadline")
        output = machine.succeed("journalctl --no-pager -o cat -u gang-vfs-debug.service")
        print(output, flush=True)
        assert "test result: ok. 1 passed; 0 failed; 0 ignored;" in output, output
        machine.succeed("systemctl stop gang-vfs-debug.service")
        print(machine.succeed("for waiting in /sys/fs/fuse/connections/*/waiting; do if test -f \"$waiting\"; then printf '%s: ' \"$waiting\"; cat \"$waiting\"; fi; done"), flush=True)
        case = "vfs::worker_death::lazy_worker_sigkill"
        with subtest(case):
            assert listed.splitlines().count(f"{case}: test") == 1, listed
            output = machine.succeed(f"${pkgs.systemd}/bin/systemd-run --wait --pipe --collect --uid=gang --gid=gang -p Delegate=yes -p LimitNOFILE=131072 --setenv=VFS_GANG=${gang} --setenv=VFS_PROBE=${probe} --setenv=VFS_ROOTFS=${rootfs} --setenv=VFS_BWRAP=${pkgs.bubblewrap}/bin/bwrap ${embeddedTests} --ignored --exact {case}")
            print(output, flush=True)
            assert f"test {case} ... ok" in output.splitlines(), output
            assert "test result: ok. 1 passed; 0 failed; 0 ignored;" in output, output
      ''
      + import ./vfs-space.nix {inherit pkgs engineTests;};
  }
