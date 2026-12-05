{
  pkgs,
  engineTests,
}: ''
  machine.wait_for_unit("multi-user.target")
  machine.succeed("test $(${pkgs.coreutils}/bin/id -u gang) = 1000")
  machine.succeed("test $(${pkgs.coreutils}/bin/id -g gang) = 1000")

  mount_root = "/mnt"
  machine.succeed(f"${pkgs.coreutils}/bin/mkdir -p {mount_root}")
  cas = f"{mount_root}/vfs-probe-cas"
  scratch = f"{mount_root}/vfs-probe-scratch"
  cases = [
      "staging_space::eager_oversized_bypass_one_scratch_block",
      "staging_space::eager_resident_cross_device_one_scratch_block",
  ]
  listed = machine.succeed("${pkgs.util-linux}/bin/runuser -u gang -- ${engineTests} --ignored --list")
  for case in cases:
      assert f"{case}: test" in listed.splitlines(), f"missing ignored test {case}: {listed}"

  for case in cases:
      with subtest(case):
          cas_created = False
          scratch_created = False
          try:
              machine.succeed(f"${pkgs.coreutils}/bin/mkdir {cas}")
              cas_created = True
              machine.succeed(f"${pkgs.coreutils}/bin/mkdir {scratch}")
              scratch_created = True
              machine.succeed(f"${pkgs.util-linux}/bin/mount -t tmpfs -o size=4M,mode=755 tmpfs {cas}")
              machine.succeed(f"${pkgs.util-linux}/bin/mount -t tmpfs -o size=4M,mode=755 tmpfs {scratch}")
              machine.succeed(f"${pkgs.coreutils}/bin/chown 1000:1000 {cas} {scratch}")
              machine.succeed(f"${pkgs.coreutils}/bin/mkdir -p {scratch}/attempt/work {scratch}/attempt/tmp")
              machine.succeed(f"${pkgs.coreutils}/bin/chown -R 1000:1000 {scratch}/attempt")
              assert machine.succeed(f"${pkgs.coreutils}/bin/stat -c %d {cas}").strip() != machine.succeed(f"${pkgs.coreutils}/bin/stat -c %d {scratch}").strip()
              assert machine.succeed(f"${pkgs.coreutils}/bin/stat -f -c %S {scratch}").strip() == "4096"
              available = int(machine.succeed(f"${pkgs.coreutils}/bin/df -B 4096 --output=avail {scratch}").splitlines()[-1])
              assert available > 1, f"unexpected scratch capacity: {available} blocks"
              machine.succeed(f"${pkgs.coreutils}/bin/dd if=/dev/zero of={scratch}/reserve bs=4096 count={available - 1} status=none")
              remaining = int(machine.succeed(f"${pkgs.coreutils}/bin/df -B 4096 --output=avail {scratch}").splitlines()[-1])
              assert remaining == 1, f"expected one free scratch block, got {remaining}"
              output = machine.succeed(f"${pkgs.util-linux}/bin/runuser -u gang -- ${engineTests} --ignored --exact {case}")
              print(output, flush=True)
              assert f"test {case} ... ok" in output.splitlines(), output
              assert "test result: ok. 1 passed; 0 failed; 0 ignored;" in output, output
          finally:
              try:
                  if scratch_created:
                      machine.succeed(f"if ${pkgs.util-linux}/bin/mountpoint -q {scratch}; then ${pkgs.util-linux}/bin/umount {scratch}; fi")
                      machine.succeed(f"${pkgs.coreutils}/bin/rmdir {scratch}")
              finally:
                  if cas_created:
                      machine.succeed(f"if ${pkgs.util-linux}/bin/mountpoint -q {cas}; then ${pkgs.util-linux}/bin/umount {cas}; fi")
                      machine.succeed(f"${pkgs.coreutils}/bin/rmdir {cas}")
''
