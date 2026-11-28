{pkgs}: let
  rootfs = import ../action-rootfs {inherit pkgs;};
  interpreter =
    if pkgs.stdenv.hostPlatform.isx86_64
    then "/lib64/ld-linux-x86-64.so.2"
    else "/lib/ld-linux-aarch64.so.1";
  # This fixture uses the rootfs loader and libc, rather than a Nix-store runtime.
  probe = pkgs.runCommandCC "gang-rootfs-probe" {nativeBuildInputs = [pkgs.patchelf];} ''
    cat > probe.c <<'EOF'
    #include <grp.h>
    #include <netdb.h>
    #include <pwd.h>
    #include <stdio.h>
    #include <string.h>
    #include <sys/auxv.h>
    #include <unistd.h>
    extern char **environ;
    int main(int argc, char **argv) {
      if (argc > 1 && strcmp(argv[1], "identity") == 0) {
        struct passwd *pw = getpwuid(getuid());
        struct group *gr = getgrgid(getgid());
        struct addrinfo *addresses = NULL;
        int status = getaddrinfo("localhost", NULL, NULL, &addresses);
        if (status || !addresses || getuid() != 1000 || getgid() != 1000 ||
            !pw || strcmp(pw->pw_name, "builder") || !gr || strcmp(gr->gr_name, "builder")) return 1;
        freeaddrinfo(addresses);
        return 0;
      }
      if (getauxval(AT_PAGESZ) != (unsigned long)sysconf(_SC_PAGESIZE) || !getauxval(AT_EXECFN)) return 1;
      for (char **p = environ; *p; ++p) {
        puts(*p);
        volatile char *separator = strchr(*p, '=');
        if (separator) { *separator = '\0'; *separator = '='; }
      }
      return 0;
    }
    EOF
    $CC -O2 -Wall -Wextra -Werror probe.c -o "$out"
    patchelf --set-interpreter ${interpreter} --remove-rpath "$out"
  '';
  # Go's static Linux trust loader discovers roots only through conventional paths.
  roots = pkgs.runCommand "gang-rootfs-roots" {nativeBuildInputs = [pkgs.go];} ''
    export HOME="$TMPDIR" GOCACHE="$TMPDIR/cache" GO111MODULE=off CGO_ENABLED=0
    cat > main.go <<'EOF'
    package main
    import ("crypto/x509"; "os")
    func main() {
      roots, err := x509.SystemCertPool()
      if err != nil || len(roots.Subjects()) == 0 { os.Exit(1) }
    }
    EOF
    go build -o "$out" main.go
  '';
  script = pkgs.writeScript "gang-rootfs-script" ''
    #!/usr/bin/env bash
    set -eu
    /bin/sh -c 'exit 0'
    /bin/bash -c 'exit 0'
    printf '40 2\n' | gawk '{print $1 + $2}'
    printf 'before\n' > /tmp/awk-input
    gawk -i inplace '{print "changed"}' /tmp/awk-input
    cat /tmp/awk-input
  '';
  resolver = pkgs.writeText "gang-rootfs-resolv.conf" "nameserver 192.0.2.53\n";
  sandbox = extra: command: "${pkgs.bubblewrap}/bin/bwrap --unshare-all --unshare-user --uid 1000 --gid 1000 --die-with-parent --tmpfs / --ro-bind ${rootfs}/root/usr /usr --ro-bind ${rootfs}/root/etc /etc --symlink usr/bin /bin --symlink usr/sbin /sbin --symlink usr/lib /lib ${pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isx86_64 "--symlink usr/lib64 /lib64"} --proc /proc --dev /dev --tmpfs /tmp --ro-bind ${probe} /probe --ro-bind ${roots} /roots --ro-bind ${script} /script --clearenv ${extra} --remount-ro / -- ${command}";
  overlayProbe = pkgs.writeShellScript "gang-overlay-vm-probe" ''
    set -euo pipefail
    export PATH=${pkgs.lib.makeBinPath [pkgs.coreutils pkgs.findutils]}
    base=$(mktemp -d)
    work="$base/work/.side_channels/attempt/overlay-work/0"
    attempt="$base/work/attempt"
    lower="$base/lower"
    upper="$attempt/.overlays/0/upper"
    trap 'chmod u+rwx "$work/work" "$base/work/.side_channels/attempt/overlay-work/1/work" 2>/dev/null || :; chmod -R u+rwx "$base"; rm -rf "$base"' EXIT
    mkdir -p "$work" "$upper" "$attempt/work/cache" "$lower"
    printf 'original\n' > "$base/cas"
    chmod 444 "$base/cas"
    ln "$base/cas" "$lower/a"
    printf 'second\n' > "$lower/b"
    chmod 444 "$lower/b"
    chmod 755 "$lower"
    before=$(find "$lower" -printf '%p %i %m %s %T@\n' | sort; sha256sum "$lower/a" "$lower/b")
    mkfifo "$attempt/ready" "$attempt/continue"
    # The inner shell expands its own positional parameters inside the sandbox.
    # shellcheck disable=SC2016
    ${sandbox ''--bind "$attempt" "$attempt" --overlay-src "$lower" --overlay "$upper" "$work" "$attempt/work/cache" --tmpfs "$attempt/.overlays"'' ''/bin/sh -c 'test ! -e "$1/.overlays/0/upper" && test ! -e "$2" && echo created > "$1/work/cache/created" && ln -s a "$1/work/cache/link" && chmod u+w "$1/work/cache/a" && echo changed >> "$1/work/cache/a" && echo ready > "$1/ready" && read -r done < "$1/continue" && test "$done" = done' sh "$attempt" "$work"''} &
    child=$!
    read -r ready < "$attempt/ready"
    test "$ready" = ready
    test "$(stat -c %a "$work/work")" = 0
    find "$attempt" -print >/dev/null
    test "$(du -sk "$attempt" | cut -f1)" -gt 0
    test -s "$upper/created"
    echo 'done' > "$attempt/continue"
    wait "$child"
    test "$base/cas" -ef "$lower/a"
    test "$(cat "$base/cas")" = original
    test "$(stat -c %a "$base/cas")" = 444
    work2="$base/work/.side_channels/attempt/overlay-work/1"
    upper2="$attempt/.overlays/1/upper"
    mkdir -p "$work2" "$upper2"
    # The inner shell expands its own positional parameters inside the sandbox.
    # shellcheck disable=SC2016
    ${sandbox ''--bind "$attempt" "$attempt" --overlay-src "$lower" --overlay "$upper2" "$work2" "$attempt/work/cache" --tmpfs "$attempt/.overlays"'' ''/bin/sh -c 'test ! -e "$1/work/cache/created" && test ! -L "$1/work/cache/link" && test "$(cat "$1/work/cache/a")" = original' sh "$attempt"''}
    after=$(find "$lower" -printf '%p %i %m %s %T@\n' | sort; sha256sum "$lower/a" "$lower/b")
    test "$before" = "$after"
    chmod u+rwx "$work/work" "$work2/work"
    rm -rf "$base/work/.side_channels"
    test ! -e "$base/work/.side_channels"
    rm -rf "$attempt"
    test ! -e "$attempt"
  '';
in
  pkgs.testers.runNixOSTest {
    name = "action-rootfs";
    globalTimeout = 300;
    nodeDefaults.virtualisation = {
      memorySize = 1024;
      cores = 1;
      useNixStoreImage = true;
      mountHostNixStore = false;
      sharedDirectories = pkgs.lib.mkForce {};
    };
    nodes.machine = {pkgs, ...}: {
      users.users.gang-overlay.isNormalUser = true;
      environment.systemPackages = [pkgs.util-linux];
    };
    testScript = ''
      machine.wait_for_unit("multi-user.target")
      with subtest("FHS script and gawk work with strict and absent PATH"):
          assert machine.succeed("${sandbox "--setenv PATH /bin:/usr/bin" "/script"}").strip() == "42\nchanged"
          assert machine.succeed("${sandbox "" "/script"}").strip() == "42\nchanged"
      with subtest("the loader preserves the exact writable environment"):
          assert machine.succeed("${sandbox "" "/usr/bin/env -i ORIGINAL_MARKER=declared /probe"}").splitlines() == ["ORIGINAL_MARKER=declared"]
          for value in ["", "::/declared path::tail:"]:
              output = machine.succeed(f"${sandbox "" "/usr/bin/env -i ORIGINAL_MARKER=declared LD_LIBRARY_PATH='{value}' /probe"}")
              assert output.splitlines() == ["ORIGINAL_MARKER=declared", f"LD_LIBRARY_PATH={value}"]
      with subtest("fixed uid, passwd, group and localhost work without host NSS"):
          machine.succeed("${sandbox "" "/probe identity"}")
      with subtest("resolver overlay is readable and read-only"):
          machine.succeed("${sandbox "" "/bin/sh -c 'test -f /etc/resolv.conf && test ! -s /etc/resolv.conf'"}")
          assert machine.succeed("${sandbox "--ro-bind ${resolver} /etc/resolv.conf" "/bin/cat /etc/resolv.conf"}") == "nameserver 192.0.2.53\n"
          machine.fail("${sandbox "--ro-bind ${resolver} /etc/resolv.conf" "/bin/sh -c 'echo changed > /etc/resolv.conf'"}")
      with subtest("cached input overlays are writable and isolated"):
          machine.succeed("timeout 30 runuser -u gang-overlay -- ${overlayProbe}")
      with subtest("native trust roots are present and read-only"):
          machine.succeed("${sandbox "" "/roots"}")
          machine.fail("${sandbox "--tmpfs /etc/ssl --tmpfs /etc/pki" "/roots"}")
          machine.fail("${sandbox "" "/bin/sh -c 'echo changed > /etc/ssl/certs/ca-certificates.crt'"}")
      with subtest("dependency-only tools and host state are absent"):
          machine.succeed("${sandbox "" "/bin/sh -c 'test ! -e /usr/bin/which && test ! -e /usr/bin/run-parts && test ! -e /nix/store && test ! -e /etc/gang'"}")
    '';
  }
