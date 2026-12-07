{
  description = "Gang development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    gang-binaries = {
      url = "path:./infra/nixos/gang-binaries";
      flake = false;
    };
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = {
    self,
    nixpkgs,
    gang-binaries,
    rust-overlay,
    ...
  }: let
    inherit (nixpkgs) lib;
    systems = [
      "x86_64-linux"
      "aarch64-linux"
      "aarch64-darwin"
    ];
    linuxSystems = lib.filter (lib.hasSuffix "-linux") systems;
    forAllSystems = lib.genAttrs systems;
    forLinuxSystems = lib.genAttrs linuxSystems;
    pkgsFor = system: import nixpkgs {inherit system;};
    # Bazel's Rust version (MODULE.bazel's RUST_VERSION): the darwin check compiles with the toolchain Bazel uses.
    rustVersion =
      lib.head (lib.findFirst (match: match != null) (throw "MODULE.bazel sets no RUST_VERSION")
        (map (builtins.match "RUST_VERSION = \"(.+)\"") (lib.splitString "\n" (builtins.readFile ./MODULE.bazel))));
    opentofuVersion =
      lib.head (lib.findFirst (match: match != null) (throw "MODULE.bazel sets no OPENTOFU_VERSION")
        (map (builtins.match "OPENTOFU_VERSION = \"(.+)\"") (lib.splitString "\n" (builtins.readFile ./MODULE.bazel))));

    # The patches, in order, of the OpenTofu that both Bazel and the deploy shell build. The series must end with a newline and hold
    # no blank line, like every other reader of it (tools/opentofu-patches_test.sh). The Go tests the patches must pass are named in
    # patches/opentofu/regressions, which only tools/opentofu-regressions.sh reads.
    opentofuSeries = let
      text = builtins.readFile ./patches/opentofu/series;
      names = lib.init (lib.splitString "\n" text);
    in
      if lib.hasSuffix "\n" text && names != [] && lib.all (name: name != "") names
      then names
      else throw "patches/opentofu/series must end with a newline, hold no blank line and list a patch";
    opentofuPatches = map (name: ./patches/opentofu + "/${name}") opentofuSeries;
    # nixpkgs adds provider-path-*.patch, which makes `tofu init` also search $NIX_TERRAFORM_PLUGIN_DIR. Bazel's OpenTofu does not
    # apply it: nothing there sets that variable, and its runner passes -plugin-dir, so both builds behave the same.
    nixpkgsOpentofuPatches = ["provider-path-1_12.patch"];
    # Evaluation fails unless `patched` applies exactly nixpkgs' patches followed by the series, and changes no other patching step,
    # so no patch can reach the deploy shell without being listed where Bazel reads it.
    assertPatchOwnership = series: base: patched: let
      names = map (patch: baseNameOf (toString patch));
      untouched = ["prePatch" "postPatch" "patchPhase" "postUnpack" "patchFlags"];
    in
      if names (base.patches or []) != nixpkgsOpentofuPatches
      then throw "nixpkgs changed the OpenTofu patches (${toString (names (base.patches or []))}); decide whether Bazel must apply them, then update nixpkgsOpentofuPatches"
      else if names patched.patches != nixpkgsOpentofuPatches ++ series
      then throw "the OpenTofu derivation applies ${toString (names patched.patches)}, not nixpkgs' patches then patches/opentofu/series"
      else if !lib.all (field: (patched.${field} or null) == (base.${field} or null)) untouched
      then throw "the OpenTofu derivation changes a patching step; patches belong in patches/opentofu/series"
      else patched;
    opentofuFor = pkgs:
      assertPatchOwnership opentofuSeries pkgs.opentofu (pkgs.opentofu.overrideAttrs (previous: {
        version = opentofuVersion;
        src = pkgs.fetchFromGitHub {
          owner = "opentofu";
          repo = "opentofu";
          tag = "v${opentofuVersion}";
          hash = "sha256-FC2CQO7WnHRy02CHypa2a5grZ32ulobNUyg5VG3rWQI=";
        };
        patches = (previous.patches or []) ++ opentofuPatches;
        env = (previous.env or {}) // {CGO_ENABLED = "0";};
        doCheck = true;
        checkPhase = ''
          runHook preCheck
          . ${./tools/opentofu-regressions.sh}
          regressions_read ${./patches/opentofu/regressions}
          go test ./internal/tofu -run "$(regressions_pattern)" -count=1 -v >"$TMPDIR/regressions" 2>&1 || { printf '%s\n' "$(<"$TMPDIR/regressions")"; exit 1; }
          printf '%s\n' "$(<"$TMPDIR/regressions")"
          regressions_verify "$TMPDIR/regressions"
          runHook postCheck
        '';
        meta =
          previous.meta
          // {
            changelog = "https://github.com/opentofu/opentofu/blob/v${opentofuVersion}/CHANGELOG.md";
          };
      }));

    # Lints every Cargo target of the workspace for macOS (tools/darwin-check.sh), which no Linux build compiles.
    darwinCheck = pkgs: let
      rust = (rust-overlay.lib.mkRustBin {} pkgs).stable.${rustVersion}.minimal.override {
        extensions = ["clippy"];
        targets = ["aarch64-apple-darwin"];
      };
      # Cross-checking on Linux links nothing; native macOS uses the real C toolchain.
      stubCc = pkgs.writeShellScript "darwin-stub-cc" ''
        out=
        while [ "$#" -gt 0 ]; do
          if [ "$1" = -o ]; then out=$2; fi
          shift
        done
        if [ -n "$out" ]; then : >"$out"; fi
      '';
      stubAr = pkgs.writeShellScript "darwin-stub-ar" ''
        if [ -n "''${2:-}" ]; then : >>"$2"; fi
      '';
    in
      pkgs.writeShellApplication {
        name = "darwin-check";
        runtimeInputs = [rust pkgs.coreutils pkgs.rsync pkgs.stdenv.cc];
        runtimeEnv = lib.optionalAttrs (!pkgs.stdenv.hostPlatform.isDarwin) {
          CC_aarch64_apple_darwin = "${stubCc}";
          CXX_aarch64_apple_darwin = "${stubCc}";
          AR_aarch64_apple_darwin = "${stubAr}";
        };
        text = builtins.readFile ./tools/darwin-check.sh;
      };

    # NixOS system architectures, keyed by the suffix used in nixosConfigurations names.
    nixosTargets = {
      x86_64 = "x86_64-linux";
      aarch64 = "aarch64-linux";
    };
    gangPackage = pkgs: binary:
      pkgs.stdenvNoCC.mkDerivation {
        name = "gang";
        dontUnpack = true;
        # The bytes Bazel produced; no strip or patchelf.
        dontFixup = true;
        installPhase = ''
          runHook preInstall
          if [ ! -e ${binary} ]; then
            echo "gang-binaries has no ${pkgs.stdenv.hostPlatform.system}/gang: stage the Bazel-built binary and pass --override-input gang-binaries path:<absolute dir> (see infra/nixos/gang-binaries/README.md)" >&2
            exit 1
          fi
          install -D -m 0755 ${binary} $out/bin/gang
          # FSL redistribution requires the terms to travel with the AMIs.
          install -D -m 0644 ${./NOTICE} $out/share/doc/gang/NOTICE
          runHook postInstall
        '';
        doInstallCheck = true;
        installCheckPhase = ''
          runHook preInstallCheck
          if ! ${pkgs.binutils}/bin/readelf -lW "$out/bin/gang" > program-headers \
            || ! ${pkgs.binutils}/bin/readelf -dW "$out/bin/gang" > dynamic-section; then
            echo 'gang is not an ELF binary' >&2
            exit 1
          fi
          if grep -q INTERP program-headers || grep -q NEEDED dynamic-section; then
            echo "gang must be static: it has an ELF interpreter or a needed shared library" >&2
            exit 1
          fi
          runHook postInstallCheck
        '';
        meta.mainProgram = "gang";
      };

    # The one NixOS system of an architecture: both roles, the EC2 user data starts one at boot; `extraModules` adds to it.
    mkNixos = system: gang: extraModules:
      nixpkgs.lib.nixosSystem {
        inherit system;
        specialArgs = {inherit gang;};
        modules = [./infra/nixos/system.nix] ++ extraModules;
      };

    # The EC2 disk image is the same system with the image builder added.
    ec2ImageModule = ./infra/nixos/ec2-image.nix;
  in {
    # The verified raw EC2 disk image of Gang's NixOS system for a static gang binary: one image per architecture, both roles (raw, so the disk compresses well and EBS direct APIs or VM Import take it unconverted); `modules` are NixOS modules added to Gang's system, and the result passes the same checks.
    lib.image = {
      system,
      binary,
      modules ? [],
    }: let
      pkgs = pkgsFor system;
    in
      import ./infra/nixos/verified-image.nix {
        inherit pkgs;
        nixos = mkNixos system (gangPackage pkgs binary) ([ec2ImageModule {image.repart.name = "gang";}] ++ modules);
      };

    formatter = forAllSystems (system: (pkgsFor system).alejandra);

    checks = lib.genAttrs ["x86_64-linux"] (system: let
      pkgs = pkgsFor system;
      testsDir = ./infra/nixos/tests;
      tests = lib.filterAttrs (file: type: type == "regular" && lib.hasSuffix ".nix" file) (builtins.readDir testsDir);
    in
      lib.mapAttrs' (file: _:
        lib.nameValuePair (lib.removeSuffix ".nix" file) (import (testsDir + "/${file}") ({inherit pkgs;}
          // lib.optionalAttrs (file == "action-network.nix") {
            gang = gangPackage pkgs "${gang-binaries}/${system}/gang";
            helper = "${gang-binaries}/${system}/action_network";
          }
          // lib.optionalAttrs (file == "controller-container.nix") {
            controllerImage = self.packages.${system}.controller-oci;
          })))
      tests
      // {
        # The patched OpenTofu both Bazel and the deploy shell build: a patch that stops applying or a regression that fails breaks the queue.
        opentofu = opentofuFor pkgs;
        # The ownership assertion must trip on every way a patch could bypass the series; each case below is evaluated at flake evaluation.
        opentofu-patch-ownership = let
          rejects = base: patched: !(builtins.tryEval (assertPatchOwnership ["a.patch" "b.patch"] base patched)).success;
          base = {patches = ["/x/provider-path-1_12.patch"];};
          good = {patches = base.patches ++ ["/y/a.patch" "/y/b.patch"];};
        in
          assert !(rejects base good);
          assert rejects base (good // {patches = base.patches ++ ["/y/a.patch" "/y/b.patch" "/y/c.patch"];});
          assert rejects base (good // {patches = base.patches ++ ["/y/a.patch"];});
          assert rejects base (good // {patches = base.patches ++ ["/y/b.patch" "/y/a.patch"];});
          assert rejects base (good // {patches = ["/y/a.patch" "/y/b.patch"];});
          assert rejects base (good // {postPatch = "patch -p1 < c.patch";});
          assert rejects base (good // {prePatch = "patch -p1 < c.patch";});
          assert rejects (base // {patches = base.patches ++ ["/x/other.patch"];}) good;
            pkgs.runCommand "opentofu-patch-ownership" {} "touch $out";
        controller-oci =
          (import ./infra/container/image.nix {
            inherit pkgs;
            gang = gangPackage pkgs "${gang-binaries}/aarch64-linux/gang";
          }).check;
      });

    packages =
      forLinuxSystems (system: let
        pkgs = pkgsFor system;
      in
        {
          # Bazel is the only builder of gang (statically linked, dashboard embedded): the images carry exactly the binary it built, taken unchanged from the gang-binaries input.
          gang = gangPackage pkgs "${gang-binaries}/${system}/gang";
          action-rootfs = import ./infra/nixos/action-rootfs {inherit pkgs;};
          action-rootfs-e2e = self.packages.${system}.action-rootfs;
          image = self.lib.image {
            inherit system;
            binary = "${gang-binaries}/${system}/gang";
          };
          darwin-check = darwinCheck pkgs;
        }
        // lib.optionalAttrs (system == "x86_64-linux") {
          controller-oci =
            (import ./infra/container/image.nix {
              inherit pkgs;
              gang = gangPackage pkgs "${gang-binaries}/aarch64-linux/gang";
            }).image;
        })
      // {
        aarch64-darwin.darwin-check = darwinCheck (pkgsFor "aarch64-darwin");
      };

    nixosConfigurations = lib.mapAttrs' (arch: system: lib.nameValuePair "gang-${arch}" (mkNixos system self.packages.${system}.gang [])) nixosTargets;

    devShells = forAllSystems (system: let
      pkgs = pkgsFor system;
      opentofu = opentofuFor pkgs;
      actionTools = [pkgs.bash pkgs.coreutils pkgs.diffutils pkgs.gawk pkgs.gnugrep pkgs.gnused pkgs.findutils pkgs.gnutar pkgs.gzip] ++ lib.optionals pkgs.stdenv.hostPlatform.isLinux [pkgs.util-linux];
      # macOS builds use Apple's toolchain through /usr/bin; Nix tools come first to keep bash and coreutils pinned.
      actionPath = lib.concatStringsSep ":" ([(lib.makeBinPath actionTools)] ++ lib.optional pkgs.stdenv.hostPlatform.isDarwin "/usr/bin");
      bazelrc = pkgs.writeText "gang.bazelrc" ''
        # Local actions use tools pinned by flake.lock and cannot run remotely.
        build:local --shell_executable=${pkgs.bash}/bin/bash
        build:local --action_env=PATH=${actionPath}
        build:local --host_action_env=PATH=${actionPath}
        build:local --remote_executor=
        build:local --remote_cache=
        test:local --test_env=PATH=${actionPath}
        build:local --spawn_strategy=worker,sandboxed,local
        test:local --strategy=TestRunner=sandboxed,local
      '';
      bazelWrapper = name:
        pkgs.writeShellScriptBin name ''
          exec ${pkgs.bazelisk}/bin/bazelisk --bazelrc=${bazelrc} "$@"
        '';
      bazel = pkgs.symlinkJoin {
        name = "bazel-bazelisk";
        paths = [(bazelWrapper "bazel") (bazelWrapper "bazelisk")];
      };
      # The identity scenario's browser. Chromium aborts when fontconfig finds no fonts, so it gets a pinned configuration.
      e2eChromium = pkgs.runCommand "gang-e2e-chromium" {nativeBuildInputs = [pkgs.makeWrapper];} ''
        makeWrapper ${pkgs.chromium}/bin/chromium $out/bin/chromium \
          --set FONTCONFIG_FILE ${pkgs.writeText "gang-fonts.conf" ''
          <fontconfig><dir>${pkgs.dejavu_fonts}/share/fonts/truetype</dir><cachedir prefix='xdg'>fontconfig</cachedir></fontconfig>
        ''}
      '';
      sharedTools = [pkgs.awscli2 pkgs.coreutils pkgs.curl pkgs.gh pkgs.git pkgs.jq pkgs.openssl pkgs.skopeo];
    in {
      default = pkgs.mkShell ({
          GANG_BAZELRC = "${bazelrc}";
          # The e2e harness uses pinned action tools without the host toolchain.
          GANG_E2E_ACTION_SHELL = "${pkgs.bash}/bin/bash";
          GANG_E2E_ACTION_PATH = lib.makeBinPath actionTools;
          packages =
            [
              bazel
              pkgs.actionlint
              pkgs.alejandra
              pkgs.findutils
              pkgs.python3
              pkgs.shellcheck
              pkgs.yq-go
              pkgs.zstd
            ]
            ++ sharedTools
            ++ lib.optionals pkgs.stdenv.hostPlatform.isLinux [pkgs.bubblewrap (import ./infra/nixos/pasta.nix {inherit pkgs;}) pkgs.nftables];
        }
        // lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          GANG_E2E_ACTION_ROOTFS = "${self.packages.${system}.action-rootfs-e2e}";
          GANG_E2E_BWRAP = "${pkgs.bubblewrap}/bin/bwrap";
          # The browser of the identity scenario's device approval, which observes what only a browser enforces: the dashboard's Content-Security-Policy.
          # Pinned by flake.lock's nixpkgs, like bubblewrap; never taken from the host PATH.
          GANG_E2E_CHROMIUM = "${e2eChromium}/bin/chromium";
        });
      deploy = pkgs.mkShell {packages = sharedTools ++ [opentofu];};
      # The release workflow's public AMI publication: EBS direct upload, EC2 and zstd.
      release = pkgs.mkShell {packages = [pkgs.awscli2 pkgs.coldsnap pkgs.coreutils pkgs.jq pkgs.zstd];};
    });
  };
}
