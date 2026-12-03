{pkgs}: let
  system = pkgs.nixos {
    imports = [../journal-logs.nix];
    system.stateVersion = "26.11";
  };
  settings = system.config.environment.etc."gang/journal-logs.conf".source;
  inherit (system.config.systemd.services) gang-server-logs gang-worker-logs;
in
  pkgs.runCommand "gang-journal-logs-check" {
    nativeBuildInputs = [pkgs.fluent-bit];
    AWS_REGION = "us-east-1";
    GANG_LOG_GROUP = "/gang/test";
    GANG_LOG_STREAM = "test-instance";
  } ''
    export STATE_DIRECTORY="$TMPDIR"
    GANG_LOG_UNIT=${gang-server-logs.environment.GANG_LOG_UNIT} fluent-bit --dry-run -c ${settings}
    GANG_LOG_UNIT=${gang-worker-logs.environment.GANG_LOG_UNIT} fluent-bit --dry-run -c ${settings}
    touch "$out"
  ''
