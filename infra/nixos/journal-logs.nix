{
  lib,
  pkgs,
  ...
}: let
  settings = pkgs.writeText "gang-journal-logs.conf" ''
    [SERVICE]
        storage.path ''${STATE_DIRECTORY}/queue
        storage.max_chunks_up 32
        storage.backlog.mem_limit 16M

    [INPUT]
        Name systemd
        Tag gang.journal
        Systemd_Filter _SYSTEMD_UNIT=''${GANG_LOG_UNIT}
        DB ''${STATE_DIRECTORY}/journal.db
        storage.type filesystem

    [INPUT]
        Name fluentbit_metrics
        Tag gang.shipper
        scrape_interval 60
        scrape_on_start On
        storage.type filesystem

    [OUTPUT]
        Name cloudwatch_logs
        Alias gang-journal
        Match gang.journal
        region ''${AWS_REGION}
        log_group_name ''${GANG_LOG_GROUP}
        log_stream_name ''${GANG_LOG_STREAM}
        log_key MESSAGE
        log_format json/emf
        auto_create_group Off
        Retry_Limit no_limits
        storage.total_limit_size 64M

    [OUTPUT]
        Name cloudwatch_logs
        Alias gang-shipper
        Match gang.shipper
        region ''${AWS_REGION}
        log_group_name ''${GANG_LOG_GROUP}
        log_stream_name ''${GANG_LOG_STREAM}
        log_format json/emf
        auto_create_group Off
        Retry_Limit no_limits
        storage.total_limit_size 4M
  '';
  ship = pkgs.writeShellApplication {
    name = "gang-journal-logs";
    runtimeInputs = [pkgs.curl pkgs.gnused];
    text = ''
      imds=http://169.254.169.254/latest
      token=$(curl --fail --silent --show-error --max-time 5 \
        --request PUT --header 'X-aws-ec2-metadata-token-ttl-seconds: 60' "$imds/api/token")
      imds_get() {
        curl --fail --silent --show-error --max-time 5 \
          --header @- "$imds/$1" <<< "X-aws-ec2-metadata-token: $token"
      }

      user_data=$(imds_get user-data)
      group=$(sed -n 's/^# gang-log-group=//p' <<< "$user_data")
      if [[ -z "$group" ]]; then
        exit 0
      fi
      if ! [[ "$group" =~ ^[A-Za-z0-9_./-]{1,512}$ && "$group" != aws/* ]]; then
        echo 'gang-journal-logs: invalid log group in EC2 user data' >&2
        exit 1
      fi
      AWS_REGION=$(imds_get meta-data/placement/region)
      GANG_LOG_STREAM=$(imds_get meta-data/instance-id)
      export AWS_REGION GANG_LOG_STREAM GANG_LOG_GROUP="$group"
      exec ${lib.getExe pkgs.fluent-bit} -c /etc/gang/journal-logs.conf
    '';
  };
  shipper = unit: target: {
    description = "Ship ${unit} journal records to CloudWatch Logs";
    wantedBy = [target];
    partOf = [target];
    requires = ["gang-config.service"];
    after = ["gang-config.service" "network-online.target"];
    wants = ["network-online.target"];
    environment.GANG_LOG_UNIT = "${unit}.service";
    serviceConfig = {
      DynamicUser = true;
      SupplementaryGroups = ["systemd-journal"];
      StateDirectory = "${unit}-logs";
      StateDirectoryMode = "0700";
      MemoryHigh = "96M";
      MemoryMax = "128M";
      CPUWeight = "idle";
      IOSchedulingClass = "idle";
      NoNewPrivileges = true;
      ProtectSystem = "strict";
      RestrictAddressFamilies = ["AF_UNIX" "AF_INET" "AF_INET6"];
      Restart = "on-failure";
      RestartSec = 30;
      ExecStart = lib.getExe ship;
    };
  };
in {
  environment.etc."gang/journal-logs.conf".source = settings;

  systemd.services = {
    gang-server-logs = shipper "gang-server" "gang-controller.target";
    gang-worker-logs = shipper "gang-worker" "gang-worker.target";
  };
}
