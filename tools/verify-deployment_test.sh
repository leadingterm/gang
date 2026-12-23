#!/usr/bin/env bash
# Exercise the deployed workflow step with controlled AWS, OpenTofu and HTTP boundaries.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
ln -s "$root" "$scratch/.gang"
workflow="$root/.github/workflows/deploy.yml"
yq -o=json 'explode(.) | .jobs' "$workflow" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  [.apply.steps[], .apply_without_environment.steps[] | select(.name == "Verify server version and controller targets")] as $verify
  | require($verify | length == 2; "both apply jobs verify the controller, found \($verify | length) steps")
  | require(all($verify[]; .run == ".gang/infra/scripts/verify-deployment.sh --controller-only"); "the controller verification runs verify-deployment.sh --controller-only, found \($verify | map(.run) | tojson)")
  | require(all($verify[]; .["timeout-minutes"] == 360); "the controller verification is bounded to 360 minutes, found \($verify | map(.["timeout-minutes"]) | tojson)")
  | require(all($verify[]; .env.GANG_WORKFLOW_REF == "${{ job.workflow_ref }}"); "the controller verification names its workflow ref, found \($verify | map(.env.GANG_WORKFLOW_REF) | tojson)")
' >/dev/null
yq -o=json 'explode(.) | .jobs' "$workflow" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  [.apply.steps, .apply_without_environment.steps][] as $steps
  | ($steps | map(select(.id == "controller" or .uses == "./.gang/.github/actions/login" or .name == "Verify worker rollout"))) as $rollout
  | require($rollout | length == 3; "each apply job has the controller, login and worker rollout steps, found \($rollout | length)")
  | require($rollout[0].id == "controller"; "the controller step comes first, found \($rollout[0].id)")
  | require($rollout[1].uses == "./.gang/.github/actions/login"; "the login step comes second, found \($rollout[1].uses)")
  | require($rollout[1].with.server == "${{ steps.controller.outputs.server }}"; "login uses the controller server, found \($rollout[1].with.server)")
  | require($rollout[1].with["ca-pin"] == "${{ steps.controller.outputs.ca-pin }}"; "login uses the controller CA pin, found \($rollout[1].with["ca-pin"])")
  | require($rollout[1].with.gang == "${{ env.GANG }}"; "login uses the pinned gang, found \($rollout[1].with.gang)")
  | require($rollout[1].with.audience == "gang" and $rollout[1].with.provider == "github-actions"; "login uses audience gang and provider github-actions, found \($rollout[1].with.audience) and \($rollout[1].with.provider)")
  | require($rollout[2].run == ".gang/infra/scripts/verify-deployment.sh --workers-only"; "the worker rollout runs verify-deployment.sh --workers-only, found \($rollout[2].run)")
' >/dev/null
yq -er 'explode(.) | .jobs.apply.steps[] | select(.name == "Verify server version and controller targets") | .run' "$workflow" >"$scratch/step"
yq -er 'explode(.) | .jobs.apply.steps[] | select(.name == "Verify worker rollout") | .run' "$workflow" >"$scratch/worker-step"
export GITHUB_OUTPUT="$scratch/github-output"
trap 'printf "fixture failed: %s (line %s)\n" "${CASE:-workflow}" "$LINENO" >&2' ERR
export GANG_WORKFLOW_REF=example-org/gang/.github/workflows/deploy.yml@refs/tags/v1.2.3 ROOT=infra
export CASE CALLS="$scratch/calls" CURL_CALLS="$scratch/curl-calls" PENDING_MARKER="$scratch/pending"
export CLOCK="$scratch/clock" SLEEPS="$scratch/sleeps" ATTEMPTS="$scratch/attempts" TIMEOUTS="$scratch/timeouts"
tofu() {
  [[ $* == '-chdir=infra output -json gang' ]] || return 1
  if [[ $CASE == missing ]]; then echo '{"endpoint":"https://gang.example.com","region":"region-1"}'; return; fi
  local service='"controller"' cluster='"cluster"' definition='"arn:task:7"' capacity='"capacity"' targets='["arn:one","arn:two","arn:three"]' workers='["worker-one","worker-two"]' count=1 stop_timeout=2460
  if [[ $CASE == invalid_stop_timeout ]]; then stop_timeout=0; fi
  if [[ $CASE == duplicate_task_host || $CASE == duplicate_ec2_host ]]; then count=2; fi
  if [[ $CASE == sqlite || $CASE == sqlite_lb || $CASE == sqlite_worker || $CASE == wrong_pin ]]; then service=null; cluster=null; definition=null; capacity=null; targets='[]'; workers='[]'; fi
  if [[ $CASE == sqlite_lb ]]; then targets='["arn:one"]'; fi
  if [[ $CASE == sqlite_worker ]]; then workers='["worker-one"]'; fi
  if [[ $CASE == worker_groups ]]; then workers='["worker-one","worker-one-on-demand","worker-two","worker-two-on-demand"]'; fi
  local fleets
  fleets=$(jq -c 'def fleet($groups; $id; $version): {asg_names: $groups, generation: ($groups | map({key: ., value: {id: $id, version: $version}}) | from_entries)};
    if length == 0 then {} else {"worker-one": fleet([.[0]]; "lt-one"; 8)} +
    (if length == 4 then {"worker-two-on-demand": fleet([.[2], .[3]]; "lt-two"; 9)}
      elif length == 2 then {"worker-two": fleet([.[1]]; "lt-two"; 9)} else {} end) end' <<<"$workers")
  printf '{"endpoint":"https://gang.example.com","region":"region-1","gang_toml":"fixture config","controller_instance_id":"i-one","controller_count":%s,"controller_service_name":%s,"controller_cluster_name":%s,"controller_task_definition_arn":%s,"controller_capacity_asg_name":%s,"controller_stop_timeout_seconds":%s,"controller_target_group_arns":%s,"asg_names":%s,"worker_fleets":%s}\n' "$count" "$service" "$cluster" "$definition" "$capacity" "$stop_timeout" "$targets" "$workers" "$fleets"
}
timeout() {
  if [[ $1 == --signal=KILL && $3 == gang && $4 == get ]]; then gang get; return; fi
  [[ $1 == --signal=KILL && $2 -gt 0 && $3 == aws && $4 == --cli-connect-timeout && $5 == "$2" && $6 == --cli-read-timeout && $7 == "$2" ]] || return 1
  if [[ $CASE == cli_timeout ]]; then
    echo 'fixture CLI timed out' >&2
    return 124
  fi
  shift 2
  "$@"
}
aws() {
  [[ $AWS_RETRY_MODE == standard && $AWS_MAX_ATTEMPTS == 3 ]] || return 1
  [[ $1 == --cli-connect-timeout && $3 == --cli-read-timeout && $2 == "$4" && $2 -gt 0 ]] || return 1
  printf '%s\n' "$2" >>"$TIMEOUTS"
  shift 4
  local site=
  case "$*" in
    *'ecs describe-services'*) site=rollout ;;
    *'ecs describe-tasks'*) site=controller ;;
    *'ecs describe-container-instances'*) site=instance ;;
    *describe-auto-scaling-groups*capacity*) site=capacity ;;
    *describe-target-health*arn:one*) site=target ;;
  esac
  if [[ $CASE == boundary_rollout && $site == rollout || $CASE == boundary_controller && $site == controller || $CASE == boundary_target && $site == target ]]; then
    echo 3057 >"$CLOCK"
  fi
  if [[ $CASE == long_rollout && $site == rollout && $(<"$CLOCK") -lt 2500 ]]; then echo 2500 >"$CLOCK"; fi
  if [[ $CASE == "throttle_$site" || ( $site == rollout && ( $CASE == global_exhaust || $CASE == expired || $CASE == permanent || $CASE == late ) ) ]]; then
    local count
    count=$(<"$ATTEMPTS")
    count=$((count + 1))
    echo "$count" >"$ATTEMPTS"
    if [[ $CASE == late ]]; then echo 3060 >"$CLOCK"
    elif [[ $CASE == expired ]]; then
      echo 3060 >"$CLOCK"
      echo 'An error occurred (Throttling) when calling the operation: expired throttle' >&2
      return 254
    elif [[ $CASE == permanent ]]; then
      echo 'An error occurred (AccessDenied) when calling the operation: fixture denied' >&2
      return 253
    elif [[ $CASE != throttle_* || $count -le 7 ]]; then
      local codes=(Throttling ThrottlingException RequestLimitExceeded TooManyRequestsException RequestThrottled)
      printf 'partial output from failed AWS request'
      printf 'An error occurred (%s) when calling the operation: fixture throttle\n' "${codes[$(((count - 1) % 5))]}" >&2
      return 254
    fi
  fi
  printf '%s\n' "$*" >>"$CALLS"
  case "$*" in
    '--region region-1 ecs describe-services --cluster cluster --services controller --output json')
      if [[ $CASE == aws_failure ]]; then return 1; fi
      local rollout=COMPLETED count=1
      if [[ $CASE == duplicate_task_host || $CASE == duplicate_ec2_host ]]; then count=2; fi
      if [[ $CASE == rollout_failed ]]; then rollout=FAILED; elif [[ $CASE == boundary_rollout || ( $CASE == long_rollout && $(<"$CLOCK") -lt 2505 ) ]]; then rollout=IN_PROGRESS; fi
      printf '{"failures":[],"services":[{"status":"ACTIVE","taskDefinition":"arn:task:7","desiredCount":%s,"runningCount":%s,"pendingCount":0,"deployments":[{"status":"PRIMARY","rolloutState":"%s","taskDefinition":"arn:task:7"}]}]}\n' "$count" "$count" "$rollout" ;;
    '--region region-1 ecs list-tasks --cluster cluster --service-name controller --desired-status RUNNING --output json')
      if [[ $CASE == listfail ]]; then return 1; fi
      if [[ $CASE == missingtask ]]; then echo '{"taskArns":[]}'; elif [[ $CASE == duplicate_task_host || $CASE == duplicate_ec2_host ]]; then echo '{"taskArns":["task-one","task-two"]}'; else echo '{"taskArns":["task-one"]}'; fi ;;
    '--region region-1 ecs describe-tasks --cluster cluster --tasks task-one --output json')
      local definition=arn:task:7 state=RUNNING health=UNKNOWN
      if [[ $CASE == task_unhealthy ]]; then health=UNHEALTHY; fi
      if [[ $CASE == old_task_definition || $CASE == boundary_controller ]]; then definition=arn:task:6; fi
      if [[ $CASE == controller_terminating && ! -e $PENDING_MARKER-controller ]]; then state=STOPPING; : >"$PENDING_MARKER-controller"; fi
      if [[ $CASE == missing_task_host ]]; then
        printf '{"failures":[],"tasks":[{"taskArn":"task-one","lastStatus":"%s","taskDefinitionArn":"%s"}]}\n' "$state" "$definition"
      elif [[ $CASE == task_health_missing ]]; then
        printf '{"failures":[],"tasks":[{"taskArn":"task-one","lastStatus":"%s","taskDefinitionArn":"%s","containerInstanceArn":"container-one","cpu":"2048","memory":"6848","containers":[{"name":"controller","cpu":"2048","memory":"6848"}]}]}\n' "$state" "$definition"
      else
        printf '{"failures":[],"tasks":[{"taskArn":"task-one","lastStatus":"%s","healthStatus":"%s","taskDefinitionArn":"%s","containerInstanceArn":"container-one","cpu":"2048","memory":"6848","containers":[{"name":"controller","cpu":"2048","memory":"6848"}]}]}\n' "$state" "$health" "$definition"
      fi ;;
    '--region region-1 ecs describe-tasks --cluster cluster --tasks task-one task-two --output json')
      local second=container-two
      if [[ $CASE == duplicate_task_host ]]; then second=container-one; fi
      printf '{"failures":[],"tasks":[{"taskArn":"task-one","lastStatus":"RUNNING","taskDefinitionArn":"arn:task:7","containerInstanceArn":"container-one","cpu":"2048","memory":"6848","containers":[{"name":"controller","cpu":"2048","memory":"6848"}]},{"taskArn":"task-two","lastStatus":"RUNNING","taskDefinitionArn":"arn:task:7","containerInstanceArn":"%s","cpu":"2048","memory":"6848","containers":[{"name":"controller","cpu":"2048","memory":"6848"}]}]}\n' "$second" ;;
    '--region region-1 ecs describe-container-instances --cluster cluster --container-instances container-one --output json')
      case $CASE in
        instance_read_failure) return 1 ;;
        missing_instance) echo '{"failures":[],"containerInstances":[]}' ;;
        failed_instance) echo '{"failures":[{"arn":"container-one","reason":"MISSING"}],"containerInstances":[]}' ;;
        missing_ec2_id) echo '{"failures":[],"containerInstances":[{"containerInstanceArn":"container-one","registeredResources":[{"name":"CPU","integerValue":2048},{"name":"MEMORY","integerValue":7301}]}]}' ;;
        wrong_instance_arn) echo '{"failures":[],"containerInstances":[{"containerInstanceArn":"container-other","ec2InstanceId":"i-one","registeredResources":[{"name":"CPU","integerValue":2048},{"name":"MEMORY","integerValue":7301}]}]}' ;;
        duplicate_instance) echo '{"failures":[],"containerInstances":[{"containerInstanceArn":"container-one","ec2InstanceId":"i-one","registeredResources":[{"name":"CPU","integerValue":2048},{"name":"MEMORY","integerValue":7301}]},{"containerInstanceArn":"container-one","ec2InstanceId":"i-one","registeredResources":[{"name":"CPU","integerValue":2048},{"name":"MEMORY","integerValue":7301}]}]}' ;;
        *) echo '{"failures":[],"containerInstances":[{"containerInstanceArn":"container-one","ec2InstanceId":"i-one","registeredResources":[{"name":"CPU","integerValue":2048},{"name":"MEMORY","integerValue":7301}]}]}' ;;
      esac ;;
    '--region region-1 ecs describe-container-instances --cluster cluster --container-instances container-one container-two --output json')
      echo '{"failures":[],"containerInstances":[{"containerInstanceArn":"container-one","ec2InstanceId":"i-one","registeredResources":[{"name":"CPU","integerValue":2048},{"name":"MEMORY","integerValue":7301}]},{"containerInstanceArn":"container-two","ec2InstanceId":"i-one","registeredResources":[{"name":"CPU","integerValue":2048},{"name":"MEMORY","integerValue":7301}]}]}' ;;
    '--region region-1 ssm send-command '*)
      [[ $5 == --instance-ids && $7 == --document-name && $8 == AWS-RunShellScript && $9 == --parameters && ${11} == --output && ${12} == json ]] || return 1
      jq -e '.commands | length == 1 and (.[0] | contains("systemctl show gang-worker.service -p MainPID --value") and contains("/proc/$pid/exe") and contains("-V") and contains("kill -0"))' <<<"${10}" >/dev/null ||
        { echo "ssm send-command: expected one command that reads the worker's MainPID, its /proc/\$pid/exe, -V and kill -0, found ${10}" >&2; return 1; }
      if [[ $CASE == worker_registration && ! -e $PENDING_MARKER-registration ]]; then
        : >"$PENDING_MARKER-registration"
        echo 'An error occurred (InvalidInstanceId) when calling the SendCommand operation' >&2
        return 254
      fi
      echo '{"Command":{"CommandId":"12345678-1234-1234-1234-123456789abc"}}' ;;
    '--region region-1 ssm get-command-invocation '*)
      [[ $5 == --command-id && $6 == 12345678-1234-1234-1234-123456789abc && $7 == --instance-id && $9 == --output && ${10} == json ]] || return 1
      case $CASE in
        worker_confirm_after_first)
          : >"$PENDING_MARKER-attested"
          printf '%s\n' '{"Status":"Success","ResponseCode":0,"StandardOutputContent":"gang 1.2.3\n"}' ;;
        worker_bad_version|worker_late_bad_version) printf '%s\n' '{"Status":"Success","ResponseCode":0,"StandardOutputContent":"gang 0.0.0\n"}' ;;
        worker_pending|worker_replaced|worker_zero_before_attestation)
          if [[ ! -e $PENDING_MARKER-invocation && $8 == i-first ]]; then
            : >"$PENDING_MARKER-invocation"; echo '{"Status":"Pending"}'
          else
            printf '%s\n' '{"Status":"Success","ResponseCode":0,"StandardOutputContent":"gang 1.2.3\n"}'
          fi ;;
        *) printf '%s\n' '{"Status":"Success","ResponseCode":0,"StandardOutputContent":"gang 1.2.3\n"}' ;;
      esac ;;
    '--region region-1 elbv2 describe-target-groups --target-group-arns '*)
      local arn=$6 port=443 target_type=instance
      if [[ $arn == arn:three ]]; then port=9090; fi
      if [[ $CASE == wrong_target_type ]]; then target_type=ip; fi
      if [[ $CASE == wrong_group_port && $arn == arn:three ]]; then port=443; fi
      printf '{"TargetGroups":[{"TargetGroupArn":"%s","TargetType":"%s","Port":%s}]}\n' "$arn" "$target_type" "$port" ;;
    '--region region-1 autoscaling describe-auto-scaling-groups --auto-scaling-group-names capacity --output json')
      local active_version=7 spare_version=7 active_id=i-one template_version=7 spare_id=i-spare
      if [[ $CASE == stale_active ]]; then active_version=6; fi
      if [[ $CASE == stale_spare || ( $CASE == refresh_spare && ! -e $PENDING_MARKER-capacity ) ]]; then
        spare_version=6
        if [[ $CASE == refresh_spare ]]; then : >"$PENDING_MARKER-capacity"; fi
      fi
      if [[ $CASE == missing_capacity_member ]]; then active_id=i-other; fi
      if [[ $CASE == duplicate_capacity_member ]]; then spare_id=i-one; fi
      if [[ $CASE == symbolic_template_version ]]; then template_version="\$Latest"; fi
      if [[ $CASE == capacity_read_failure ]]; then return 1; fi
      printf '{"AutoScalingGroups":[{"AutoScalingGroupName":"capacity","DesiredCapacity":2,"LaunchTemplate":{"LaunchTemplateId":"lt-one","Version":"%s"},"Instances":[{"InstanceId":"%s","HealthStatus":"Healthy","LifecycleState":"InService","LaunchTemplate":{"LaunchTemplateId":"lt-one","Version":"%s"}},{"InstanceId":"%s","HealthStatus":"Healthy","LifecycleState":"InService","LaunchTemplate":{"LaunchTemplateId":"lt-one","Version":"%s"}}]}]}\n' "$template_version" "$active_id" "$active_version" "$spare_id" "$spare_version" ;;
    '--region region-1 elbv2 describe-target-health --target-group-arn '*)
      local state=healthy port=443 id=i-one
      if [[ $* == *arn:three* ]]; then port=9090; fi
      if [[ $CASE == unhealthy || $CASE == boundary_target ]]; then state=unhealthy; fi
      if [[ $CASE == second_target_unhealthy && $* == *arn:two* ]]; then state=unhealthy; fi
      if [[ $CASE == wrong_target_id ]]; then id=i-spare; fi
      if [[ $CASE == wrong_target_port && $* == *arn:three* ]]; then port=443; fi
      if [[ $CASE == registered_spare ]]; then
        printf '{"TargetHealthDescriptions":[{"Target":{"Id":"i-one","Port":%s},"TargetHealth":{"State":"healthy"}},{"Target":{"Id":"i-spare","Port":%s},"TargetHealth":{"State":"healthy"}}]}\n' "$port" "$port"
      elif [[ $CASE == duplicate_target ]]; then
        printf '{"TargetHealthDescriptions":[{"Target":{"Id":"i-one","Port":%s},"TargetHealth":{"State":"healthy"}},{"Target":{"Id":"i-one","Port":%s},"TargetHealth":{"State":"healthy"}}]}\n' "$port" "$port"
      else
        printf '{"TargetHealthDescriptions":[{"Target":{"Id":"%s","Port":%s},"TargetHealth":{"State":"%s"}}]}\n' "$id" "$port" "$state"
      fi ;;
    *) return 1 ;;
  esac
}
gang() {
  if [[ $* == get ]]; then
    jq -e '.uri == "https://gang.example.com/"' >/dev/null ||
      { echo 'gang get: expected the request uri https://gang.example.com/' >&2; return 1; }
    if [[ $CASE == worker_no_credentials ]]; then return 1; fi
    if [[ $CASE == worker_transient_credentials && $(<"$CLOCK") == 0 ]]; then return 1; fi
    echo '{"headers":{"authorization":["Bearer fixture-secret-token"]}}'
    return
  fi
  [[ $1 == ca-pin && $2 == --config && $(<"$3") == 'fixture config' ]] || return 1
  if [[ $CASE == wrong_pin ]]; then echo sha256:wrong; else echo sha256:fixture; fi
}
openssl() {
  case "$*" in
    x509\ -in\ */ca-response.pem\ -out\ */ca.pem)
      [[ $(<"$3") == 'fixture certificate plus untrusted trailing chain' ]] || return 1
      printf '%s\n' 'fixture certificate' >"$5" ;;
    x509\ -in\ */ca.pem\ -pubkey\ -noout) echo public-key ;;
    'pkey -pubin -outform DER') cat >/dev/null; echo der ;;
    'dgst -sha256 -r') cat >/dev/null; echo 'fixture *stdin' ;;
    *) return 1 ;;
  esac
}
worker_state() {
  local now stale=2 first=10000 overall=20000 ids='["i-first"]' stalled=null version=8 second_stale=0 second_first=10000 second_ids='[]'
  now=$(<"$CLOCK")
  case $CASE in
    worker_zero) stale=0; first=0; overall=0 ;;
    worker_zero_completed) stale=0 ;;
    worker_zero_before_attestation) if (( now > 0 )); then stale=0; fi ;;
    worker_zero_after_attestation)
      if [[ -e $PENDING_MARKER-state-read ]]; then stale=0; else : >"$PENDING_MARKER-state-read"; fi ;;
    worker_zero_wrong_attestation)
      if [[ -e $PENDING_MARKER-state-read ]]; then stale=0; ids='["i-other"]'; else : >"$PENDING_MARKER-state-read"; fi ;;
    worker_first_timeout) ids='[]' ;;
    worker_elapsed) overall=0 ;;
    worker_stalled) stalled='{"reason":"DRAIN_STALLED","instance":"instances/i-first"}' ;;
    worker_unbound) stalled='{"reason":"UNBOUND_WORKER","instance":"instances/i-first"}' ;;
    worker_removal_stalled) stalled='{"reason":"REMOVAL_STALLED","instance":"instances/i-first"}' ;;
    worker_replaced) if (( now > 0 )); then ids='["i-next"]'; fi ;;
    worker_follow|worker_late_follow|sqlite_worker) if (( now >= 15 )); then stale=0; fi ;;
    worker_missing) echo '{"fleets":[]}'; return ;;
    worker_initial_wait) if (( now == 0 )); then echo '{"fleets":[]}'; return; fi ;;
    worker_groups) second_stale=1; second_ids='["i-second"]' ;;
    worker_parallel) first=20000; ids='[]'; second_stale=1; second_first=4000; second_ids='["i-second"]'; if (( now >= 8 )); then ids='["i-first"]'; fi ;;
    worker_generation) if (( now > 0 )); then version=9; ids='["i-next"]'; fi ;;
    worker_preapply_zero) if (( now == 0 )); then version=7; stale=0; fi ;;
  esac
  jq -nc --argjson version "$version" --argjson stale "$stale" --argjson first "$first" --argjson overall "$overall" \
    --argjson ids "$ids" --argjson stalled "$stalled" --argjson second_stale "$second_stale" --argjson second_first "$second_first" --argjson second_ids "$second_ids" '
    def timestamp: (. / 1000 | strftime("%Y-%m-%dT%H:%M:%S.000Z"));
    def fleet($name; $gen; $count; $start; $workers; $stall): {name: ("fleets/" + $name), rollout: {
      generation: $gen, stale: $count, deadlineTime: ($overall | timestamp), replacementRequired: ($start > 0),
      firstReplacementDeadlineTime: ($start | timestamp), currentInstances: ($workers | map("instances/" + .)), stalled: $stall}};
    {fleets: [fleet("worker-one"; {"worker-one": {id: "lt-one", version: $version}}; $stale; $first; $ids; $stalled),
      fleet("worker-two"; {"worker-two": {id: "lt-two", version: 9}}; 0; 0; []; null),
      (if $second_first == 4000 then fleet("worker-two"; {"worker-two": {id: "lt-two", version: 9}}; $second_stale; $second_first; $second_ids; null)
       else fleet("worker-two-on-demand"; {"worker-two": {id: "lt-two", version: 9}, "worker-two-on-demand": {id: "lt-two", version: 9}}; $second_stale; $second_first; $second_ids; null) end)]
      | if $second_first == 4000 then del(.[1]) else . end}'
}
curl() {
  if [[ $* == *'/v1/state' ]]; then
    printf '%s\n' "$*" >>"$CURL_CALLS"
    [[ $* != *fixture-secret-token* && $* != *--insecure* && $* == "--disable --fail --silent --show-error --proto =https --max-time "* ]] || return 1
    shift 8
    if [[ $CASE == sqlite_worker ]]; then
      [[ $1 == --cacert && $(<"$2") == 'fixture certificate' && $3 == --capath && $4 == "${2%/*}" ]] || return 1
      shift 4
    fi
    [[ $# == 7 && $1 == --write-out && $2 == '%{http_code}' ]] || return 1
    shift 2
    [[ $1 == --header && $2 == @- && $3 == --output && $5 == https://gang.example.com/v1/state ]] || return 1
    local header
    IFS= read -r header && [[ $header == 'Authorization: Bearer fixture-secret-token' ]] || return 1
    if [[ $CASE == worker_denied ]]; then printf 403; return 22; fi
    if [[ $CASE == worker_transient && ! -e $PENDING_MARKER-transient ]]; then
      : >"$PENDING_MARKER-transient"; printf 503; return 22
    fi
    if [[ $CASE == worker_confirm_after_first && $(<"$CLOCK") -ge 10 && ! -e $PENDING_MARKER-transient ]]; then
      : >"$PENDING_MARKER-transient"; printf 503; return 22
    fi
    worker_state >"$4"
    printf 200
    return 0
  fi
  [[ ${1-} == --fail && ${2-} == --silent && ${3-} == --show-error && ${4-} == --connect-timeout && ${5-} == 10 && ${6-} == --max-time && ${7-} == 20 && ${8-} == --retry && ${9-} == 12 && ${10-} == --retry-delay && ${11-} == 5 && ${12-} == --retry-all-errors && ${13-} == --retry-max-time && ${14-} == 120 ]] || return 1
  local trusted=0
  shift 14
  printf '%s\n' "$*" >>"$CURL_CALLS"
  if [[ ${1-} == --insecure ]]; then
    [[ $# == 2 && $2 == https://gang.example.com/v1/server ]] || return 1
    echo '{"caCertificate":"fixture certificate plus untrusted trailing chain","version":"ignored"}'; return
  fi
  if [[ ${1-} == --cacert ]]; then
    trusted=1
    [[ $(<"$2") == 'fixture certificate' && $3 == --capath && $4 == "${2%/*}" ]] || return 1
    shift 4
  fi
  if [[ $CASE == sqlite && $trusted != 1 ]]; then return 1; fi
  [[ $# == 1 && $1 == https://gang.example.com/v1/server ]] || return 1
  case $CASE in wrong) echo '{"version":"0.0.0"}' ;; no_version) echo '{}' ;; http_failure) return 1 ;; *) echo '{"version":"1.2.3"}' ;; esac
}
date() {
  if [[ $* == +%s%3N && $CASE == worker_confirm_after_first && -e $PENDING_MARKER-attested ]]; then
    rm "$PENDING_MARKER-attested"
    printf '%s\n' 9000
    echo 10 >"$CLOCK"
    return 0
  fi
  case $* in
    +%s) cat "$CLOCK" ;;
    +%s%3N) printf '%s000\n' "$(<"$CLOCK")" ;;
    *) return 1 ;;
  esac
}
sleep() {
  printf '%s\n' "$1" >>"$SLEEPS"
  local now
  now=$(<"$CLOCK")
  case $CASE in
    unhealthy|task_unhealthy|second_target_unhealthy|old_task_definition|rollout_failed|missingtask|missing_task_host|missing_instance|failed_instance|missing_ec2_id|wrong_instance_arn|duplicate_instance|duplicate_task_host|duplicate_ec2_host|wrong_target_id|wrong_target_port|registered_spare|duplicate_target|stale_active|stale_spare|missing_capacity_member|duplicate_capacity_member|symbolic_template_version) now=$((now + 3061)) ;;
    *) local seconds=${1%%.*}; now=$((now + seconds)) ;;
  esac
  echo "$now" >"$CLOCK"
}
export -f tofu aws gang openssl curl worker_state sleep date timeout
for CASE in healthy long_rollout invalid_stop_timeout task_unhealthy task_health_missing spare_capacity stale_active stale_spare refresh_spare missing_capacity_member duplicate_capacity_member symbolic_template_version capacity_read_failure sqlite sqlite_lb wrong_pin wrong no_version http_failure unhealthy second_target_unhealthy old_task_definition controller_terminating missing aws_failure rollout_failed missingtask listfail missing_task_host missing_instance failed_instance missing_ec2_id wrong_instance_arn duplicate_instance duplicate_task_host duplicate_ec2_host instance_read_failure wrong_target_type wrong_group_port wrong_target_id wrong_target_port registered_spare duplicate_target boundary_rollout boundary_controller boundary_target throttle_rollout throttle_controller throttle_instance throttle_capacity throttle_target global_exhaust expired permanent late cli_timeout; do
  : >"$CALLS"
  : >"$GITHUB_OUTPUT"
  : >"$CURL_CALLS"
  echo 0 >"$CLOCK"
  echo 0 >"$ATTEMPTS"
  : >"$SLEEPS"
  : >"$TIMEOUTS"
  rm -f "$PENDING_MARKER"-*
  status=0
  (cd "$scratch" && bash --noprofile --norc -euo pipefail "$scratch/step") >"$scratch/out" 2>&1 || status=$?
  case $CASE in healthy|long_rollout|task_health_missing|spare_capacity|refresh_spare|sqlite|sqlite_lb|controller_terminating|throttle_*) [[ $status == 0 ]] ;; *) [[ $status != 0 ]] ;; esac
  case $CASE in
    long_rollout) [[ $(<"$CLOCK") -ge 2505 ]] && grep -Fx 3060 "$TIMEOUTS" >/dev/null ;;
    invalid_stop_timeout) grep -F '::error::invalid controller stop timeout' "$scratch/out" >/dev/null && [[ ! -s $CALLS ]] ;;
    healthy|spare_capacity)
      [[ $(<"$GITHUB_OUTPUT") == $'server=https://gang.example.com\nca-pin=' ]]
      ! grep -E -- 'ssm |worker-' "$CALLS" >/dev/null
      grep -Fx -- '--region region-1 ecs describe-services --cluster cluster --services controller --output json' "$CALLS" >/dev/null
      grep -Fx -- '--region region-1 ecs list-tasks --cluster cluster --service-name controller --desired-status RUNNING --output json' "$CALLS" >/dev/null
      grep -Fx -- '--region region-1 ecs describe-tasks --cluster cluster --tasks task-one --output json' "$CALLS" >/dev/null
      grep -Fx -- '--region region-1 ecs describe-container-instances --cluster cluster --container-instances container-one --output json' "$CALLS" >/dev/null
      grep -Fx -- '--region region-1 elbv2 describe-target-health --target-group-arn arn:one --output json' "$CALLS" >/dev/null
      grep -Fx -- '--region region-1 elbv2 describe-target-health --target-group-arn arn:two --output json' "$CALLS" >/dev/null
      grep -Fx -- '--region region-1 elbv2 describe-target-health --target-group-arn arn:three --output json' "$CALLS" >/dev/null
      grep -Fx -- '--region region-1 autoscaling describe-auto-scaling-groups --auto-scaling-group-names capacity --output json' "$CALLS" >/dev/null
      ! grep -F -- 'describe-instance-refreshes' "$CALLS" >/dev/null ;;
    sqlite) [[ ! -s $CALLS && $(<"$GITHUB_OUTPUT") == $'server=https://gang.example.com\nca-pin=sha256:fixture' ]] ;;
    unhealthy|boundary_target)
      grep -F '::error::controller targets did not reach healthy readiness in arn:one' "$scratch/out" >/dev/null
      grep -F '"State":"unhealthy"' "$scratch/out" >/dev/null ;;
    second_target_unhealthy)
      grep -F -- 'describe-target-health --target-group-arn arn:one' "$CALLS" >/dev/null
      grep -F -- 'describe-target-health --target-group-arn arn:two' "$CALLS" >/dev/null
      grep -F '::error::controller targets did not reach healthy readiness in arn:two' "$scratch/out" >/dev/null ;;
    old_task_definition|task_unhealthy|boundary_controller|missingtask|missing_task_host|missing_instance|failed_instance|missing_ec2_id|wrong_instance_arn|duplicate_instance|duplicate_task_host|duplicate_ec2_host)
      grep -F '::error::controller ECS tasks did not reach current-revision readiness' "$scratch/out" >/dev/null ;;
    stale_active|stale_spare|missing_capacity_member|duplicate_capacity_member|symbolic_template_version) grep -F '::error::controller capacity did not reach current launch template readiness' "$scratch/out" >/dev/null ;;
    capacity_read_failure) grep -F '::error::failed to describe controller capacity Auto Scaling group' "$scratch/out" >/dev/null ;;
    refresh_spare) [[ -e $PENDING_MARKER-capacity && $(grep -c -- 'describe-auto-scaling-groups --auto-scaling-group-names capacity' "$CALLS") -eq 2 ]] ;;
    instance_read_failure) grep -F '::error::failed to describe controller ECS container instances' "$scratch/out" >/dev/null ;;
    wrong_target_type|wrong_group_port) grep -F '::error::unexpected controller target group type or port' "$scratch/out" >/dev/null ;;
    wrong_target_id|wrong_target_port|registered_spare|duplicate_target) grep -F '::error::controller targets did not reach healthy readiness' "$scratch/out" >/dev/null ;;
    wrong_pin) grep -F 'controller CA pin mismatch' "$scratch/out" >/dev/null && [[ $(wc -l <"$CURL_CALLS") -eq 1 ]] ;;
    aws_failure) grep -F '::error::failed to describe controller ECS service' "$scratch/out" >/dev/null ;;
    listfail) grep -F '::error::failed to list controller ECS tasks' "$scratch/out" >/dev/null ;;
    rollout_failed) grep -F '::error::controller ECS service deployment failed' "$scratch/out" >/dev/null ;;
    boundary_rollout) grep -F '::error::controller ECS service deployment did not become ready' "$scratch/out" >/dev/null ;;
    wrong) grep -F 'server version mismatch: expected 1.2.3, observed 0.0.0' "$scratch/out" >/dev/null ;;
    no_version) grep -F 'server response has no version' "$scratch/out" >/dev/null ;;
    http_failure) grep -F 'failed to query server version' "$scratch/out" >/dev/null ;;
    controller_terminating) [[ -e $PENDING_MARKER-controller ]] ;;
    throttle_*)
      [[ $(<"$ATTEMPTS") == 8 ]]
      [[ $(<"$TIMEOUTS") == *$'3060\n3059\n3057\n3053\n3045\n3029\n2999\n2969'* ]]
      [[ $(<"$SLEEPS") == $'1\n2\n4\n8\n16\n30\n30' ]]
      grep -F 'fixture throttle' "$scratch/out" >/dev/null
      ! grep -F 'partial output from failed AWS request' "$scratch/out" >/dev/null ;;
    global_exhaust)
      [[ $(<"$ATTEMPTS") -gt 7 ]]
      [[ $(<"$SLEEPS") == $'1\n2\n4\n8\n16\n30\n30'* ]]
      grep -F 'fixture throttle' "$scratch/out" >/dev/null
      [[ $(<"$CLOCK") -lt 3060 ]]
      ! grep -F 'partial output from failed AWS request' "$scratch/out" >/dev/null ;;
    expired)
      [[ $(<"$ATTEMPTS") == 1 && ! -s $SLEEPS ]]
      grep -F 'An error occurred (Throttling) when calling the operation: expired throttle' "$scratch/out" >/dev/null ;;
    permanent)
      [[ $(<"$ATTEMPTS") == 1 && ! -s $SLEEPS ]]
      grep -F 'An error occurred (AccessDenied) when calling the operation: fixture denied' "$scratch/out" >/dev/null ;;
    cli_timeout)
      [[ ! -s $SLEEPS ]]
      grep -F 'fixture CLI timed out' "$scratch/out" >/dev/null
      grep -F 'AWS read deadline expired' "$scratch/out" >/dev/null ;;
    late)
      [[ $(<"$ATTEMPTS") == 1 && ! -s $SLEEPS ]]
      grep -F 'AWS read deadline expired' "$scratch/out" >/dev/null ;;
  esac
  case $CASE in
    boundary_rollout) expected_calls=1 ;;
    boundary_controller) expected_calls=3 ;;
    boundary_target) expected_calls=7 ;;
    *) continue ;;
  esac
  [[ $(<"$SLEEPS") == 3 && $(wc -l <"$TIMEOUTS") -eq $expected_calls ]]
  [[ $(<"$CLOCK") == 3060 ]]
done

export GANG_SSM_PROBE_TIMEOUT_SECONDS=4
for CASE in worker_zero worker_zero_completed worker_zero_before_attestation worker_zero_after_attestation worker_zero_wrong_attestation worker_confirm_after_first worker_first_timeout worker_elapsed worker_stalled worker_unbound worker_removal_stalled worker_deferred worker_follow worker_follow_timeout worker_missing worker_initial_wait worker_pending worker_replaced worker_groups worker_parallel worker_generation worker_registration worker_bad_version worker_late_bad_version worker_denied worker_no_credentials worker_transient_credentials sqlite_worker worker_late_hosted worker_late_follow worker_preapply_zero worker_transient; do
  : >"$CALLS"
  : >"$CURL_CALLS"
  : >"$SLEEPS"
  : >"$TIMEOUTS"
  echo 0 >"$CLOCK"
  case $CASE in worker_late_hosted|worker_late_follow|worker_late_bad_version) echo 11 >"$CLOCK" ;; esac
  if [[ $CASE == worker_confirm_after_first ]]; then echo 9 >"$CLOCK"; fi
  rm -f "$PENDING_MARKER"-*
  step="$scratch/worker-step"
  case $CASE in
    worker_zero_completed|worker_first_timeout|worker_follow|worker_follow_timeout|worker_generation|worker_late_follow|sqlite_worker)
      printf '%s\n' '.gang/infra/scripts/verify-deployment.sh --follow-workers' >"$scratch/follow-step"
      step="$scratch/follow-step" ;;
  esac
  status=0
  (cd "$scratch" && bash --noprofile --norc -euo pipefail "$step") >"$scratch/out" 2>&1 || status=$?
  if grep -F 'fixture-secret-token' "$scratch/out" "$CURL_CALLS" >/dev/null || grep -E 'autoscaling|ecs |elbv2' "$CALLS" >/dev/null; then
    echo "unexpected token or controller query: $CASE" >&2; exit 1
  fi
  case $CASE in
    worker_first_timeout)
      [[ $status != 0 && $(<"$CLOCK") == 10 ]]
      grep -F 'first replacement did not complete' "$scratch/out" >/dev/null ;;
    worker_generation)
      [[ $status != 0 && $(<"$CLOCK") == 5 ]]
      grep -F 'worker rollout generation changed during verification' "$scratch/out" >/dev/null
      ! grep -F -- '--instance-ids i-next ' "$CALLS" >/dev/null ;;
    worker_elapsed|worker_follow_timeout)
      [[ $status != 0 ]]
      grep -F 'worker rollout deadline elapsed for fleets/worker-one' "$scratch/out" >/dev/null
      if [[ $CASE != worker_elapsed ]]; then [[ $(<"$CLOCK") == 20 ]]; fi ;;
    worker_bad_version|worker_late_bad_version)
      [[ $status != 0 && -s $CALLS ]]
      grep -F 'worker attestation deadline elapsed for fleets/worker-one' "$scratch/out" >/dev/null
      if [[ $CASE == worker_bad_version ]]; then [[ $(<"$CLOCK") == 10 ]]; else [[ $(<"$CLOCK") == 15 ]]; fi ;;
    worker_stalled|worker_unbound|worker_removal_stalled)
      [[ $status != 0 && ! -s $CALLS ]]
      case $CASE in
        worker_stalled) reason=DRAIN_STALLED ;;
        worker_unbound) reason=UNBOUND_WORKER ;;
        worker_removal_stalled) reason=REMOVAL_STALLED ;;
      esac
      grep -F "worker rollout stalled for fleets/worker-one: {\"reason\":\"$reason\",\"instance\":\"instances/i-first\"}" "$scratch/out" >/dev/null ;;
    worker_missing)
      [[ $status != 0 && $(<"$CLOCK") == 60 && ! -s $CALLS ]]
      grep -F 'missing rollout state for an expected worker fleet' "$scratch/out" >/dev/null ;;
    worker_denied)
      [[ $status != 0 && ! -s $CALLS && $(wc -l <"$CURL_CALLS") -eq 1 ]]
      grep -F 'failed authenticated GET /v1/state' "$scratch/out" >/dev/null ;;
    worker_no_credentials)
      [[ $status != 0 && ! -s $CALLS && ! -s $CURL_CALLS && -s $SLEEPS && $(<"$CLOCK") -lt 60 ]]
      grep -F 'failed to obtain Gang credentials' "$scratch/out" >/dev/null ;;
    *)
      if (( status != 0 )); then cat "$scratch/out" >&2; echo "$CASE failed" >&2; exit 1; fi ;;
  esac
  case $CASE in
    worker_zero|worker_zero_completed) [[ ! -s $CALLS && ! -s $SLEEPS && $(grep -c 'stale=0' "$scratch/out") == 2 ]] ;;
    worker_zero_after_attestation|worker_zero_before_attestation|worker_zero_wrong_attestation)
      if [[ $CASE == worker_zero_after_attestation ]]; then [[ ! -s $SLEEPS ]]; fi
      if [[ $CASE == worker_zero_wrong_attestation ]]; then
        grep -F -- '--instance-ids i-other ' "$CALLS" >/dev/null
      fi
      grep -F 'Worker rollout fleets/worker-one: stale=0' "$scratch/out" >/dev/null ;;
    worker_deferred)
      [[ ! -s $SLEEPS && $(grep -c 'ssm send-command' "$CALLS") == 1 && $(wc -l <"$CURL_CALLS") -eq 2 ]]
      grep -F 'Worker rollout in progress for fleets/worker-one: stale=2 deadline=1970-01-01T00:00:20.000Z' "$scratch/out" >/dev/null ;;
    worker_confirm_after_first)
      [[ $(<"$CLOCK") == 11 && $(wc -l <"$CURL_CALLS") -eq 3 ]]
      grep -F 'Worker rollout in progress for fleets/worker-one' "$scratch/out" >/dev/null ;;
    worker_follow|sqlite_worker)
      [[ $(<"$CLOCK") == 15 && $(grep -c 'ssm send-command' "$CALLS") == 1 ]]
      grep -F 'Worker rollout fleets/worker-one: stale=0' "$scratch/out" >/dev/null
      ! grep -F 'rollout in progress' "$scratch/out" >/dev/null ;;
    worker_initial_wait) [[ $(<"$CLOCK") == 5 ]] ;;
    worker_pending) [[ $(<"$CLOCK") == 5 && $(grep -c 'ssm send-command' "$CALLS") == 1 ]] ;;
    worker_replaced)
      [[ $(grep -c 'ssm get-command-invocation .*i-first ' "$CALLS") == 1 ]]
      grep -F -- '--instance-ids i-next ' "$CALLS" >/dev/null ;;
    worker_groups)
      [[ $(grep -c 'rollout in progress' "$scratch/out") == 2 ]]
      grep -F 'rollout in progress for fleets/worker-two-on-demand' "$scratch/out" >/dev/null
      [[ $(grep -c -- '--instance-ids i-first ' "$CALLS") == 1 ]] ;;
    worker_parallel)
      [[ $(<"$CLOCK") == 10 ]]
      [[ $(sed -n '1p' "$CALLS") == *'--instance-ids i-second '* ]]
      grep -F -- '--instance-ids i-first ' "$CALLS" >/dev/null ;;
    worker_registration) [[ $(<"$CLOCK") == 5 && $(grep -c 'ssm send-command' "$CALLS") == 2 ]] ;;
    worker_late_hosted|worker_late_follow|worker_preapply_zero|worker_transient|worker_transient_credentials)
      [[ $(grep -c 'ssm send-command' "$CALLS") == 1 ]]
      case $CASE in
        worker_late_follow) grep -F 'Worker rollout fleets/worker-one: stale=0' "$scratch/out" >/dev/null ;;
        worker_preapply_zero) [[ $(<"$CLOCK") == 5 ]] ;;
        worker_transient|worker_transient_credentials) [[ $(<"$CLOCK") == 1 ]] ;;
        *) [[ $(<"$CLOCK") == 11 ]] ;;
      esac ;;
  esac
done
