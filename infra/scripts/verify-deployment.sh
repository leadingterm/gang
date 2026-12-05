#!/usr/bin/env bash
set -euo pipefail

mode=${1:-}
case $mode in
  ''|--controller-only|--workers-only|--follow-workers) [[ $# -le 1 ]] || exit 2 ;;
  *) echo 'usage: verify-deployment.sh [--controller-only|--workers-only|--follow-workers]' >&2; exit 2 ;;
esac

tag=${GANG_RELEASE_TAG:-}
if [[ -n $tag ]]; then
  if [[ ! $tag =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
    echo '::error::invalid release tag' >&2
    exit 1
  fi
  expected=${tag#v}
else
  ref=${GANG_WORKFLOW_REF:-}
  if [[ $ref != *@refs/tags/v* || ${ref##*@refs/tags/v} == '' ]]; then
    echo '::error::deploy workflow must be pinned to a version tag' >&2
    exit 1
  fi
  expected=${ref##*@refs/tags/v}
fi
gang=$(tofu -chdir="${ROOT:-.}" output -json gang)
endpoint=$(jq -er '.endpoint | select(type == "string" and test("\\Ahttps://[^[:space:]]+\\z"))' <<<"$gang") || { echo '::error::verification requires an HTTPS endpoint' >&2; exit 1; }
region=$(jq -er '.region | select(type == "string" and length > 0)' <<<"$gang")
targets=$(jq -er '.controller_target_group_arns | select(type == "array" and all(.[]; type == "string" and length > 0)) | join("\n")' <<<"$gang")
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT

aws_throttled() {
  grep -Eq 'An error occurred \((Throttling|ThrottlingException|RequestLimitExceeded|TooManyRequestsException|RequestThrottled)\) when calling' "$dir/aws-error"
}

# Retry only AWS throttling errors, without extending the caller's deadline.
aws_read() {
  local end=$1 remaining delay=1 status now
  shift
  while :; do
    now=$(date +%s)
    remaining=$((end - now))
    if (( remaining <= 0 )); then
      echo '::error::AWS read deadline expired' >&2
      return 124
    fi
    if AWS_RETRY_MODE=standard AWS_MAX_ATTEMPTS=3 timeout --signal=KILL "$remaining" aws --cli-connect-timeout "$remaining" --cli-read-timeout "$remaining" "$@" >"$dir/aws-output" 2>"$dir/aws-error"; then
      cat "$dir/aws-error" >&2
      now=$(date +%s)
      if (( now >= end )); then
        echo '::error::AWS read deadline expired' >&2
        return 124
      fi
      cat "$dir/aws-output"
      return 0
    else
      status=$?
    fi
    cat "$dir/aws-error" >&2
    if (( status == 124 || status == 137 )); then
      echo '::error::AWS read deadline expired' >&2
      return "$status"
    fi
    if ! aws_throttled; then
      return "$status"
    fi
    now=$(date +%s)
    remaining=$((end - now))
    if (( remaining <= delay )); then
      return "$status"
    fi
    sleep "$delay"
    if (( delay < 30 )); then
      delay=$((delay * 2))
      if (( delay > 30 )); then delay=30; fi
    fi
  done
}

# Sleep only while there is time for another readiness read.
readiness_sleep() {
  local end=$1 remaining
  remaining=$((end - $(date +%s)))
  if (( remaining > 0 )); then sleep "$((remaining < 5 ? remaining : 5))"; fi
  (( $(date +%s) < end ))
}

if [[ $mode != --workers-only && $mode != --follow-workers ]]; then
  service=$(jq -er 'if has("controller_service_name") then .controller_service_name // "" else error("missing controller service") end' <<<"$gang")
  cluster=$(jq -er 'if has("controller_cluster_name") then .controller_cluster_name // "" else error("missing controller cluster") end' <<<"$gang")
  task_definition=$(jq -er 'if has("controller_task_definition_arn") then .controller_task_definition_arn // "" else error("missing controller task definition") end' <<<"$gang")
  capacity_asg=$(jq -er 'if has("controller_capacity_asg_name") then .controller_capacity_asg_name // "" else error("missing controller capacity ASG") end' <<<"$gang")
  wait_seconds=2400
  if [[ -n $service ]]; then
    stop_timeout=$(jq -er '.controller_stop_timeout_seconds | select(type == "number" and . > 0 and floor == .)' <<<"$gang") || { echo '::error::invalid controller stop timeout' >&2; exit 1; }
    if (( stop_timeout + 600 > wait_seconds )); then wait_seconds=$((stop_timeout + 600)); fi
  fi
  deadline=$(($(date +%s) + wait_seconds))

  if [[ -n $service ]]; then
    [[ -n $cluster && -n $task_definition && -n $capacity_asg ]] || { echo '::error::incomplete controller ECS outputs' >&2; exit 1; }
    controller_count=$(jq -er '.controller_count | select(type == "number" and . > 0 and floor == .)' <<<"$gang")
    while :; do
      if ! service_description=$(aws_read "$deadline" --region "$region" ecs describe-services --cluster "$cluster" --services "$service" --output json); then
        echo '::error::failed to describe controller ECS service' >&2; exit 1
      fi
      if jq -e --arg definition "$task_definition" --argjson count "$controller_count" '
        (.failures | type == "array" and length == 0) and
        (.services | type == "array" and length == 1 and
          (.[0] | .status == "ACTIVE" and .taskDefinition == $definition and
            .desiredCount == $count and .runningCount == $count and .pendingCount == 0 and
            ([.deployments[]? | select(.status == "PRIMARY")] | length == 1 and
              .[0].rolloutState == "COMPLETED" and .[0].taskDefinition == $definition)))
      ' <<<"$service_description" >/dev/null; then break; fi
      if jq -e 'any(.services[]?.deployments[]?; .status == "PRIMARY" and .rolloutState == "FAILED")' <<<"$service_description" >/dev/null; then
        printf '%s\n' "$service_description" >&2
        echo '::error::controller ECS service deployment failed' >&2; exit 1
      fi
      if ! readiness_sleep "$deadline"; then
        printf '%s\n' "$service_description" >&2
        echo '::error::controller ECS service deployment did not become ready' >&2; exit 1
      fi
    done
    while :; do
      if ! task_list=$(aws_read "$deadline" --region "$region" ecs list-tasks --cluster "$cluster" --service-name "$service" --desired-status RUNNING --output json); then
        echo '::error::failed to list controller ECS tasks' >&2; exit 1
      fi
      if task_arns=$(jq -er --argjson count "$controller_count" '
        .taskArns | select(type == "array" and length == $count and all(.[]; type == "string" and length > 0) and length == (unique | length)) | .[]
      ' <<<"$task_list"); then
        task_array=()
        while IFS= read -r task_arn; do task_array+=("$task_arn"); done <<<"$task_arns"
        : >"$dir/controller-tasks"
        for ((offset = 0; offset < ${#task_array[@]}; offset += 100)); do
          if ! task_description=$(aws_read "$deadline" --region "$region" ecs describe-tasks --cluster "$cluster" --tasks "${task_array[@]:offset:100}" --output json); then
            echo '::error::failed to describe controller ECS tasks' >&2; exit 1
          fi
          printf '%s\n' "$task_description" >>"$dir/controller-tasks"
        done
        if container_instances=$(jq -ser --arg definition "$task_definition" --argjson count "$controller_count" --argjson arns "$(jq -Rsc 'split("\n") | map(select(length > 0)) | sort' <<<"$task_arns")" '
          select(all(.[]; (.failures | type == "array" and length == 0) and (.tasks | type == "array")))
          | [.[].tasks[]] | select(length == $count and ([.[].taskArn] | sort) == $arns)
          | select(all(.[]; .lastStatus == "RUNNING" and .taskDefinitionArn == $definition and
              (.healthStatus == null or .healthStatus == "UNKNOWN" or .healthStatus == "HEALTHY")))
          | [.[].containerInstanceArn]
          | select(length == $count and all(.[]; type == "string" and length > 0) and length == (unique | length)) | sort | .[]
        ' "$dir/controller-tasks"); then
          instance_array=()
          while IFS= read -r instance_arn; do instance_array+=("$instance_arn"); done <<<"$container_instances"
          : >"$dir/controller-instances"
          for ((offset = 0; offset < ${#instance_array[@]}; offset += 100)); do
            if ! instance_description=$(aws_read "$deadline" --region "$region" ecs describe-container-instances --cluster "$cluster" --container-instances "${instance_array[@]:offset:100}" --output json); then
              echo '::error::failed to describe controller ECS container instances' >&2; exit 1
            fi
            printf '%s\n' "$instance_description" >>"$dir/controller-instances"
          done
          if controller_ids=$(jq -sec --argjson count "$controller_count" --argjson arns "$(jq -Rsc 'split("\n") | map(select(length > 0)) | sort' <<<"$container_instances")" '
            select(all(.[]; (.failures | type == "array" and length == 0) and (.containerInstances | type == "array")))
            | [.[].containerInstances[]]
            | select(length == $count and ([.[].containerInstanceArn] | sort) == $arns)
            | [.[].ec2InstanceId]
            | select(length == $count and all(.[]; type == "string" and test("^i-[A-Za-z0-9]+$")) and length == (unique | length)) | sort
          ' "$dir/controller-instances"); then break; fi
        fi
      fi
      if ! readiness_sleep "$deadline"; then
        echo '::error::controller ECS tasks did not reach current-revision readiness' >&2; exit 1
      fi
    done
    min_reservation_percent=80
    if ! capacity_failures=$(jq -rn --slurpfile task_pages "$dir/controller-tasks" --slurpfile instance_pages "$dir/controller-instances" --argjson count "$controller_count" --argjson min_pct "$min_reservation_percent" '
      ([$task_pages[].tasks[]]) as $tasks
      | ([$instance_pages[].containerInstances[]] | map({(.containerInstanceArn): .}) | add // {}) as $instances
      | if ($tasks | length) != $count then
          error("unexpected controller task count")
        else
          [
            $tasks[]
            | ($instances[.containerInstanceArn] // null) as $host
            # In ECS on Linux, task-level cpu sets the cgroup quota (omitted = uncapped); container cpu is only shares.
            | (.cpu | tonumber? // null) as $task_cpu
            # Task and container memory are hard cgroup limits; omitting one inherits the other.
            | (.memory | tonumber? // null) as $task_mem
            | ([.containers[]? | select(.name == "controller") | (.memory | tonumber? // null)][0] // null) as $container_mem
            | ([$task_mem, $container_mem] | map(select(. != null and . > 0)) | min // null) as $effective_mem
            | ([$host.registeredResources[]? | select(.name == "CPU") | (.integerValue | tonumber? // 0)][0] // 0) as $host_cpu
            | ([$host.registeredResources[]? | select(.name == "MEMORY") | (.integerValue | tonumber? // 0)][0] // 0) as $host_mem
            | select(
                $host == null or
                $host_cpu <= 0 or $host_mem <= 0 or
                ($task_cpu != null and $task_cpu > 0 and ($task_cpu * 100) < ($host_cpu * $min_pct)) or
                ($effective_mem != null and ($effective_mem * 100) < ($host_mem * $min_pct))
              )
            | {
                taskArn,
                containerInstanceArn,
                taskCpuQuota: $task_cpu,
                hostCpu: $host_cpu,
                effectiveMemoryLimit: $effective_mem,
                hostMemory: $host_mem
              }
          ]
          | if length == 0 then empty else .[] | @json end
        end
    '); then
      echo '::error::failed to verify controller ECS task resource limits against host capacity' >&2; exit 1
    fi
    if [[ -n $capacity_failures ]]; then
      printf '%s\n' "$capacity_failures" >&2
      echo "::error::controller ECS task CPU quota or memory limit is below ${min_reservation_percent}% of host capacity" >&2; exit 1
    fi
    while :; do
      if ! capacity=$(aws_read "$deadline" --region "$region" autoscaling describe-auto-scaling-groups --auto-scaling-group-names "$capacity_asg" --output json); then
        echo '::error::failed to describe controller capacity Auto Scaling group' >&2; exit 1
      fi
      if jq -e --arg name "$capacity_asg" --argjson ids "$controller_ids" '
        .AutoScalingGroups | select(type == "array" and length == 1)
        | .[0] | select(.AutoScalingGroupName == $name)
        | .LaunchTemplate as $template
        | select(($template.LaunchTemplateId | type == "string" and length > 0) and
            ($template.Version | type == "string" and test("^[1-9][0-9]*$")))
        | .Instances | select(type == "array")
        | select(all(.[]; (.InstanceId | type == "string" and test("^i-[A-Za-z0-9]+$")) and
            (.LifecycleState | type == "string" and length > 0)))
        | select(([.[].InstanceId] | length) == ([.[].InstanceId] | unique | length))
        | . as $members
        | select(all(.[]; if (.LifecycleState | startswith("Terminating")) then true else
            .LaunchTemplate.LaunchTemplateId == $template.LaunchTemplateId and
            .LaunchTemplate.Version == $template.Version end))
        | all($ids[]; . as $id | any($members[]; .InstanceId == $id and
            .LifecycleState == "InService" and .HealthStatus == "Healthy"))
      ' <<<"$capacity" >/dev/null; then break; fi
      if ! readiness_sleep "$deadline"; then
        printf '%s\n' "$capacity" >&2
        echo '::error::controller capacity did not reach current launch template readiness' >&2; exit 1
      fi
    done
  elif [[ -n $cluster || -n $task_definition || -n $capacity_asg ]]; then
    echo '::error::incomplete controller ECS outputs' >&2; exit 1
  elif [[ -n $targets ]]; then
    controller_ids=$(jq -ec '[.controller_instance_id | select(type == "string" and length > 0)] | select(length == 1)' <<<"$gang")
  fi

  if [[ -n $service && -n $targets ]]; then
    jq -e 'length == 3 and length == (unique | length)' <<<"$(jq -Rsc 'split("\n") | map(select(length > 0))' <<<"$targets")" >/dev/null || { echo '::error::expected three distinct controller target groups' >&2; exit 1; }
  fi

  if [[ -n $targets ]]; then
    target_index=0
    while IFS= read -r arn; do
      port=443
      if (( target_index == 2 )); then port=9090; fi
      target_index=$((target_index + 1))
      if ! group=$(aws_read "$deadline" --region "$region" elbv2 describe-target-groups --target-group-arns "$arn" --output json); then
        echo "::error::failed to describe target group $arn" >&2; exit 1
      fi
      if ! jq -e --arg arn "$arn" --argjson port "$port" '
        .TargetGroups | type == "array" and length == 1 and
          (.[0] | .TargetGroupArn == $arn and .TargetType == "instance" and .Port == $port)
      ' <<<"$group" >/dev/null; then
        echo "::error::unexpected controller target group type or port in $arn" >&2; exit 1
      fi
      while :; do
        if ! health=$(aws_read "$deadline" --region "$region" elbv2 describe-target-health --target-group-arn "$arn" --output json); then
          echo "::error::failed to describe target health in $arn" >&2; exit 1
        fi
        if jq -e --argjson ids "$controller_ids" --argjson port "$port" '
          .TargetHealthDescriptions | select(type == "array")
          | ([.[].Target.Id] | sort) == $ids
            and all(.[]; .Target.Port == $port and .TargetHealth.State == "healthy")
        ' <<<"$health" >/dev/null; then break; fi
        if ! readiness_sleep "$deadline"; then
          printf '%s\n' "$health" >&2
          echo "::error::controller targets did not reach healthy readiness in $arn" >&2; exit 1
        fi
      done
    done <<<"$targets"
  fi
fi

curl_trust=()
pin=
if [[ -z $targets ]]; then
  jq -er '.gang_toml | select(type == "string" and length > 0)' <<<"$gang" >"$dir/gang.toml"
  if ! pin=$("${GANG:-gang}" ca-pin --config "$dir/gang.toml"); then
    echo '::error::failed to derive controller CA pin' >&2; exit 1
  fi
  if ! bootstrap=$(curl --fail --silent --show-error --connect-timeout 10 --max-time 20 --retry 12 --retry-delay 5 --retry-all-errors --retry-max-time 120 --insecure "${endpoint%/}/v1/server"); then
    echo '::error::failed to obtain controller CA certificate' >&2; exit 1
  fi
  if ! jq -er '.caCertificate | select(type == "string" and length > 0)' <<<"$bootstrap" >"$dir/ca-response.pem"; then
    echo '::error::server response has no CA certificate' >&2; exit 1
  fi
  if ! openssl x509 -in "$dir/ca-response.pem" -out "$dir/ca.pem"; then
    echo '::error::invalid controller CA certificate' >&2; exit 1
  fi
  if ! digest=$(openssl x509 -in "$dir/ca.pem" -pubkey -noout | openssl pkey -pubin -outform DER | openssl dgst -sha256 -r); then
    echo '::error::failed to calculate controller CA pin' >&2; exit 1
  fi
  if [[ "sha256:${digest%% *}" != "$pin" ]]; then
    echo '::error::controller CA pin mismatch' >&2; exit 1
  fi
  curl_trust=(--cacert "$dir/ca.pem" --capath "$dir")
fi

if [[ $mode != --workers-only && $mode != --follow-workers ]]; then
  if ! response=$(curl --fail --silent --show-error --connect-timeout 10 --max-time 20 --retry 12 --retry-delay 5 --retry-all-errors --retry-max-time 120 "${curl_trust[@]}" "${endpoint%/}/v1/server"); then
    echo "::error::failed to query server version at $endpoint" >&2; exit 1
  fi
  if ! version=$(jq -er '.version | select(type == "string" and length > 0)' <<<"$response"); then
    echo '::error::server response has no version' >&2; exit 1
  fi
  if [[ $version != "$expected" ]]; then
    echo "::error::server version mismatch: expected $expected, observed $version" >&2; exit 1
  fi
fi

if [[ $mode == --controller-only ]]; then
  printf 'server=%s\nca-pin=%s\n' "$endpoint" "$pin" >>"${GITHUB_OUTPUT:?}"
  exit 0
fi
workers=$(jq -ec '.worker_fleets | select(type == "object" and all(to_entries[];
  (.key | test("^[A-Za-z0-9_-]+$")) and (.value as $fleet |
    ($fleet.asg_names | type == "array" and length > 0 and all(.[]; type == "string" and test("^[A-Za-z0-9_-]+$"))) and
    ($fleet.generation | type == "object" and keys == ($fleet.asg_names | sort) and
      all(.[]; (.id | type == "string" and length > 0) and (.version | type == "number" and . > 0 and floor == .))))))' <<<"$gang") || {
  echo '::error::missing or invalid Terraform worker_fleets output' >&2; exit 1
}
if [[ $workers == '{}' ]]; then exit 0; fi

read_worker_state() (
  set +x
  deadline=$1
  remaining=$((deadline - $(date +%s%3N)))
  if (( remaining <= 0 )); then exit 75; fi
  if (( remaining > 5000 )); then remaining=5000; fi
  request=$(jq -nc --arg uri "${endpoint%/}/" '{uri: $uri}')
  if ! authorization=$(timeout --signal=KILL "$(seconds "$remaining")" "${GANG:-gang}" get <<<"$request" 2>/dev/null | jq -er '
    .headers.authorization | select(type == "array" and length == 1) | .[0]
    | select(type == "string" and test("\\ABearer [A-Za-z0-9._~+/-]+=*\\z"))
  ' 2>/dev/null); then
    echo 'failed to obtain Gang credentials for worker rollout state; retrying within the verification deadline' >&2; exit 75
  fi
  remaining=$((deadline - $(date +%s%3N)))
  if (( remaining <= 0 )); then exit 75; fi
  if (( remaining > 5000 )); then remaining=5000; fi
  status=0
  code=$(printf 'Authorization: %s\n' "$authorization" |
    curl --disable --fail --silent --show-error --proto '=https' --max-time "$(seconds "$remaining")" "${curl_trust[@]}" \
      --write-out '%{http_code}' --header @- --output "$dir/state" "${endpoint%/}/v1/state") || status=$?
  case $status:$code in
    0:200) exit 0 ;;
    5:*|6:*|7:*|18:*|28:*|52:*|55:*|56:*|22:408|22:429|22:5??) exit 75 ;;
    *) exit 1 ;;
  esac
)

seconds() { printf '%d.%03d' "$(( $1 / 1000 ))" "$(( $1 % 1000 ))"; }

worker_projection() {
  jq -ce --argjson workers "$workers" '
    def uint($max): type == "number" and . >= 0 and . <= $max and floor == .;
    def instance: type == "string" and test("\\Ainstances/i-[A-Za-z0-9]+\\z");
    def millis: capture("\\A(?<seconds>[^.]+)\\.(?<ms>[0-9]{3})Z\\z")
      | (((.seconds + "Z") | fromdateiso8601) * 1000 + (.ms | tonumber));
    def rollout:
      type == "object" and (.generation | type == "object") and (.stale | uint(4294967295)) and
      (.deadlineTime | millis | uint(9007199254740991)) and (.firstReplacementDeadlineTime | millis | uint(9007199254740991)) and
      (.currentInstances | type == "array" and all(.[]; instance)) and
      (.stalled | . == null or (type == "object" and (.reason | type == "string") and (.instance | . == null or instance)));
    (.fleets | if type != "array" or length != (map(.name) | unique | length) then error("invalid fleets") else INDEX(.name) end) as $fleets
    | $workers | to_entries | map(("fleets/" + .key) as $name | .value.generation as $generation
      | $fleets[$name].rollout as $rollout
      | if $rollout == null then {name: $name, rollout: null}
        elif $rollout.generation != $generation then {name: $name, rollout: null, changed: true}
        elif ([$rollout | rollout] != [true]) then error("invalid rollout projection")
        else {name: $name, rollout: $rollout,
          overall: ($rollout.deadlineTime | millis), first: ($rollout.firstReplacementDeadlineTime | millis),
          ids: ($rollout.currentInstances | map(ltrimstr("instances/")))} end)
  ' "$dir/state"
}

worker_attest_command=$(jq -nc --arg command 'pid=$(systemctl show gang-worker.service -p MainPID --value)
case "$pid" in ""|*[!0-9]*) exit 1 ;; esac
case "$pid" in *[1-9]*) ;; *) exit 1 ;; esac
kill -0 "$pid" || exit 1
exec "/proc/$pid/exe" -V' '{commands: [$command]}')

declare -a observed_stale=() attested=() confirmed=() commands=() instances=()
started=$(date +%s%3N)
ssm_probe_timeout_seconds=${GANG_SSM_PROBE_TIMEOUT_SECONDS:-120}
if [[ ! $ssm_probe_timeout_seconds =~ ^[1-9][0-9]{0,3}$ ]]; then
  echo '::error::invalid GANG_SSM_PROBE_TIMEOUT_SECONDS' >&2; exit 1
fi
late_attestation_deadline=$((started + ssm_probe_timeout_seconds * 1000))
state_deadline=$((started + 60000))
backoff=1000
matched='[]'
confirming=0
while :; do
  fresh_state=0
  if (( confirming != 0 )); then
    confirming=0
    read_worker_state "$(( $(date +%s%3N) + 5000 ))" || {
      echo '::error::failed to confirm worker attestation with GET /v1/state' >&2; exit 1
    }
    fresh_state=1
  elif [[ ! -s $dir/state ]] || (( $(date +%s%3N) < state_deadline )); then
    status=0
    read_worker_state "$state_deadline" || status=$?
    if (( status != 0 )); then
      remaining=$((state_deadline - $(date +%s%3N)))
      if (( status != 75 || remaining <= backoff )); then
        echo '::error::failed authenticated GET /v1/state within verification deadline' >&2; exit 1
      fi
      sleep "$(seconds "$backoff")"
      if (( backoff < 4000 )); then backoff=$((backoff * 2)); fi
      continue
    fi
    fresh_state=1
  fi
  backoff=1000
  projection=$(worker_projection) || { echo '::error::invalid worker rollout state' >&2; exit 1; }
  if jq -e --argjson matched "$matched" 'any(.[]; .name as $name | .changed == true and ($matched | index($name) != null))' <<<"$projection" >/dev/null; then
    echo '::error::worker rollout generation changed during verification' >&2; exit 1
  fi
  matched=$(jq -c --argjson matched "$matched" '$matched + [.[] | select(.rollout != null) | .name] | unique' <<<"$projection")
  if jq -e 'any(.[]; .rollout == null)' <<<"$projection" >/dev/null; then
    remaining=$((state_deadline - $(date +%s%3N)))
    if (( remaining <= 0 )); then
      echo '::error::missing rollout state for an expected worker fleet generation' >&2; exit 1
    fi
    if (( remaining > 5000 )); then remaining=5000; fi
    sleep "$(seconds "$remaining")"
    continue
  fi
  rows=$(jq -r '.[] | [.name, .rollout.stale, .rollout.deadlineTime, .overall, .first, (.ids | @json), (.rollout.stalled // false | @json)] | @tsv' <<<"$projection")
  outstanding=0
  reread=0
  fleet_index=0
  next_deadline=9007199254740991
  while IFS=$'\t' read -r fleet stale deadline_time overall first ids stalled; do
    index=$fleet_index
    fleet_index=$((fleet_index + 1))
    : "${observed_stale[index]:=}" "${attested[index]:=}" "${confirmed[index]:=}" "${commands[index]:=}" "${instances[index]:=}"
    if (( fresh_state != 0 )) && [[ -n ${attested[index]} && -z ${confirmed[index]} ]]; then
      if jq -e --arg id "${attested[index]}" 'index($id) != null' <<<"$ids" >/dev/null; then
        confirmed[index]=1
      else
        attested[index]=
      fi
    fi
    if (( stale == 0 )) && [[ -z ${observed_stale[index]} || -n ${confirmed[index]} ]]; then
      continue
    fi
    if (( stale != 0 )); then observed_stale[index]=1; fi
    if [[ $stalled != false ]]; then
      echo "::error::worker rollout stalled for $fleet: $stalled" >&2; exit 1
    fi
    now=$(date +%s%3N)
    if (( now >= overall )); then
      echo "::error::worker rollout deadline elapsed for $fleet (stale=$stale deadline=$deadline_time)" >&2; exit 1
    fi
    if [[ $ids == '[]' && -z ${confirmed[index]} ]] && (( now >= first )); then
      echo "::error::first replacement did not complete for $fleet before first replacement deadline" >&2; exit 1
    fi
    attestation_deadline=$first
    if (( started >= first )); then attestation_deadline=$late_attestation_deadline; fi
    if (( overall < attestation_deadline )); then attestation_deadline=$overall; fi
    if [[ -z ${confirmed[index]} ]] && (( now >= attestation_deadline )); then
      echo "::error::worker attestation deadline elapsed for $fleet" >&2; exit 1
    fi
    if [[ -z ${attested[index]} ]]; then
      if ! jq -e --arg id "${instances[index]}" 'index($id) != null' <<<"$ids" >/dev/null; then
        commands[index]=
      fi
      if [[ -z ${commands[index]} ]]; then
        instances[index]=$(jq -r --arg last "${instances[index]}" 'sort | (map(select(. > $last)) | first) // first // ""' <<<"$ids")
      fi
      instance=${instances[index]}
      probe_deadline=$((now + 5000))
      if (( attestation_deadline < probe_deadline )); then probe_deadline=$attestation_deadline; fi
      end=$(((probe_deadline + 999) / 1000))
      if [[ -n $instance && -z ${commands[index]} ]]; then
        aws_status=0
        result=$(aws_read "$end" --region "$region" ssm send-command --instance-ids "$instance" --document-name AWS-RunShellScript --parameters "$worker_attest_command" --output json) || aws_status=$?
        if (( aws_status == 0 )) && command_id=$(jq -er '.Command.CommandId | select(type == "string" and test("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"))' <<<"$result"); then
          commands[index]=$command_id
        elif (( aws_status != 124 && aws_status != 137 )) && ! aws_throttled &&
          ! grep -Fq 'An error occurred (InvalidInstanceId) when calling' "$dir/aws-error"; then
          echo "::error::failed to send worker attestation for $fleet instance $instance" >&2; exit 1
        fi
      fi
      if [[ -n ${commands[index]} ]]; then
        aws_status=0
        invocation=$(aws_read "$end" --region "$region" ssm get-command-invocation --command-id "${commands[index]}" --instance-id "$instance" --output json) || aws_status=$?
        if (( aws_status == 0 )); then
          status=$(jq -r '.Status // ""' <<<"$invocation")
          case $status in
            Pending|InProgress|Delayed) ;;
            *)
              commands[index]=
              now=$(date +%s%3N)
              if [[ $status == Success ]] && (( now < attestation_deadline )) &&
                jq -e --arg expected "gang $expected" '.ResponseCode == 0 and (.StandardOutputContent | type == "string" and rtrimstr("\n") == $expected)' <<<"$invocation" >/dev/null; then
                attested[index]=$instance
                reread=1
              fi ;;
          esac
        elif (( aws_status != 124 && aws_status != 137 )) && ! aws_throttled &&
          ! grep -Fq 'An error occurred (InvocationDoesNotExist) when calling' "$dir/aws-error"; then
          echo "::error::failed to read worker attestation for $fleet instance $instance" >&2; exit 1
        fi
      fi
    fi
    if [[ -z ${confirmed[index]} ]]; then
      outstanding=1
      if (( attestation_deadline < next_deadline )); then next_deadline=$attestation_deadline; fi
    fi
    if (( overall < next_deadline )); then next_deadline=$overall; fi
    if [[ $mode == --follow-workers ]]; then outstanding=1; fi
  done <<<"$rows"
  state_deadline=$next_deadline
  if (( reread != 0 )); then confirming=1; continue; fi
  if (( outstanding == 0 )); then
    while IFS=$'\t' read -r fleet stale deadline_time _; do
      if (( stale == 0 )); then
        echo "Worker rollout $fleet: stale=0"
      else
        echo "Worker rollout in progress for $fleet: stale=$stale deadline=$deadline_time"
      fi
    done <<<"$rows"
    break
  fi
  remaining=$((next_deadline - $(date +%s%3N)))
  if (( remaining > 5000 )); then remaining=5000; fi
  if (( remaining > 0 )); then sleep "$(seconds "$remaining")"; fi
done
