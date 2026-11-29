#!/usr/bin/env bash
# Verifies verify-deployment.sh release-tag resolution (GANG_RELEASE_TAG override vs workflow ref).
set -euo pipefail

script="$PWD/$VERIFY_DEPLOYMENT"
fixtures="$TEST_TMPDIR/fixtures"
mkdir -p "$fixtures"

cat >"$fixtures/tofu" <<'TOFU'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$TOFU_CALLS"
# Stop cleanly right after version-tag parsing so this test only verifies release-tag parsing.
exit 42
TOFU
chmod +x "$fixtures/tofu"

ref_tag=example-org/gang/.github/workflows/deploy.yml@refs/tags/v1.2.3
ref_sha=example-org/gang/.github/workflows/deploy.yml@0123456789abcdef0123456789abcdef01234567
ref_branch=example-org/gang/.github/workflows/deploy.yml@refs/heads/main
failures=0

run() {
  local name=$1 wf_ref=$2 rel_tag=$3
  local case_dir="$TEST_TMPDIR/$name"
  mkdir -p "$case_dir"
  : >"$case_dir/tofu-calls"
  set +e
  PATH="$fixtures:$PATH" TOFU_CALLS="$case_dir/tofu-calls" \
    GANG_WORKFLOW_REF="$wf_ref" GANG_RELEASE_TAG="$rel_tag" \
    "$script" >"$case_dir/out" 2>&1
  LAST_RC=$?
  set -e
}

fail() {
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}

# 1. Tag-pinned workflow without override passes tag validation and reaches tofu.
run tag_pinned "$ref_tag" ""
if [[ $LAST_RC -ne 42 || ! -s "$TEST_TMPDIR/tag_pinned/tofu-calls" ]]; then
  fail "tag_pinned: expected script to pass tag check and invoke tofu (rc=$LAST_RC): $(cat "$TEST_TMPDIR/tag_pinned/out")"
fi

# 2. Commit-pinned workflow with valid GANG_RELEASE_TAG passes tag validation and reaches tofu.
run sha_with_override "$ref_sha" "v0.4.2"
if [[ $LAST_RC -ne 42 || ! -s "$TEST_TMPDIR/sha_with_override/tofu-calls" ]]; then
  fail "sha_with_override: expected script to accept GANG_RELEASE_TAG override (rc=$LAST_RC): $(cat "$TEST_TMPDIR/sha_with_override/out")"
fi

# 3. Pre-release semver override is accepted.
run prerelease_override "$ref_sha" "v0.4.3-rc.1"
if [[ $LAST_RC -ne 42 || ! -s "$TEST_TMPDIR/prerelease_override/tofu-calls" ]]; then
  fail "prerelease_override: expected script to accept prerelease GANG_RELEASE_TAG (rc=$LAST_RC): $(cat "$TEST_TMPDIR/prerelease_override/out")"
fi

# 4. Commit-pinned or branch workflow without override is rejected before tofu.
run branch_no_override "$ref_branch" ""
if [[ $LAST_RC -ne 1 || -s "$TEST_TMPDIR/branch_no_override/tofu-calls" ]]; then
  fail "branch_no_override: expected rejection before tofu (rc=$LAST_RC): $(cat "$TEST_TMPDIR/branch_no_override/out")"
fi

# 5. Malformed GANG_RELEASE_TAG is rejected even when workflow ref is a tag.
run invalid_override "$ref_tag" "0.4.2"
if [[ $LAST_RC -ne 1 || -s "$TEST_TMPDIR/invalid_override/tofu-calls" ]]; then
  fail "invalid_override: expected rejection of malformed tag (rc=$LAST_RC): $(cat "$TEST_TMPDIR/invalid_override/out")"
fi

# 6-12. Controller ECS task CPU quota and memory hard limits must be at least 80% of host registered capacity.
ecs_fixtures="$TEST_TMPDIR/ecs-fixtures"
mkdir -p "$ecs_fixtures"
ln -s "$PWD/$VERIFY_JQ" "$ecs_fixtures/jq"

cat >"$ecs_fixtures/tofu" <<'TOFU'
#!/usr/bin/env bash
cat <<'JSON'
{
  "endpoint": "https://build.example.com",
  "region": "eu-north-1",
  "controller_service_name": "build-controller",
  "controller_cluster_name": "build-controller",
  "controller_task_definition_arn": "arn:aws:ecs:eu-north-1:000000000000:task-definition/build-controller:3",
  "controller_capacity_asg_name": "build-controller-ecs-capacity",
  "controller_count": 1,
  "controller_stop_timeout_seconds": 60,
  "controller_target_group_arns": [],
  "asg_names": []
}
JSON
TOFU
chmod +x "$ecs_fixtures/tofu"

cat >"$ecs_fixtures/aws" <<'AWS'
#!/usr/bin/env bash
set -euo pipefail
while [[ $# -gt 0 ]]; do
  case $1 in
    --cli-connect-timeout|--cli-read-timeout|--region|--output) shift 2 ;;
    *) break ;;
  esac
done
case "${1:-} ${2:-}" in
  "ecs describe-services")
    cat <<'JSON'
{"failures":[],"services":[{"status":"ACTIVE","taskDefinition":"arn:aws:ecs:eu-north-1:000000000000:task-definition/build-controller:3","desiredCount":1,"runningCount":1,"pendingCount":0,"deployments":[{"status":"PRIMARY","rolloutState":"COMPLETED","taskDefinition":"arn:aws:ecs:eu-north-1:000000000000:task-definition/build-controller:3"}]}]}
JSON
    ;;
  "ecs list-tasks")
    echo '{"taskArns":["arn:aws:ecs:eu-north-1:000000000000:task/build-controller/abc123"]}'
    ;;
  "ecs describe-tasks")
    task_cpu_field=""
    if [[ -n ${MOCK_TASK_CPU} ]]; then task_cpu_field="\"cpu\":\"${MOCK_TASK_CPU}\","; fi
    task_mem_field=""
    if [[ -n ${MOCK_TASK_MEM} ]]; then task_mem_field="\"memory\":\"${MOCK_TASK_MEM}\","; fi
    container_cpu_field=""
    if [[ -n ${MOCK_CONTAINER_CPU} ]]; then container_cpu_field=",\"cpu\":\"${MOCK_CONTAINER_CPU}\""; fi
    container_mem_field=""
    if [[ -n ${MOCK_CONTAINER_MEM} ]]; then container_mem_field=",\"memory\":\"${MOCK_CONTAINER_MEM}\""; fi
    cat <<JSON
{"failures":[],"tasks":[{"taskArn":"arn:aws:ecs:eu-north-1:000000000000:task/build-controller/abc123","lastStatus":"RUNNING","taskDefinitionArn":"arn:aws:ecs:eu-north-1:000000000000:task-definition/build-controller:3","healthStatus":"UNKNOWN","containerInstanceArn":"arn:aws:ecs:eu-north-1:000000000000:container-instance/build-controller/ci123",${task_cpu_field}${task_mem_field}"containers":[{"name":"controller"${container_cpu_field}${container_mem_field}}]}]}
JSON
    ;;
  "ecs describe-container-instances")
    cat <<JSON
{"failures":[],"containerInstances":[{"containerInstanceArn":"arn:aws:ecs:eu-north-1:000000000000:container-instance/build-controller/ci123","ec2InstanceId":"i-0123456789abcdef0","registeredResources":[{"name":"CPU","integerValue":${MOCK_HOST_CPU}},{"name":"MEMORY","integerValue":${MOCK_HOST_MEM}}]}]}
JSON
    ;;
  "autoscaling describe-auto-scaling-groups")
    # Sentinel failure once we pass the ECS reservation check and enter ASG verification.
    exit 43
    ;;
  *)
    echo "unexpected aws call: $*" >&2
    exit 99
    ;;
esac
AWS
chmod +x "$ecs_fixtures/aws"

run_ecs_capacity() {
  local name=$1 t_cpu=$2 t_mem=$3 c_cpu=$4 c_mem=$5 h_cpu=$6 h_mem=$7
  local case_dir="$TEST_TMPDIR/$name"
  mkdir -p "$case_dir"
  set +e
  PATH="$ecs_fixtures:$PATH" \
    GANG_WORKFLOW_REF="$ref_tag" GANG_RELEASE_TAG="v0.4.3" \
    MOCK_TASK_CPU="$t_cpu" MOCK_TASK_MEM="$t_mem" \
    MOCK_CONTAINER_CPU="$c_cpu" MOCK_CONTAINER_MEM="$c_mem" \
    MOCK_HOST_CPU="$h_cpu" MOCK_HOST_MEM="$h_mem" \
    "$script" >"$case_dir/out" 2>&1
  LAST_RC=$?
  set -e
}

# 6. Full-host t4g.large reservation passes the capacity check and proceeds to ASG verification (sentinel exit 1 from aws exit 43).
run_ecs_capacity ecs_capacity_ok 2048 6848 2048 6848 2048 7301
if ! grep -Fq 'failed to describe controller capacity Auto Scaling group' "$TEST_TMPDIR/ecs_capacity_ok/out"; then
  fail "ecs_capacity_ok: expected capacity check to pass and reach ASG verification (rc=$LAST_RC): $(cat "$TEST_TMPDIR/ecs_capacity_ok/out")"
fi

# 7. Under-provisioned task CPU quota (e.g. hardcoded 512 on 2048 host) fails before ASG verification.
run_ecs_capacity ecs_capacity_low_cpu 512 6848 512 6848 2048 7301
if [[ $LAST_RC -ne 1 ]] || ! grep -Fq 'controller ECS task CPU quota or memory limit is below 80% of host capacity' "$TEST_TMPDIR/ecs_capacity_low_cpu/out"; then
  fail "ecs_capacity_low_cpu: expected failure for low CPU quota (rc=$LAST_RC): $(cat "$TEST_TMPDIR/ecs_capacity_low_cpu/out")"
fi

# 8. Under-provisioned task memory limit (e.g. hardcoded 1536 on 7301 host) fails before ASG verification.
run_ecs_capacity ecs_capacity_low_mem 2048 1536 2048 1536 2048 7301
if [[ $LAST_RC -ne 1 ]] || ! grep -Fq 'controller ECS task CPU quota or memory limit is below 80% of host capacity' "$TEST_TMPDIR/ecs_capacity_low_mem/out"; then
  fail "ecs_capacity_low_mem: expected failure for low memory limit (rc=$LAST_RC): $(cat "$TEST_TMPDIR/ecs_capacity_low_mem/out")"
fi

# 9. Lower container CPU shares do NOT cap a single-container task whose task CPU quota is full-host.
run_ecs_capacity ecs_capacity_container_shares 2048 6848 512 6848 2048 7301
if ! grep -Fq 'failed to describe controller capacity Auto Scaling group' "$TEST_TMPDIR/ecs_capacity_container_shares/out"; then
  fail "ecs_capacity_container_shares: expected container CPU shares not to fail full-host task quota (rc=$LAST_RC): $(cat "$TEST_TMPDIR/ecs_capacity_container_shares/out")"
fi

# 10. Lower container memory hard limit DOES cap the container even when task memory is full-host.
run_ecs_capacity ecs_capacity_low_container_mem 2048 6848 2048 1536 2048 7301
if [[ $LAST_RC -ne 1 ]] || ! grep -Fq 'controller ECS task CPU quota or memory limit is below 80% of host capacity' "$TEST_TMPDIR/ecs_capacity_low_container_mem/out"; then
  fail "ecs_capacity_low_container_mem: expected failure when container memory hard limit is under-sized (rc=$LAST_RC): $(cat "$TEST_TMPDIR/ecs_capacity_low_container_mem/out")"
fi

# 11. Omitted task CPU quota and omitted container memory limit inherit uncapped CPU / task memory rather than reading as zero.
run_ecs_capacity ecs_capacity_omitted_optional "" 6848 "" "" 2048 7301
if ! grep -Fq 'failed to describe controller capacity Auto Scaling group' "$TEST_TMPDIR/ecs_capacity_omitted_optional/out"; then
  fail "ecs_capacity_omitted_optional: expected omitted optional limits to inherit full capacity (rc=$LAST_RC): $(cat "$TEST_TMPDIR/ecs_capacity_omitted_optional/out")"
fi

# 12. Exact 80% boundary passes while 1 unit below 80% fails.
run_ecs_capacity ecs_capacity_exact_80 1600 800 1600 800 2000 1000
if ! grep -Fq 'failed to describe controller capacity Auto Scaling group' "$TEST_TMPDIR/ecs_capacity_exact_80/out"; then
  fail "ecs_capacity_exact_80: expected exact 80% boundary to pass (rc=$LAST_RC): $(cat "$TEST_TMPDIR/ecs_capacity_exact_80/out")"
fi
run_ecs_capacity ecs_capacity_below_80 1599 800 1599 800 2000 1000
if [[ $LAST_RC -ne 1 ]] || ! grep -Fq 'controller ECS task CPU quota or memory limit is below 80% of host capacity' "$TEST_TMPDIR/ecs_capacity_below_80/out"; then
  fail "ecs_capacity_below_80: expected 1599/2000 (<80%) to fail (rc=$LAST_RC): $(cat "$TEST_TMPDIR/ecs_capacity_below_80/out")"
fi

exit "$((failures > 0))"
