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

exit "$((failures > 0))"
