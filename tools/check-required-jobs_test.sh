#!/usr/bin/env bash
# Exercise the graph guard and execute the actual CI aggregator bodies.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
workflow="$script_dir/../.github/workflows/ci.yml"
pr_workflow="$script_dir/../.github/workflows/pr.yml"
guard="$script_dir/check-required-jobs.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
fixture="$scratch/ci.yml"
pr_fixture="$scratch/pr.yml"
failures=0
cases=0

fail() {
  echo "FAIL: $*" >&2
  failures=$((failures + 1))
}

expect() {
  local expected=$1 description=$2
  shift 2
  cases=$((cases + 1))
  if "$@" >"$scratch/output" 2>&1; then
    if [[ $expected != success ]]; then fail "$description: unexpectedly succeeded"; fi
  elif [[ $expected == success ]]; then
    fail "$description: unexpectedly failed: $(cat "$scratch/output")"
  fi
}

reset_fixtures() {
  cp "$workflow" "$fixture"
  cp "$pr_workflow" "$pr_fixture"
}

expect success 'current workflow graph' "$guard" "$workflow" "$pr_workflow"
for job in linux-x86_64-shards linux-arm64-checks; do
  reset_fixtures
  JOB="$job" yq -i 'del(.jobs[strenv(JOB)].needs)' "$fixture"
  expect failure "$job depends on the workspace seed" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  JOB="$job" yq -i '(.jobs[strenv(JOB)].steps[] | select(.name == "Restore the same-attempt workspace seed") | .run) = "true"' "$fixture"
  expect failure "$job must use the shared seed installer" "$guard" "$fixture" "$pr_fixture"
done
critical=(nix-vm vfs-linux-vm lint-checks linux-x86_64-shards linux-x86_64-bundle linux-arm64-bundle linux-arm64-checks cross-build darwin-check macos e2e-gate-1-shards e2e-gate-2-shards e2e-published-upgrades)
for job in "${critical[@]}"; do
  reset_fixtures
  job="$job" yq -i 'del(.jobs.release-validation.needs[] | select(. == strenv(job)))' "$fixture"
  expect failure "release gate directly needs $job" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)].if = "true"' "$fixture"
  expect failure "$job is queue-only" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)]."continue-on-error" = true' "$fixture"
  expect failure "$job cannot ignore failures" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)].steps[0]."continue-on-error" = true' "$fixture"
  expect failure "$job steps cannot ignore failures" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)].steps[0].with.ref = "main"' "$fixture"
  expect failure "$job checks out queue SHA" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)].steps[1].if = "false"' "$fixture"
  expect failure "$job critical step cannot skip" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)].permissions.contents = "write"' "$fixture"
  expect failure "$job cannot escalate permissions" "$guard" "$fixture" "$pr_fixture"
done

for file in ci pr; do
  if [[ $file == ci ]]; then
    target=$fixture source=$workflow variable=RESULT good=success
    bad_values=(failure cancelled skipped '')
  else
    target=$pr_fixture source=$pr_workflow variable=RESULTS good='success success'
    bad_values=('failure success' 'success cancelled' 'skipped success' 'success skipped' success '' 'success success success')
  fi
  reset_fixtures
  yq -i '.jobs.readiness.needs = []' "$target"
  expect failure "$file readiness requires producer" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  yq -i '.jobs.readiness.if = "always()"' "$target"
  expect failure "$file readiness event scope" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  yq -i '.jobs.readiness.strategy.matrix.check = ["lint"]' "$target"
  expect failure "$file readiness exposes all six names" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  yq -i '.jobs.readiness.strategy.matrix.extra = [1]' "$target"
  expect failure "$file readiness cannot add matrix dimensions" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  yq -i '.jobs.readiness.strategy.matrix.exclude = [{"check": "lint"}]' "$target"
  expect failure "$file readiness cannot exclude checks" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  VARIABLE=$variable yq -i '.jobs.readiness.steps[0].env[strenv(VARIABLE)] = "success"' "$target"
  expect failure "$file readiness uses real result" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  yq -i '.jobs.readiness.steps[0].run = "true"' "$target"
  expect failure "$file readiness cannot be a green stub" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  yq -i '.permissions.contents = "write"' "$target"
  expect failure "$file permissions are read-only" "$guard" "$fixture" "$pr_fixture"
  yq -o=json '.jobs.readiness.steps[0].run' "$source" | jq -r . >"$scratch/readiness.sh"
  expect success "$file readiness accepts success" env "$variable=$good" bash --noprofile --norc -e -u -o pipefail "$scratch/readiness.sh"
  for value in "${bad_values[@]}"; do
    expect failure "$file readiness rejects '$value'" env "$variable=$value" bash --noprofile --norc -e -u -o pipefail "$scratch/readiness.sh"
  done
  expect failure "$file readiness rejects a missing result" env -u "$variable" bash --noprofile --norc -e -u -o pipefail "$scratch/readiness.sh"
done

reset_fixtures
yq -i '.on.push = {}' "$fixture"
expect failure 'queue workflow excludes push' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.on.merge_group.types = ["destroyed"]' "$fixture"
expect failure 'queue trigger only checks_requested' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.on.push = {}' "$pr_fixture"
expect failure 'PR workflow excludes push' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.release-validation.if = "always()"' "$fixture"
expect failure 'release gate is queue-only' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.release-validation.steps[0].env.NEEDS_RESULTS = "success"' "$fixture"
expect failure 'release gate checks real results' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.release-validation.steps[0].run = "true"' "$fixture"
expect failure 'release gate cannot be a green stub' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.darwin-check.steps[] | select(.run == "nix run .#darwin-check") | .run) = "true"' "$fixture"
expect failure 'the queue must still lint Darwin code' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.darwin-check.runs-on = "macos-15"' "$fixture"
expect failure 'the Darwin lint cross-checks on Linux' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.macos.runs-on = "ubuntu-24.04"' "$fixture"
expect failure 'macOS must run on a macOS runner' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.macos.steps += [{"uses":"./.github/actions/upload-gang","with":{"target":"aarch64-apple-darwin"}}]' "$fixture"
expect failure 'macOS leaves the release binary to macos-release' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.macos.if = "github.event_name == \"merge_group\""' "$fixture"
expect failure 'macOS may be skipped only on private mirrors' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.macos-release.steps[] | select(.uses == "./.github/actions/upload-gang"))' "$fixture"
expect failure 'macos-release must upload the Darwin binary' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.macos-release.steps[] | select(.name == "Build the release binary") | .run) = "true"' "$fixture"
expect failure 'macos-release must build the release binary' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.macos-release.runs-on = "ubuntu-24.04"' "$fixture"
expect failure 'macos-release must run on a macOS runner' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.macos-release.if = "github.event_name == \"merge_group\""' "$fixture"
expect failure 'macos-release is public-only' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.release-validation.needs += ["macos-release"]' "$fixture"
expect failure 'macos-release must not gate the queue' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.macos-release.needs = ["linux-x86_64-bundle"]' "$fixture"
expect failure 'macos-release must not wait for another job' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.darwin)' "$pr_fixture"
expect failure 'PR checks must compile Darwin code' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.darwin.needs = ["binary"]' "$pr_fixture"
expect failure 'the Darwin PR check must not wait for the binary job' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.darwin.steps += [{"uses":"./.github/actions/setup-bazel"}]' "$pr_fixture"
expect failure 'the Darwin PR check needs no Bazel' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.darwin.steps += [{"uses":"actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333","with":{"name":"x"}}]' "$pr_fixture"
expect failure 'the Darwin PR check restores no seed' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.readiness.needs = ["preflight"]' "$pr_fixture"
expect failure 'readiness must wait for the Darwin PR check' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
stub="test \"\$RESULTS\" != \"\"" yq -i '.jobs.readiness.steps[0].run = strenv(stub)' "$pr_fixture"
expect failure 'readiness must require both results to succeed' "$guard" "$fixture" "$pr_fixture"
for job in nix-vm e2e-gate-1-shards e2e-gate-2-shards e2e-published-upgrades; do
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)].needs = []' "$fixture"
  expect failure "$job requires its bundle" "$guard" "$fixture" "$pr_fixture"
done
reset_fixtures
yq -i '.jobs.nix-vm.needs = ["linux-x86_64-bundle"]' "$fixture"
expect failure 'nix-vm requires both bundles' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.nix-vm.needs += ["cross-build"]' "$fixture"
expect failure 'nix-vm cannot add another dependency' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.linux-arm64-checks.needs = ["linux-arm64-bundle"]' "$fixture"
expect failure 'ARM checks run independently' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.nix-vm.strategy.matrix.shard = [1, 2, 3]' "$fixture"
expect failure 'Nix VM runs every shard' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.nix-vm.steps[] | select(.with.name == "action-network-x86_64"))' "$fixture"
expect failure 'Nix VM downloads the helper' "$guard" "$fixture" "$pr_fixture"
for job in linux-arm64-bundle linux-arm64-checks cross-build; do
  reset_fixtures
  job="$job" yq -i 'del(.jobs[strenv(job)].steps[] | select(.uses == "./.github/actions/save-bazel-cache"))' "$fixture"
  expect failure "$job exports ARM working set" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i '(.jobs[strenv(job)].steps[] | select(.uses == "./.github/actions/setup-bazel") | .with."cache-job") = "linux-x86_64"' "$fixture"
  expect failure "$job restores ARM cache" "$guard" "$fixture" "$pr_fixture"
done

for job in nix-vm cross-build linux-arm64-checks linux-x86_64-shards; do
  reset_fixtures
  job="$job" yq -i '(.jobs[strenv(job)].steps[] | select(.name == "Run NixOS VM checks" or .name == "Cross-build gang" or .name == "Test") | .run) = "true"' "$fixture"
  expect failure "$job must run its actual validation" "$guard" "$fixture" "$pr_fixture"
done
for job in linux-x86_64-bundle linux-arm64-bundle; do
  reset_fixtures
  job="$job" yq -i 'del(.jobs[strenv(job)].steps[] | select(.uses == "./.github/actions/upload-gang"))' "$fixture"
  expect failure "$job uploads the release binary" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i 'del(.jobs[strenv(job)].steps[] | select(.with."if-no-files-found" == "error"))' "$fixture"
  expect failure "$job uploads the harness" "$guard" "$fixture" "$pr_fixture"
done
reset_fixtures
yq -i '(.jobs.linux-x86_64-bundle.steps[] | select(.with.name == "bazel-metrics-x86-bundle") | .with.path) = "missing"' "$fixture"
expect failure 'bundle metrics preserve both artifacts' "$guard" "$fixture" "$pr_fixture"
for job in linux-x86_64-shards e2e-gate-1-shards e2e-gate-2-shards; do
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)].strategy.matrix.shard = [1]' "$fixture"
  expect failure "$job needs every shard" "$guard" "$fixture" "$pr_fixture"
  reset_fixtures
  job="$job" yq -i '.jobs[strenv(job)].strategy.matrix.exclude = [{"shard": 1}]' "$fixture"
  expect failure "$job cannot exclude shards" "$guard" "$fixture" "$pr_fixture"
done
for job in e2e-gate-1-shards e2e-gate-2-shards; do
  reset_fixtures
  job="$job" yq -i '(.jobs[strenv(job)].steps[] | select(.uses == "./.github/actions/run-e2e") | .with.args) = "--gate 1"' "$fixture"
  expect failure "$job uses the real shard selection" "$guard" "$fixture" "$pr_fixture"
done
reset_fixtures
yq -i 'del(.jobs.e2e-published-upgrades)' "$fixture"
expect failure 'published upgrades job is required' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.e2e-published-upgrades.strategy.matrix.previous[] | select(. == "n1"))' "$fixture"
expect failure 'published upgrades cannot drop n1' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.vfs-linux-vm.steps[] | select(.name == "Test VFS in Linux VM") | .run) = "true"' "$fixture"
expect failure 'VFS VM runs the test' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.vfs-linux-vm.steps[] | select(.uses == "./.github/actions/setup-nix") | .with.kvm) = "false"' "$fixture"
expect failure 'VFS VM requires KVM' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.vfs-linux-vm.runs-on = "ubuntu-24.04-arm"' "$fixture"
expect failure 'VFS VM requires x86 KVM runner' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.vfs-linux-vm)' "$fixture"
expect failure 'VFS Linux VM job is required' "$guard" "$fixture" "$pr_fixture"
for mutation in \
  '--gate 2 --scenario n1-retirement' \
  '--previous-pair n1 --gate 2 --scenario n1-retirement' \
  "--previous-pair \${{ matrix.previous }} --gate 1 --scenario n1-retirement" \
  "--previous-pair \${{ matrix.previous }} --gate 2 --scenario config-refetch-restart" \
  "--previous-pair \${{ matrix.previous }} --gate 2 --scenario rolling-upgrade"; do
  reset_fixtures
  mutation="$mutation" yq -i '(.jobs.e2e-published-upgrades.steps[] | select(.uses == "./.github/actions/run-e2e") | .with.args) = strenv(mutation)' "$fixture"
  expect failure 'published upgrades require the exact scenario and the N-1 pair' "$guard" "$fixture" "$pr_fixture"
done
reset_fixtures
yq -i '.jobs.e2e-published-upgrades.runs-on = "ubuntu-24.04-arm"' "$fixture"
expect failure 'published upgrades require x86 runners' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.linux-x86_64-bundle.steps[] | select(.with.name == "gang-upgrade-fixture"))' "$fixture"
expect failure 'release fixture must come from the x86 bundle' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.lint-checks.steps[] | select(.run == "tools/lint.sh --portable") | .run) = "true"' "$fixture"
expect failure 'queue lint executes portable lint' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.lint-checks.steps[0].with."fetch-depth" = 1' "$fixture"
expect failure 'portable lint requires full history' "$guard" "$fixture" "$pr_fixture"
for job in lint-checks linux-x86_64-shards; do
  reset_fixtures
  job="$job" yq -i 'del(.jobs[strenv(job)].steps[] | select(.uses == "./.github/actions/save-bazel-cache"))' "$fixture"
  expect failure "$job exports working set" "$guard" "$fixture" "$pr_fixture"
done
reset_fixtures
yq -i '(.jobs.preflight.steps[] | select(.name == "Run PR preflight") | .run) = "true"' "$pr_fixture"
expect failure 'PR must execute preflight command' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.preflight.strategy.matrix.phase[] | select(. == "checks-fixtures-2"))' "$pr_fixture"
expect failure 'PR must run the fixture check phase' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.preflight.needs)' "$pr_fixture"
expect failure 'PR checks must require the binary workspace seed' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.binary.needs)' "$pr_fixture"
expect failure 'binary must require the dependency jobs' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.binary.steps[] | select(.name == "Run binary preflight") | .run) = "true"' "$pr_fixture"
expect failure 'binary must execute preflight command' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.binary.steps[] | select(.with.name // "" | test("^preflight-workspace-")))' "$pr_fixture"
expect failure 'binary must export the same-attempt workspace seed' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.dependencies.strategy.matrix.seed = ["aws-ec2"]' "$pr_fixture"
expect failure 'PR must build all cold seeds' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.dependencies.needs)' "$pr_fixture"
expect failure 'AWS seed jobs must depend on the shared producer' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.dependencies.steps[] | select(.name == "Restore shared AWS dependencies"))' "$pr_fixture"
expect failure 'AWS seed jobs must restore the shared producer' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.binary.steps[] | select(.with.pattern // "" | test("^preflight-dependencies-aws-")) | .with."run-id") = 1' "$pr_fixture"
expect failure 'binary must not restore dependencies from another run' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.preflight.steps[] | select(.with.name // "" | test("^preflight-workspace-")) | .with.name) = "preflight-workspace-1"' "$pr_fixture"
expect failure 'PR checks must not restore workspace from another attempt' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.preflight.if = "true"' "$pr_fixture"
expect failure 'preflight must be PR-only' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i 'del(.jobs.preflight.if)' "$pr_fixture"
expect failure 'preflight must explicitly scope the event' "$guard" "$fixture" "$pr_fixture"
for variable in BASE HEAD; do
  reset_fixtures
  variable="$variable" yq -i '(.jobs.preflight.steps[] | select(.name == "Run PR preflight") | .env[strenv(variable)]) = "main"' "$pr_fixture"
  expect failure "preflight receives actual $variable" "$guard" "$fixture" "$pr_fixture"
done
reset_fixtures
mutation="\${{ github.event.pull_request.head.sha }}" yq -i '.jobs.preflight.steps[0].with.ref = strenv(mutation)' "$pr_fixture"
expect failure 'PR checks out synthetic merge SHA' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.preflight.steps[0].with."persist-credentials" = true' "$pr_fixture"
expect failure 'PR checkout cannot persist credentials' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.preflight.steps += [{"uses":"./.github/actions/save-bazel-cache"}]' "$pr_fixture"
expect failure 'fork PRs cannot write caches' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '(.jobs.preflight.steps[] | select(.uses == "./.github/actions/setup-nix") | .with."cache-save") = "true"' "$pr_fixture"
expect failure 'PRs cannot write Nix caches' "$guard" "$fixture" "$pr_fixture"
reset_fixtures
yq -i '.jobs.preflight.permissions.contents = "write"' "$pr_fixture"
expect failure 'preflight cannot override permissions' "$guard" "$fixture" "$pr_fixture"

# Execute the actual release result body: a macOS job is required wherever it can run, and only there may it be skipped.
yq -o=json '.jobs.release-validation.steps[0].run' "$workflow" | jq -r . >"$scratch/release.sh"
# shellcheck disable=SC2329 # called through expect
release() { env MACOS_RESULT="$1" PRIVATE="$2" NEEDS_RESULTS="$3" bash --noprofile --norc -e -u -o pipefail "$scratch/release.sh"; }
good="success success success success success success success success success success success success success"
expect success 'release gate accepts all success' release success false "$good"
for ((i = 0; i < 13; i++)); do
  for value in failure cancelled skipped missing; do
    read -r -a results <<<"$good"
    if [[ $value == missing ]]; then unset 'results[i]'; else results[i]=$value; fi
    expect failure "release gate rejects $value at $i" release success false "${results[*]}"
  done
done
for value in failure cancelled skipped; do
  expect failure "release gate rejects a $value macOS job on a public repository" release "$value" false "$good"
done
mirror="skipped success success success success success success success success success success success success"
expect success 'a private mirror may skip exactly the macOS job' release skipped true "$mirror"
expect failure 'a private mirror cannot run and pass macOS silently' release success true "$good"
expect failure 'a private mirror cannot skip anything else' release skipped true "skipped skipped success success success success success success success success success success success"
expect failure 'a failed macOS job fails a private mirror too' release failure true "$mirror"

# Run the real local gate against a copied workflow; lint must never run in list mode.
local_gate="$scratch/local-gate"
mkdir -p "$local_gate/tools" "$local_gate/.github/workflows"
cp "$script_dir/gate.sh" "$local_gate/tools/gate.sh"
cp "$workflow" "$local_gate/.github/workflows/ci.yml"
cat >"$local_gate/tools/lint.sh" <<'EOF'
#!/usr/bin/env bash
touch tools/lint-called
exit 99
EOF
chmod +x "$local_gate/tools/lint.sh"
local_workflow="$local_gate/.github/workflows/ci.yml"

expect_local_selections() {
  local description=$1
  expected=$(yq -o=json '.jobs' "$local_workflow" | jq -r --arg shard_expr "\${{ matrix.shard }}" --arg total_expr "\${{ strategy.job-total }}" --arg previous_expr "\${{ matrix.previous }}" '
    . as $jobs
    | (["e2e-gate-1-shards", "e2e-gate-2-shards"][]
       | $jobs[.] as $job
       | ($job.strategy.matrix.shard | length | tostring) as $total
       | ($job.steps[] | select(.uses == "./.github/actions/run-e2e") | .with.args) as $args
       | $job.strategy.matrix.shard[] | tostring as $shard
       | $args | split($shard_expr) | join($shard)
       | split($total_expr) | join($total)),
      ($jobs["e2e-published-upgrades"] as $job
       | ($job.steps[] | select(.uses == "./.github/actions/run-e2e") | .with.args) as $args
       | $job.strategy.matrix.previous[] as $previous
       | $args | split($previous_expr) | join($previous))
  ')
  cases=$((cases + 1))
  if actual=$(env -u GANG_CONTROLLER_BINARY bash "$local_gate/tools/gate.sh" --list-e2e 2>"$scratch/local-error"); then
    if [[ $actual != "$expected" ]]; then fail "$description: local selections differ from CI"; fi
  else
    fail "$description: list failed: $(cat "$scratch/local-error")"
  fi
}

expect_local_selections 'local gate follows actual CI selections'
ci_selections=$expected
listed_selections=$actual
cases=$((cases + 1))
if ! yq -o=json '.jobs' "$local_workflow" | jq -e '
  [.["e2e-gate-1-shards"], .["e2e-gate-2-shards"] |
   .strategy.matrix.shard[]] | length == 16
' >/dev/null; then
  fail 'actual CI must have sixteen selections'
fi
cases=$((cases + 1))
if [[ $(printf '%s\n' "$actual" | sort -u | wc -l | tr -d ' ') != 17 ]]; then
  fail 'local gate must list sixteen shards and the N-1 published predecessor'
fi
for job in e2e-gate-1-shards e2e-gate-2-shards; do
  cp "$workflow" "$local_workflow"
  job="$job" yq -i '.jobs[strenv(job)].strategy.matrix.shard = [1, 2, 3]' "$local_workflow"
  expect_local_selections "$job follows a different valid matrix size"
  for matrix in '[]' '[1,3]' '[1,1]' '[1,"2"]' '[1,2.5]' '[0,1]'; do
    cp "$workflow" "$local_workflow"
    job="$job" matrix="$matrix" yq -i '.jobs[strenv(job)].strategy.matrix.shard = (strenv(matrix) | from_json)' "$local_workflow"
    expect failure "$job rejects invalid local matrix $matrix" bash "$local_gate/tools/gate.sh" --list-e2e
  done
done
cp "$workflow" "$local_workflow"
for args in '--unknown' '--list-e2e --unknown' '--list-e2e --list-e2e'; do
  read -r -a arguments <<<"$args"
  cases=$((cases + 1))
  status=0
  bash "$local_gate/tools/gate.sh" "${arguments[@]}" >"$scratch/output" 2>&1 || status=$?
  if [[ $status -ne 2 ]]; then fail "local gate rejects $args with status 2 (got $status)"; fi
done
cases=$((cases + 1))
if [[ -e $local_gate/tools/lint-called ]]; then fail 'list and invalid arguments must not invoke lint'; fi

# Normal mode rejects a missing or unreadable controller before invoking lint.
cases=$((cases + 1))
if env -u GANG_CONTROLLER_BINARY bash "$local_gate/tools/gate.sh" >"$scratch/output" 2>&1; then
  fail 'normal local gate must reject an unset controller binary'
elif ! grep -q 'GANG_CONTROLLER_BINARY' "$scratch/output"; then
  fail 'missing controller binary must produce an actionable diagnostic'
fi
for binary in '' "$scratch/nonexistent-controller" "$scratch"; do
  cases=$((cases + 1))
  if GANG_CONTROLLER_BINARY="$binary" bash "$local_gate/tools/gate.sh" >"$scratch/output" 2>&1; then
    fail "normal local gate must reject invalid controller binary: $binary"
  elif ! grep -q 'GANG_CONTROLLER_BINARY' "$scratch/output"; then
    fail 'invalid controller binary must produce an actionable diagnostic'
  fi
done
touch "$scratch/unreadable-controller"
chmod 000 "$scratch/unreadable-controller"
if [[ ! -r $scratch/unreadable-controller ]]; then
  cases=$((cases + 1))
  if GANG_CONTROLLER_BINARY="$scratch/unreadable-controller" bash "$local_gate/tools/gate.sh" >"$scratch/output" 2>&1; then
    fail 'normal local gate must reject an unreadable controller binary'
  elif ! grep -q 'GANG_CONTROLLER_BINARY' "$scratch/output"; then
    fail 'unreadable controller binary must produce an actionable diagnostic'
  fi
fi
cases=$((cases + 1))
if [[ -e $local_gate/tools/lint-called ]]; then fail 'invalid controller binary must not invoke lint'; fi
touch "$scratch/controller"

# Substitute only the heavyweight tools so the real normal-mode dispatch can run.
cat >"$local_gate/tools/lint.sh" <<'EOF'
#!/usr/bin/env bash
exit 0
EOF
cat >"$local_gate/tools/ci-targets.sh" <<'EOF'
#!/usr/bin/env bash
if [[ ${1:-} == --query ]]; then
  printf '%s\n' '//fixture:target'
else
  cat
fi
EOF
cat >"$local_gate/tools/bazel" <<'EOF'
#!/usr/bin/env bash
case "$1" in
  test|build) exit 0 ;;
  cquery) printf '%s\n' "$(dirname "$0")/../bundle/local" ;;
  *) exit 1 ;;
esac
EOF
cat >"$local_gate/tools/e2e-gate.sh" <<'EOF'
#!/usr/bin/env bash
shift 2
{
  printf '%s' "$1"
  shift
  printf ' %s' "$@"
  printf '\n'
} >>tools/e2e-calls
EOF
chmod +x "$local_gate/tools/lint.sh" "$local_gate/tools/ci-targets.sh" "$local_gate/tools/bazel" "$local_gate/tools/e2e-gate.sh"
cases=$((cases + 1))
if GANG_CONTROLLER_BINARY="$scratch/controller" BAZEL="$local_gate/tools/bazel" bash "$local_gate/tools/gate.sh" >"$scratch/output" 2>&1; then
  calls=$(cat "$local_gate/tools/e2e-calls")
  if [[ $calls != "$ci_selections" ]]; then
    fail 'normal local gate calls must match CI'
  fi
  if [[ $calls != "$listed_selections" ]]; then
    fail 'normal local gate calls must match list mode'
  fi
else
  fail "normal local gate failed: $(cat "$scratch/output")"
fi
printf '%d cases, %d failures\n' "$cases" "$failures"
exit "$((failures > 0))"
