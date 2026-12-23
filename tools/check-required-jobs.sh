#!/usr/bin/env bash
# Guard the PR preflight and the merge-queue validation graph.
set -euo pipefail

if (( $# > 4 )); then
  echo "usage: $0 [ci.yml [pr.yml [e2e.yml [vfs-vm.yml]]]]" >&2
  exit 2
fi
script_dir=$(cd "$(dirname "$0")" && pwd)
ci=${1-"$script_dir/../.github/workflows/ci.yml"}
pr=${2-"$script_dir/../.github/workflows/pr.yml"}
e2e=${3-"$script_dir/../.github/workflows/e2e.yml"}
vfs=${4-"$script_dir/../.github/workflows/vfs-vm.yml"}
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
yq -o=json '.' "$ci" >"$scratch/ci.json"
yq -o=json '.' "$pr" >"$scratch/pr.json"
yq -o=json '.' "$e2e" >"$scratch/e2e.json"
yq -o=json '.' "$vfs" >"$scratch/vfs.json"

jq -en --slurpfile ci "$scratch/ci.json" --slurpfile pr "$scratch/pr.json" --slurpfile e2e "$scratch/e2e.json" --slurpfile vfs "$scratch/vfs.json" '
  def require($ok; $message): if $ok then . else error($message) end;
  def deps: (.needs // [] | if type == "string" then [.] else . end | sort);
  def scope: (.if // "" | gsub("^\\$\\{\\{\\s*|\\s*\\}\\}$"; "") | gsub("^\\s+|\\s+$"; ""));
  def checked($dep):
    . as $job
    | require(($job.steps | type) == "array" and ($job.steps | length) == 1
       and $job.steps[0].uses == null and $job.steps[0].if == null and $job.steps[0].shell == "bash" and ($job.steps[0].run | type) == "string"
       and $job.steps[0].env.RESULT == ("${{ needs." + $dep + ".result }}")
       and ($job.steps[0].run | gsub("\\s+$"; "")) == "test \"$RESULT\" = success"; "status job must check the dependency result in its only step");
  def readiness($dep; $condition):
    require(deps == [$dep]; "readiness must depend only on " + $dep)
    | require(scope == $condition; "readiness condition is unsafe")
    | require(.name == "${{ matrix.check }}" and .strategy.matrix == {"check": ["lint", "cross", "linux-x86_64", "linux-arm64", "e2e-gate-1", "e2e-gate-2"]}; "readiness must expose exactly the six required checks")
    | checked($dep);
  def checkout:
    require((.uses == "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1") and (.with.ref == "${{ github.sha }}") and (.with."persist-credentials" == false) and .if == null; "checkout must use pinned action and github.sha without persisted credentials");
  def no_continue:
    require((."continue-on-error" == null or ."continue-on-error" == false) and .permissions == null
      and all(.steps[]?; ."continue-on-error" == null or ."continue-on-error" == false); "critical work must not continue on error or override permissions");
  def pr_job($dependencies; $event; $bazel; $minutes):
    no_continue | require(deps == $dependencies and ."timeout-minutes" == $minutes and scope == $event; "PR job must require its producers and be bounded")
    | require([.steps[]? | select((.uses // "") | startswith("actions/checkout@")) | checkout | select(.with."fetch-depth" == 0)] | length == 1; "PR job must check out the test merge with full history")
    | require([.steps[]? | select(.uses == "./.github/actions/setup-nix" and .with."cache-save" == null)] | length == 1; "PR job must set up Nix without saving its cache")
    | require([.steps[]? | select(.uses == "./.github/actions/setup-bazel") | .with] == [$bazel]; "PR job must use its trusted x86 baseline read-only");
  def pr_job($dependencies; $event): pr_job($dependencies; $event; {"cache-job":"linux-x86_64","restore-only":"true"}; 30);
  def pr_job($dependencies): pr_job($dependencies; "github.event_name == '\''pull_request'\''");
  def pr_phase($phase; $command):
    require([.steps[]? | select(.name == $phase and (.run // "" | contains($command)) and .env.BASE == "${{ github.event.pull_request.base.sha }}" and .env.HEAD == "${{ github.sha }}" and .if == null and ."timeout-minutes" == 24)] | length == 1; "PR phase must run bounded validation: " + $phase);
  def artifact_downloads:
    [.steps[] | select(.uses == "./.github/actions/download-artifact") | [.with.name, .with.pattern, .with["run-id"], .with["github-token"], .with.repository]];
  def cold: .if == "env.BAZEL_BASELINE_KEY == \u0027\u0027";
  def workspace_seed($name):
    require([.steps[] | select((.uses // "") | startswith("actions/upload-artifact@")) | select(cold and .with.name == $name and .with.path == "${{ runner.temp }}/workspace-working-set.tar.zst" and .with."if-no-files-found" == "error")] | length == 1; "cold workspace seed must publish");
  def seed_job($needs; $seeds):
    no_continue
    | require(deps == $needs and ."timeout-minutes" == 30 and scope == "github.event_name == '\''pull_request'\''"; "cold seeds must require their producers and be bounded")
    | require(.strategy == {"fail-fast":false,"matrix":{"seed":$seeds}}; "cold preflight requires all dependency seeds")
    | require([.steps[] | select((.uses // "") | startswith("actions/checkout@")) | checkout] | length == 1; "seeds must use the same merge SHA")
    | require([.steps[] | select(.uses == "./.github/actions/setup-bazel") | .with] == [{"cache-job":"linux-x86_64","restore-only":"true","lookup-only":"true"}]; "seeds must look up the trusted baseline without publishing")
    | require([.steps[] | select(.name == "Build cold dependency seed" and .if == "env.BAZEL_BASELINE_KEY == '\'''\''" and ."timeout-minutes" == 24 and .run == "tools/ci-seeds.sh build \"$SEED\"")] | length == 1; "run bounded dependency builds on cache miss")
    | require([.steps[] | select((.uses // "") | startswith("actions/upload-artifact@")) | select(.if == "env.BAZEL_BASELINE_KEY == '\'''\''" and .with.name == "preflight-dependencies-${{ matrix.seed }}" and .with."if-no-files-found" == "error")] | length == 1; "cold seeds must publish");
  "e2e-published-upgrades" as $upgrades
  | ["nix-vm", "vfs-linux-vm", "lint-checks", "linux-x86_64-shards", "linux-x86_64-bundle", "linux-arm64-bundle", "linux-arm64-checks", "cross-build", "darwin-check", "macos", "e2e-gate-1-shards", "e2e-gate-2-shards", $upgrades] as $critical
  | $ci[0] as $c | $pr[0] as $p | $e2e[0] as $e | $vfs[0] as $v
  | {"e2e-gate-1-shards":"gate-1","e2e-gate-2-shards":"gate-2",($upgrades):"published-upgrades"} as $callers
  # A caller of the shared VFS VM workflow calls it with nothing else, and runs only in its own event.
  | def vfs_caller($event; $needs_):
      require(.uses == "./.github/workflows/vfs-vm.yml" and .with == null and (.steps == null) and (.["runs-on"] == null) and (.strategy == null) and (.secrets == null) and .permissions == null; "a VFS VM caller must call the shared workflow and nothing else")
      | require(deps == $needs_ and scope == $event; "a VFS VM caller must run only in its own event, after what decides it")
      | no_continue;
  # A caller of the shared e2e workflow runs exactly one gate of it, needs the bundle that produced the harness, and nothing else.
  def e2e_caller($gate; $event; $needs_):
      require(.uses == "./.github/workflows/e2e.yml" and .with == {"gate":$gate} and (.steps == null) and (.["runs-on"] == null) and (.strategy == null) and (.secrets == null) and .permissions == null; "an e2e caller must call the shared workflow with its gate and nothing else")
      | require(deps == $needs_ and scope == $event; "an e2e caller must wait for the bundle that built the harness and run only in its own event")
      | no_continue;
  $c | require((.on | keys) == ["merge_group"] and .on.merge_group.types == ["checks_requested"]; "CI must trigger only for requested merge groups")
  | require(.permissions == {"contents":"read","actions":"read"}; "CI permissions must be read-only")
  | require((.jobs | keys | sort) == (($critical + ["linux-workspace-seeds", "readiness", "release-validation"]) | sort); "unexpected or missing full CI job")
  | .jobs as $jobs
  | reduce $critical[] as $id (.;
      $jobs[$id] | require(type == "object"; "missing critical job " + $id)
      | if $callers[$id] != null then e2e_caller($callers[$id]; "github.event_name == '\''merge_group'\''"; ["linux-x86_64-bundle"])
        elif $id == "vfs-linux-vm" then vfs_caller("github.event_name == '\''merge_group'\''"; []) else
      require(scope == (if $id == "macos" then "github.event_name == '\''merge_group'\'' && !github.event.repository.private" else "github.event_name == '\''merge_group'\''" end); "unsafe event scope for " + $id)
      | require([.steps[]? | select((.uses // "") | startswith("actions/checkout@")) | checkout] | length == 1; "critical job must check out the queue SHA")
      | require(all(.steps[]?; .if == null or (.uses == "./.github/actions/save-bazel-cache" and .if == "always() && job.status == '\''success'\''") or (.with.name == "bazel-metrics-x86-bundle" and .if == "always()") or (($id == "linux-x86_64-shards" or $id == "linux-arm64-checks") and cold and (.uses == "./.github/actions/download-artifact" or .run == "tools/ci-seeds.sh install-workspace"))); "critical steps must not skip")
      | no_continue end)
  | reduce ($critical - ["linux-x86_64-shards", "linux-arm64-checks", "nix-vm", "e2e-gate-1-shards", "e2e-gate-2-shards", $upgrades])[] as $id (.; $jobs[$id] | require(deps == []; "unexpected dependency for " + $id))
  | $jobs["linux-workspace-seeds"] | no_continue
  | require(deps == [] and scope == "github.event_name == '\''merge_group'\''" and ."timeout-minutes" == 55; "queue workspace producers must be bounded and queue-only")
  | require([.strategy.matrix.include[] | [.arch, ."cache-job", ."public-runner"]] == [["x86","linux-x86_64","ubuntu-24.04"],["arm","linux-arm64","ubuntu-24.04-arm"]]; "queue must seed both native architectures")
  | require([.steps[] | select((.uses // "") | startswith("actions/checkout@")) | checkout] | length == 1; "queue seeds must check out the same SHA")
  | require([.steps[] | select(.uses == "./.github/actions/setup-bazel" and .if == null) | .with] == [{"cache-job":"${{ matrix.cache-job }}","restore-only":"true","lookup-only":"true","local-cpus":"4"}]; "queue seeds must use the native fastbuild slots and look up the baseline without publishing")
  | require([.steps[] | select(cold and .run == "bazel build //:gang" and ."timeout-minutes" == 45)] | length == 1; "build the fastbuild workspace only on a baseline miss")
  | require([.steps[] | select(cold and .run == "tools/ci-seeds.sh pack-workspace \"$ARCH\"" and .env.ARCH == "${{ matrix.arch }}" and ."timeout-minutes" == 4)] | length == 1; "queue must pack the architecture workspace seed")
  | workspace_seed("queue-workspace-${{ matrix.arch }}")
  | reduce [{id:"linux-x86_64-shards",arch:"x86"},{id:"linux-arm64-checks",arch:"arm"}][] as $job (.;
      $jobs[$job.id] | ("queue-workspace-" + $job.arch) as $name
      | require(deps == ["linux-workspace-seeds"] and artifact_downloads == [[$name,null,null,null,null]]; "queue checks must consume their workspace seed")
      | require([.steps[] | select(cold and (.with.name == $name or .run == "tools/ci-seeds.sh install-workspace"))] | length == 2; "queue checks must install the workspace seed on a baseline miss"))
  | $v | require((.on | keys) == ["workflow_call"]; "the VFS VM workflow must be callable and nothing else")
  | require(.permissions == {"contents":"read","actions":"read"}; "VFS VM permissions must be read-only")
  | require(.defaults.run.shell == "nix develop -c bash --noprofile --norc -euo pipefail {0}"; "VFS VM must run in the default devshell")
  | require((.jobs | keys) == ["vfs-linux-vm"]; "the VFS VM workflow must define exactly its job")
  | .jobs["vfs-linux-vm"] | no_continue
  | require(.if == null; "the VFS VM job must run whenever it is called")
  | require([.steps[]? | select((.uses // "") | startswith("actions/checkout@")) | checkout] | length == 1; "VFS VM must check out the SHA of its caller")
  | require(."runs-on" == $jobs["nix-vm"]."runs-on" and ."timeout-minutes" == 60 and .strategy == null; "VFS VM must use the bounded x86 KVM runner")
  | require([.steps[]? | select(.uses == "./.github/actions/setup-nix" and .with == {"kvm":"true"})] | length == 1; "VFS VM must enable KVM")
  | require([.steps[]? | select(.uses == "./.github/actions/setup-bazel" and .with == {"cache-job":"linux-x86_64", "restore-only":"true"})] | length == 1; "VFS VM must restore the x86 cache")
  | require([.steps[]? | select(.run == "bazel test --config=local --test_env=VFS_NIX=\"$(command -v nix)\" //e2e:vfs_linux_vm" and ."timeout-minutes" == 55 and .shell == null and .env == null)] | length == 1; "VFS VM must run the local Bazel test in the default devshell")
  | $jobs["nix-vm"] | require(deps == ["linux-arm64-bundle", "linux-x86_64-bundle"]; "Nix VM checks must depend on both bundles")
  | require(.strategy == {"fail-fast":false,"matrix":{"shard":[1,2,3,4]}}; "Nix VM checks must run all four shards")
  | require([.steps[]? | select(.uses == "./.github/actions/setup-bazel")] | length == 0; "Nix VM checks must reuse binaries")
  | require([.steps[]? | select(.run == "tools/lint.sh --nix-vm") | .env] == [{"GANG_X86_64_BINARY":"${{ runner.temp }}/gang-x86_64/gang-x86_64-unknown-linux-musl", "GANG_ACTION_NETWORK_BINARY":"${{ runner.temp }}/action-network/action_network", "GANG_CONTROLLER_BINARY":"${{ runner.temp }}/controller-arm64/gang-aarch64-unknown-linux-musl", "NIX_VM_SHARD":"${{ matrix.shard }}/${{ strategy.job-total }}", "NIX_CHECK_RESULTS":"${{ runner.temp }}/nix-check-results"}]; "Nix VM inputs must use same-run artifacts and all shards")
  | require([.steps[]? | select(.uses == "./.github/actions/download-artifact") | .with] | sort_by(.name) == ([{"name":"gang-x86_64-unknown-linux-musl","path":"${{ runner.temp }}/gang-x86_64"},{"name":"action-network-x86_64","path":"${{ runner.temp }}/action-network"},{"name":"gang-aarch64-unknown-linux-musl","path":"${{ runner.temp }}/controller-arm64"}] | sort_by(.name)); "Nix VM artifacts must be downloaded")
  | reduce ["nix-vm", "vfs-linux-vm", "lint-checks", "linux-x86_64-shards", "linux-x86_64-bundle"][] as $id (.;
      $jobs[$id] | require((."runs-on" | strings | contains("linux-x64") and contains("ubuntu-24.04")); "x86 job must use x86 runners"))
  | $jobs["nix-vm"] | require([.steps[]? | select(.run == "tools/lint.sh --nix-vm")] | length == 1; "Nix VM checks must run")
  | $jobs["cross-build"] | require([.steps[]? | select(.run? | strings | contains("bazel build") and contains("--platforms=@zig_sdk//libc_aware/platform:linux_amd64_musl") and contains("//:gang"))] | length == 1; "ARM-to-x86 cross-build must run")
  | $jobs["linux-arm64-checks"] | require([.steps[]? | select(.name == "Test" and (.run | contains("bazel test") and contains("static_binary_test") and contains("hold_signal_test") and contains("postgres_test")))] | length == 1; "native ARM boundary checks must run")
  | $jobs["linux-x86_64-shards"] | require([.steps[]? | select(.name == "Select shard targets" and .run == "tools/ci-targets.sh --query --cache-probe | tools/ci-targets.sh \"$SHARD\" 4 > \"$RUNNER_TEMP/targets\"" and .env.SHARD == "${{ matrix.shard }}")] | length == 1; "x86 shard selection must use the full selector")
  | $jobs["linux-x86_64-shards"] | require([.steps[]? | select(.name == "Test" and (.run | contains("bazel test") and contains("--target_pattern_file=\"$RUNNER_TEMP/targets\"")))] | length == 1; "x86 shard tests must execute selected targets")
  | $jobs["release-validation"]
  | require(.steps[0].env.NEEDS_RESULTS == "${{ join(needs.*.result, '\'' '\'') }}"; "release validation must receive every dependency result")
  | require(deps == ($critical | sort); "release validation must directly depend on all critical jobs")
  | require(scope == "always() && github.event_name == '\''merge_group'\''"; "release validation must always run on merge groups")
  | no_continue
  | require((.steps | length) == 1 and .steps[0].if == null and .steps[0].shell == "bash" and (.steps[0].run | type) == "string"; "release validation must have one unconditional Bash result-checking step")
  | $jobs.readiness | readiness("release-validation"; "always() && github.event_name == '\''merge_group'\''") | no_continue
  | $jobs.macos | require(.["runs-on"] == "macos-15" and ([.steps[]? | select((.run // "") | contains("bazel test"))] | length) == 1 and ([.steps[]? | select(.uses == "./.github/actions/upload-gang")] | length) == 0; "macOS must test the Darwin crates on a hosted macOS runner and leave the release binary to release.yml")
  | $jobs["darwin-check"] | require((.["runs-on"] | contains("macos") | not) and ([.steps[]? | select(.run == "nix run .#darwin-check")] | length) == 1; "darwin-check must cross-check all Darwin Cargo targets on Linux")
  | [$jobs[].steps[]? | select((.uses // "") | startswith("actions/checkout@")) | checkout] | . as $checkouts
  | require(($checkouts | length) >= 10; "full jobs require checkouts")
  | $e
  | require((.on | keys) == ["workflow_call"] and .on.workflow_call.inputs.gate.required == true and .on.workflow_call.inputs.gate.type == "string" and (.on.workflow_call.inputs | keys) == ["gate"]; "the e2e workflow must be callable with only a gate")
  | require(.permissions == {"contents":"read","actions":"read"}; "e2e permissions must be read-only")
  | require((.jobs | keys | sort) == ["gate-1", "gate-2", "published-upgrades"]; "the e2e workflow must define exactly the three gates")
  | .jobs as $ej
  | reduce [{id:"gate-1",selection:"--gate 1"},{id:"gate-2",selection:"--gate 2 --additions"}][] as $g (.;
      $ej[$g.id] | no_continue
      | require(scope == "inputs.gate == '\''" + $g.id + "'\''" and ."timeout-minutes" == 15; "an e2e gate must run only when called for and be bounded")
      | require((."runs-on" | strings | contains("linux-x64") and contains("ubuntu-24.04")); "x86 job must use x86 runners")
      | require([.steps[]? | select((.uses // "") | startswith("actions/checkout@")) | checkout] | length == 1; "an e2e gate must check out the SHA of its caller")
      | require([.steps[]? | select(.uses == "./.github/actions/setup-nix" and .with == null and .if == null)] | length == 1; "an e2e gate must set up Nix itself, not inside the nested run-e2e action")
      | require(.strategy == {"fail-fast":false,"matrix":{"shard":[1,2,3,4,5,6,7,8]}}; "E2E must run all eight shards")
      | require([.steps[]? | select(.uses == "./.github/actions/run-e2e") | .with.args] == [$g.selection + " --shard ${{ matrix.shard }}/${{ strategy.job-total }}"]; "incorrect E2E selection"))
  | $ej["published-upgrades"] | no_continue
  | require(scope == "inputs.gate == '\''published-upgrades'\''" and ."timeout-minutes" == 15; "published upgrades must run only when called for and be bounded")
  | require((."runs-on" | strings | contains("linux-x64") and contains("ubuntu-24.04")); "x86 job must use x86 runners")
  | require([.steps[]? | select((.uses // "") | startswith("actions/checkout@")) | checkout] | length == 1; "published upgrades must check out the SHA of their caller")
  | require([.steps[]? | select(.uses == "./.github/actions/setup-nix" and .with == null and .if == null)] | length == 1; "published upgrades must set up Nix themselves, not inside the nested run-e2e action")
  | require(.strategy == {"fail-fast":false,"matrix":{"previous":["n1"]}}; "published upgrades must run the N-1 release from the x86 bundle")
  | require([.steps[]? | select(.uses == "./.github/actions/run-e2e") | .with.args] == ["--previous-pair ${{ matrix.previous }} --gate 2 --scenario n1-retirement"]; "published upgrades must run only the N-1 retirement scenario with each selected pair")
  | $jobs["linux-x86_64-shards"]
  | require(.strategy.matrix == {"shard":[1,2,3,4]}; "x86 must run four shards")
  | require([.steps[]? | select(.uses == "./.github/actions/save-bazel-cache") | select(.with.mode == "export" and .with.shard == "x86-${{ matrix.shard }}")] | length == 1; "x86 shards must export working sets")
  | $jobs["lint-checks"]
  | require([.steps[]? | select((.uses // "") | startswith("actions/checkout@")) | select(.with."fetch-depth" == 0)] | length == 1; "portable lint requires full checkout history")
  | require([.steps[]? | select(.run == "tools/lint.sh --portable")] | length == 1; "portable lint must run")
  | require([.steps[]? | select(.uses == "./.github/actions/save-bazel-cache") | select(.with.mode == "export" and .with.shard == "x86-lint")] | length == 1; "lint must export its working set")
  | reduce ["lint-checks", "linux-x86_64-shards", "linux-arm64-checks", "cross-build", "macos"][] as $id (.;
      $jobs[$id] | require([.steps[]? | select(.uses == "./.github/actions/setup-bazel" and .with."compilation-mode" != null)] | length == 0; "correctness checks must use fastbuild"))
  | reduce [{id:"linux-arm64-bundle", shard:"arm64-bundle"}, {id:"linux-arm64-checks", shard:"arm64-checks"}, {id:"cross-build", shard:"arm64-cross"}][] as $arm (.;
      $jobs[$arm.id] | require([.steps[]? | select(.uses == "./.github/actions/setup-bazel" and .with."cache-job" == "linux-arm64" and .with."restore-only" == "true")] | length == 1; "ARM jobs must restore the shared ARM cache")
      | require([.steps[]? | select(.uses == "./.github/actions/save-bazel-cache" and .with.mode == "export" and .with.shard == $arm.shard and .with.prune == "true")] | length == 1; "ARM jobs must export their working set"))
  | require([$jobs["linux-arm64-checks"].steps[]? | select(.run == "tools/check-action-shell.sh" and (."timeout-minutes" | type) == "number")] | length == 1; "the fastbuild action audit must have a bounded check step")
  | reduce ["linux-x86_64-bundle", "linux-arm64-bundle"][] as $id (.;
      $jobs[$id] | (if $id == "linux-x86_64-bundle" then "x86_64" else "aarch64" end) as $arch
      | require([.steps[]? | select(.uses == "./.github/actions/setup-bazel" and .with."compilation-mode" == "opt")] | length == 1; "bundle must use the optimized release mode")
      | require([.steps[]? | select(.run == "tools/check-action-shell.sh")] | length == 0; "release bundles must not run the fastbuild action audit")
      | require([.steps[]? | select(.run? | strings | contains("bazel build") and contains("//:gang") and contains("//crates/gang-e2e:bundle"))] | length == 1; "bundle must build gang and harness")
      | require([.steps[]? | select(.uses == "./.github/actions/upload-gang")] | length == 1; "bundle must upload gang")
      | require(if $arch == "x86_64" then [.steps[]? | select(.uses == "./.github/actions/e2e-harness")] | length == 1
                else [.steps[]? | select((.uses // "") | startswith("actions/upload-artifact@")) | select(.with.name == ("e2e-harness-" + $arch) and .with."if-no-files-found" == "error")] | length == 1 end; "bundle must export its harness"))
  | $jobs["linux-x86_64-bundle"]
  | require([.steps[]? | select((.uses // "") | startswith("actions/upload-artifact@")) | select(.with.name == "gang-upgrade-fixture" and .with.path == "${{ runner.temp }}/gang-upgrade-fixture.json" and .with."if-no-files-found" == "error")] | length == 1; "bundle must export the required release fixture")
  | require([.steps[]? | select(.uses == "./.github/actions/save-bazel-cache" and .with.mode == "export" and .with.shard == "x86-bundle" and .with.prune == "true")] | length == 1; "x86 bundle must export its own working set")
  | require([.steps[]? | select(.name == "Build gang and e2e harness" and (.run | contains("//crates/gang-e2e:action_network")))] | length == 1; "bundle must build action network")
  | require([.steps[]? | select(.with.name == "action-network-x86_64" and .with.path == "${{ runner.temp }}/action_network" and .with."if-no-files-found" == "error")] | length == 1; "bundle must upload action network")
  | require([.steps[]? | select(.name == "Collect action network binary" and (.run | contains("//crates/gang-e2e:action_network")))] | length == 1; "bundle must collect action network")
  | require([.steps[]? | select(.with.name == "bazel-metrics-x86-bundle" and .uses == "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9" and .if == "always()" and .with."retention-days" == 7 and (.with.path | contains("bazel-build.bep.json") and contains("bazel-build.profile.gz")))] | length == 1; "bundle metrics must always be exported")
  | (.steps | to_entries) as $steps
  | require(([$steps[] | select(.value.name == "Build gang and e2e harness") | .key] | first) < ([$steps[] | select(.value.uses == "./.github/actions/upload-gang") | .key] | first); "bundle must be built before upload")
  | $p | require((.on | keys) == ["pull_request"]; "PR workflow must trigger only on pull_request")
  | require(.permissions == {"contents":"read","actions":"read"}; "PR permissions must be read-only")
  | require((.jobs | keys | sort) == ["binary", "darwin", "dependencies", "e2e-bundle", "e2e-gate-1-shards", "e2e-gate-2-shards", "e2e-published-upgrades", "foundations", "preflight", "readiness", "vfs-linux-vm"]; "unexpected or missing PR job")
  | require(all(.jobs[].steps[]?; ((.uses // "") | (startswith("actions/cache/save@") or . == "./.github/actions/save-bazel-cache") | not)); "PR preflight cannot publish persistent cache state")
  | $p.jobs.foundations | seed_job([]; ["aws-common","tofu"])
  | require(artifact_downloads == []; "foundation seeds must not restore run artifacts")
  | $p.jobs.dependencies | seed_job(["foundations"]; ["aws-ec2","aws-storage"])
  | require(artifact_downloads == [["preflight-dependencies-aws-common",null,null,null,null]]; "AWS dependency jobs must consume their shared seed")
  | require([.steps[] | select(.run == "tools/ci-seeds.sh restore aws-common" and .if == "env.BAZEL_BASELINE_KEY == '\'''\''")] | length == 1; "AWS seed builds must restore shared dependencies")
  | $p.jobs.binary | pr_job(["dependencies"])
  | pr_phase("Run binary preflight"; "timeout --signal=INT --kill-after=30s 23m tools/ci-pr.sh \"$BASE\" \"$HEAD\" binary\n")
  | require(.outputs == {"e2e":"${{ steps.binary-preflight.outputs.e2e }}","vfs_vm":"${{ steps.binary-preflight.outputs.vfs_vm }}"} and ([.steps[] | select(.name == "Run binary preflight" and .id == "binary-preflight")] | length) == 1; "the binary job must publish whether the e2e scenarios and the VFS VM test run")
  | require([.steps[] | select(.name == "Run binary preflight" and (.run | contains("tools/ci-seeds.sh verify \"$GANG_CI_EXECUTION_LOG\"")))] | length == 1; "cold binary must prove SDK cache hits")
  | require(artifact_downloads == [[null,"preflight-dependencies-aws-*",null,null,null]]; "binary may consume only AWS seeds")
  | require([.steps[] | select(.run == "tools/ci-seeds.sh restore aws-common aws-ec2 aws-storage" and .if == "env.BAZEL_BASELINE_KEY == '\'''\''")] | length == 1; "binary must restore all AWS seeds")
  | require([.steps[]? | select((.uses // "" | startswith("actions/upload-artifact@")) and .with.name == "preflight-workspace" and .with."if-no-files-found" == "error" and .if == "env.BAZEL_BASELINE_KEY == '\'''\''")] | length == 1; "successful cold binary must publish the workspace seed")
  | require([.steps[] | select(cold and .run == "tools/ci-seeds.sh pack-workspace x86" and ."timeout-minutes" == 4)] | length == 1; "PR binary must pack the shared workspace seed")
  | workspace_seed("preflight-workspace")
  | $p.jobs.preflight | pr_job(["binary"])
  | require(.strategy == {"fail-fast":false,"matrix":{"phase":["portable","checks-1","checks-2","checks-3","checks-4","checks-5","checks-fixtures-1","checks-fixtures-2"]}}; "preflight must cover every check phase without cancelling other shards")
  | pr_phase("Run PR preflight"; "timeout --signal=INT --kill-after=30s 23m tools/ci-pr.sh \"$BASE\" \"$HEAD\" \"$PHASE\"\n")
  | require([.steps[]? | select(.name == "Run PR preflight" and .env.PHASE == "${{ matrix.phase }}")] | length == 1; "preflight must receive the selected phase")
  | require(artifact_downloads == [["preflight-workspace",null,null,null,null],["preflight-dependencies-tofu",null,null,null,null]]; "preflight may consume only workspace and OpenTofu seeds")
  | require([.steps[] | select(cold and (.run // "" | contains("tools/ci-seeds.sh install-workspace")))] | length == 1; "preflight must install the shared workspace seed")
  | $p.jobs.darwin
  | no_continue
  | require(deps == [] and ."timeout-minutes" == 30 and scope == "github.event_name == '\''pull_request'\''"; "the Darwin check must start at once and be bounded")
  | require([.steps[]? | select((.uses // "") | startswith("actions/checkout@")) | checkout] | length == 1; "the Darwin check must check out the synthetic merge")
  | require(([.steps[]? | select(.uses == "./.github/actions/setup-nix" and .with."cache-save" == null)] | length) == 1 and ([.steps[]? | select((.uses // "") | test("setup-bazel|download-artifact|upload-artifact"))] | length) == 0; "the Darwin check needs no Bazel setup and restores no seed")
  | pr_phase("Run Darwin preflight"; "timeout --signal=INT --kill-after=30s 23m tools/ci-pr.sh \"$BASE\" \"$HEAD\" darwin")
  | $p.jobs["e2e-bundle"] | pr_job(["binary"]; "github.event_name == '\''pull_request'\'' && needs.binary.outputs.e2e == '\''true'\''"; {"cache-job":"linux-x86_64","compilation-mode":"opt","restore-only":"true"}; 45)
  | require([.steps[]? | select(.name == "Build the e2e harness bundle" and (.run // "" | contains("timeout --signal=INT --kill-after=30s 39m tools/ci-pr.sh \"$BASE\" \"$HEAD\" e2e-bundle")) and .env.BASE == "${{ github.event.pull_request.base.sha }}" and .env.HEAD == "${{ github.sha }}" and .if == null and ."timeout-minutes" == 40)] | length == 1; "the e2e bundle must be built, bounded, from the optimized baseline")
  | require(artifact_downloads == []; "the e2e bundle is optimized and needs no fastbuild workspace seed")
  | require([.steps[]? | select(.uses == "./.github/actions/e2e-harness")] | length == 1; "the e2e bundle must publish the harness the e2e jobs download")
  | $p.jobs["e2e-gate-1-shards"] | e2e_caller("gate-1"; "github.event_name == '\''pull_request'\''"; ["e2e-bundle"])
  | $p.jobs["e2e-gate-2-shards"] | e2e_caller("gate-2"; "github.event_name == '\''pull_request'\''"; ["e2e-bundle"])
  | $p.jobs["e2e-published-upgrades"] | e2e_caller("published-upgrades"; "github.event_name == '\''pull_request'\''"; ["e2e-bundle"])
  | $p.jobs["vfs-linux-vm"] | vfs_caller("github.event_name == '\''pull_request'\'' && needs.binary.outputs.vfs_vm == '\''true'\''"; ["binary"])
  | $p.jobs.readiness
  | require(deps == ["binary", "darwin", "e2e-bundle", "e2e-gate-1-shards", "e2e-gate-2-shards", "e2e-published-upgrades", "preflight", "vfs-linux-vm"]; "readiness must wait for every PR gate, including the e2e jobs and the VFS VM test")
  | require(scope == "always() && github.event_name == '\''pull_request'\''"; "readiness condition is unsafe")
  | require(.name == "${{ matrix.check }}" and .strategy.matrix == {"check": ["lint", "cross", "linux-x86_64", "linux-arm64", "e2e-gate-1", "e2e-gate-2"]}; "readiness must expose exactly the six required checks")
  | require((.steps | length) == 1 and .steps[0].uses == null and .steps[0].if == null and .steps[0].shell == "bash" and .steps[0].env == {"CHECK":"${{ matrix.check }}","PREFLIGHT":"${{ needs.preflight.result }}","DARWIN":"${{ needs.darwin.result }}","E2E_SELECTED":"${{ needs.binary.outputs.e2e }}","BUNDLE":"${{ needs.e2e-bundle.result }}","GATE_1":"${{ needs.e2e-gate-1-shards.result }}","GATE_2":"${{ needs.e2e-gate-2-shards.result }}","UPGRADES":"${{ needs.e2e-published-upgrades.result }}","VFS_SELECTED":"${{ needs.binary.outputs.vfs_vm }}","VFS_VM":"${{ needs.vfs-linux-vm.result }}"}; "readiness must read the real result of every PR gate")
  | no_continue
  | true
' >/dev/null
# Exercise the PR readiness body: a PR passes a check only with the results of the gates it was selected to run.
jq -r '.jobs.readiness.steps[0].run' "$scratch/pr.json" >"$scratch/pr-readiness.sh"
pr_ready() {
  # CHECK E2E_SELECTED PREFLIGHT DARWIN BUNDLE GATE_1 GATE_2 UPGRADES [VFS_SELECTED VFS_VM]; the VFS VM test is not selected unless said
  CHECK=$1 E2E_SELECTED=$2 PREFLIGHT=$3 DARWIN=$4 BUNDLE=$5 GATE_1=$6 GATE_2=$7 UPGRADES=$8 VFS_SELECTED=${9-false} VFS_VM=${10-skipped} \
    bash --noprofile --norc -e -u -o pipefail "$scratch/pr-readiness.sh"
}
for check in lint cross linux-x86_64 linux-arm64; do
  pr_ready "$check" true success success success success success success || { echo "PR readiness rejects $check with every gate green" >&2; exit 1; }
  pr_ready "$check" false success success skipped skipped skipped skipped || { echo "PR readiness rejects $check of a PR that skips the e2e scenarios" >&2; exit 1; }
  if pr_ready "$check" true failure success success success success success; then echo "PR readiness accepted a failed preflight for $check" >&2; exit 1; fi
  if pr_ready "$check" true success skipped success success success success; then echo "PR readiness accepted a skipped Darwin check for $check" >&2; exit 1; fi
done
for gate in e2e-gate-1 e2e-gate-2; do
  pr_ready "$gate" true success success success success success success || { echo "PR readiness rejects $gate with every gate green" >&2; exit 1; }
  pr_ready "$gate" false success success skipped skipped skipped skipped || { echo "PR readiness rejects $gate of a PR that skips the e2e scenarios" >&2; exit 1; }
  # A shard that failed, was cancelled or never ran fails the check, whether or not the preflight passed.
  for bad in failure cancelled skipped ""; do
    if pr_ready "$gate" true success success success "$bad" "$bad" "$bad"; then echo "PR readiness accepted a $bad e2e shard result for $gate" >&2; exit 1; fi
    if pr_ready "$gate" true success success "$bad" success success success; then echo "PR readiness accepted a $bad e2e bundle for $gate" >&2; exit 1; fi
  done
  # Skipping is legitimate only when the selector said to skip: a selected run that was skipped, or a run when none was selected, fails.
  if pr_ready "$gate" false success success success success success success; then echo "PR readiness accepted e2e results nobody selected for $gate" >&2; exit 1; fi
  if pr_ready "$gate" "" success success skipped skipped skipped skipped; then echo "PR readiness accepted a missing selection for $gate" >&2; exit 1; fi
done
if pr_ready e2e-gate-2 true success success success success success failure; then echo "PR readiness accepted failed published upgrades" >&2; exit 1; fi
# e2e-gate-1 does not depend on the upgrades, and e2e-gate-2 does not depend on gate 1.
pr_ready e2e-gate-1 true success success success success success failure || { echo "e2e-gate-1 must not depend on the published upgrades" >&2; exit 1; }
if pr_ready e2e-gate-1 true success success success failure success success; then echo "e2e-gate-1 accepted a failed gate 1" >&2; exit 1; fi
if pr_ready e2e-gate-2 true success success success success failure success; then echo "e2e-gate-2 accepted a failed gate 2" >&2; exit 1; fi
if pr_ready e2e-gate-2 true success success success success success cancelled; then echo "e2e-gate-2 accepted cancelled upgrades" >&2; exit 1; fi
# The VFS VM test belongs to the linux-x86_64 check: a selected run must have passed, an unselected one must have been skipped,
# and a skip nobody decided on is a failure.
pr_ready linux-x86_64 true success success success success success success true success || { echo "PR readiness rejects linux-x86_64 with the VFS VM test green" >&2; exit 1; }
pr_ready linux-x86_64 false success success skipped skipped skipped skipped false skipped || { echo "PR readiness rejects linux-x86_64 of a PR that skips the VFS VM test" >&2; exit 1; }
for bad in failure cancelled skipped ""; do
  if pr_ready linux-x86_64 true success success success success success success true "$bad"; then echo "PR readiness accepted a $bad VFS VM result for linux-x86_64" >&2; exit 1; fi
done
if pr_ready linux-x86_64 true success success success success success success false success; then echo "PR readiness accepted a VFS VM run nobody selected" >&2; exit 1; fi
if pr_ready linux-x86_64 true success success success success success success "" skipped; then echo "PR readiness accepted a missing VFS VM selection" >&2; exit 1; fi
# The other checks do not wait on the VFS VM test, and the e2e checks do not either.
for check in lint cross linux-arm64 e2e-gate-1 e2e-gate-2; do
  pr_ready "$check" true success success success success success success true failure || { echo "$check must not depend on the VFS VM test" >&2; exit 1; }
done
# Exercise the workflow's actual release result check, not a copy of its logic.
jq -r '.jobs["release-validation"].steps[0].run' "$scratch/ci.json" >"$scratch/release.sh"
release() { MACOS_RESULT=$1 PRIVATE=$2 NEEDS_RESULTS=$3 bash --noprofile --norc -e -u -o pipefail "$scratch/release.sh"; }
good="success success success success success success success success success success success success success"
if ! release success false "$good"; then
  echo "release validation rejects successful jobs" >&2
  exit 1
fi
for ((i = 0; i < 13; i++)); do
  for bad in failure cancelled skipped missing; do
    read -r -a results <<<"$good"
    if [[ $bad == missing ]]; then
      unset 'results[i]'
    else
      results[i]=$bad
    fi
    if release success false "${results[*]}"; then
      echo "release validation accepted $bad at dependency $i" >&2
      exit 1
    fi
  done
done
# A private mirror has no macOS runner: exactly the macOS job may be skipped there, and nothing else.
mirror="skipped success success success success success success success success success success success success"
if ! release skipped true "$mirror"; then
  echo "release validation rejects a private mirror's skipped macOS job" >&2
  exit 1
fi
if release skipped false "$good" || release success true "$good"; then
  echo "release validation accepted a macOS result that does not match the repository's visibility" >&2
  exit 1
fi
