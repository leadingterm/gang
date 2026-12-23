#!/usr/bin/env bash
# Exercise cache eligibility, restore isolation, and Darwin source-copy safety.
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
cd "$script_dir/.."
scratch=$(mktemp -d "${TMPDIR:-/tmp}/gang-ci-cache-policy.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
scratch=$(cd "$scratch" && pwd -P)
cases=0
failures=0

translate() {
  local expr=$1
  local format="format('refs/heads/{0}', github.event.repository.default_branch)"
  if [[ $expr != "\${{"*'}}' ]]; then
    printf 'Expected a GitHub expression: %s\n' "$expr" >&2
    return 1
  fi
  expr=${expr#"\${{"}
  expr=${expr%'}}'}
  expr=${expr//"$format"/"\"\$DEFAULT_REF\""}
  expr=${expr//github.event_name/"\"\$EVENT\""}
  expr=${expr//github.ref/"\"\$REF\""}
  expr=${expr//github.job/"\"\$JOB\""}
  expr=${expr//runner.arch/"\"\$ARCH\""}
  expr=${expr//env.BAZEL_CACHE_JOB/"\"\$BAZEL_CACHE_JOB\""}
  expr=${expr//env.BAZEL_DISK_CACHE_SAVE/"\"\$SAVE\""}
  expr=${expr//runner.os/"\"\$OS\""}
  expr=${expr//steps.restore.outputs.cache-hit/"\"\$CACHE_HIT\""}
  expr=${expr//inputs.restore-only/"\"\$RESTORE_ONLY\""}
  expr=${expr//inputs.mode/"\"\$MODE\""}
  expr=${expr//inputs.shell/"\"\$CACHE_SHELL\""}
  expr=${expr//inputs.prune/"\"\$PRUNE\""}
  if [[ $expr != *'always()'* && $expr != *'success()'* ]]; then
    expr="success() && ($expr)"
  fi
  expr=${expr//"always()"/true}
  expr=${expr//"success()"/"(\"\$STATUS\" == 'success')"}
  if [[ $expr == *github.* || $expr == *inputs.* || $expr == *steps.* || $expr == *runner.* || $expr == *env.* || $expr == *'format('* ]]; then
    printf 'Unsupported GitHub expression: %s\n' "$expr" >&2
    return 1
  fi
  expr=${expr//\(/ ( }
  expr=${expr//\)/ ) }
  printf '%s' "$expr"
}

check() {
  local description=$1 expr=$2 expected=$3 actual
  cases=$((cases + 1))
  # Only the translated expression is shell code; fixture values stay quoted environment expansions.
  if [[ $expr == true || $expr == false ]]; then
    actual=$expr
  elif ! actual=$(bash --noprofile --norc -c "if [[ $expr ]]; then printf true; else printf false; fi"); then
    printf 'FAIL: %s (expression evaluation failed)\n' "$description" >&2
    failures=$((failures + 1))
    return
  fi
  if [[ $actual != "$expected" ]]; then
    printf 'FAIL: %s (expected %s, got %s)\n' "$description" "$expected" "$actual" >&2
    failures=$((failures + 1))
  fi
}

install_snapshot() {
  local -x HOME="$scratch/install" RUNNER_TEMP="$scratch/install/tmp" GITHUB_ENV="$scratch/install/env"
  local -x BAZEL_DISK_CACHE="$HOME/.cache/bazel-disk" BAZEL_REPOSITORY_CACHE="$HOME/.cache/bazel-repository"
  local -x BAZEL_CACHE_SNAPSHOT="$HOME/.cache/bazel-snapshot"
  local key
  printf -v key '%064x' 1
  mkdir -p "$RUNNER_TEMP" "$BAZEL_CACHE_SNAPSHOT/disk/ac/00" "$BAZEL_CACHE_SNAPSHOT/repository/content_addressable/sha256/$key"
  printf action >"$BAZEL_CACHE_SNAPSHOT/disk/ac/00/$key"
  printf archive >"$BAZEL_CACHE_SNAPSHOT/repository/content_addressable/sha256/$key/file"
  bash -euc 'nix() { shift 2; "$@"; }; source "$1"' bash "$restore_body"
  [[ ! -e $BAZEL_CACHE_SNAPSHOT && -f $BAZEL_DISK_CACHE/ac/00/$key && -f $BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$key/file ]]
}

check_darwin_guard() {
  local kind=$1 fixture checkout home target source expected spy output status dir command
  local failed=false
  cases=$((cases + 1))
  fixture="$scratch/darwin-$kind"
  checkout="$fixture/checkout"
  home="$fixture/cargo-home"
  target="$fixture/cargo-target"
  expected=$checkout
  case "$kind" in
    root) source=/ ;;
    checkout-child) source="$checkout/source" ;;
    checkout-parent) source=$fixture ;;
    home-child) source="$home/source"; expected=$home ;;
    home-parent) source="$fixture/source"; home="$source/home"; expected=$home ;;
    target-child) source="$target/source"; expected=$target ;;
    target-parent) source="$fixture/source"; target="$source/target"; expected=$target ;;
  esac
  mkdir -p "$checkout" "$home" "$target" "$fixture/source" "$fixture/bin"
  for dir in "$checkout" "$home" "$target" "$fixture/source"; do
    printf '%s' unchanged >"$dir/sentinel"
  done
  spy="$fixture/commands-called"
  # Run the real guard with devShell-pinned Bash; PATH spies prevent copying or compiling on a regression.
  for command in rsync cargo; do
    cat >"$fixture/bin/$command" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "${0##*/}" >>"$DARWIN_GUARD_SPY"
exit 97
SH
    chmod +x "$fixture/bin/$command"
  done
  if output=$(
    cd "$checkout"
    export PATH="$fixture/bin:$PATH"
    export DARWIN_GUARD_SPY=$spy DARWIN_SOURCE_DIR=$source CARGO_HOME=$home CARGO_TARGET_DIR=$target
    bash --noprofile --norc "$script_dir/darwin-check.sh" 2>&1
  ); then
    status=0
  else
    status=$?
  fi
  if [[ $status != 1 || $output != "Darwin source directory must not overlap the checkout or Cargo cache: $expected" ]]; then
    printf 'FAIL: Darwin %s did not reject the overlap with its guard diagnostic (status %s): %s\n' "$kind" "$status" "$output" >&2
    failed=true
  fi
  if [[ -e $spy ]]; then
    printf 'FAIL: Darwin %s invoked a copy/build command before rejecting the overlap\n' "$kind" >&2
    failed=true
  fi
  for dir in "$checkout" "$home" "$target" "$fixture/source"; do
    if [[ ! -f $dir/sentinel ]] || [[ $(<"$dir/sentinel") != unchanged ]]; then
      printf 'FAIL: Darwin %s changed the sentinel in %s\n' "$kind" "$dir" >&2
      failed=true
    fi
  done
  if [[ $failed == true ]]; then failures=$((failures + 1)); fi
}

setup=.github/actions/setup-bazel/action.yml
promotion=.github/workflows/cache-promotion.yml
save_action=.github/actions/save-bazel-cache/action.yml
yq -o=json '.' "$promotion" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  require(.on.push.branches == ["main"]; "promotion runs only for pushes to main") |
  require(.concurrency.group == "cache-promotion-${{ github.ref }}"; "promotion serializes per ref") |
  require(.concurrency["cancel-in-progress"] == false; "promotion never cancels a running promotion") |
  require(.permissions == {"contents":"read","actions":"read"}; "promotion reads by default") |
  require(.jobs.promote.permissions == {"contents":"read","actions":"write"}; "only the promote job writes actions") |
  require(.jobs.promote.strategy["max-parallel"] == 1; "promotions run one at a time") |
  require([.jobs.promote.steps[] | select(.uses == "./.github/actions/setup-nix") | .with["cache-save"]] == [null]; "promotion does not save the Nix cache") |
  require([.jobs.promote.strategy.matrix.include[] | [.arch, .["compilation-mode"], .["snapshot-budget"]]] ==
    [["x86","opt","1000000000"],["arm","opt","1000000000"],["x86","fastbuild","2250000000"],["arm","fastbuild","2000000000"]]; "promotion budgets per architecture and mode") |
  require([.jobs.select.steps[] | select(.name == "Select qualified queue run") | .run | contains("tools/queue_ci.py cache ")] == [true]; "promotion selects the queue run with queue_ci.py cache") |
  require([.jobs.promote.steps[] | .run // "" | select(test("bazel (build|test)"))] | length == 0; "promotion builds and tests nothing")
' >/dev/null
yq -o=json '.runs.steps' "$setup" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  [.[] | select((.uses // "") | startswith("actions/cache/"))] as $caches |
  require($caches | length == 1; "setup-bazel uses one cache action, found \($caches | length)") |
  require($caches[0].uses | startswith("actions/cache/restore@"); "setup-bazel only restores, found \($caches[0].uses)") |
  require($caches[0].with["restore-keys"] == "${{ steps.name.outputs.default-inputs }}"; "setup-bazel restores by the input fingerprint, found \($caches[0].with["restore-keys"])")
' >/dev/null
yq -o=json '.runs.steps' "$save_action" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  def expect($found; $wanted; $message): require($found == $wanted; "\($message): expected \($wanted | tojson), found \($found | tojson)");
  expect([.[] | select((.uses // "") | startswith("actions/cache/save@")) | .if]; ["steps.admit.outcome == '\''success'\''"]; "the cache is saved only after admission") |
  expect([.[] | select(.name == "Verify publication and retire the previous generation") | .if]; ["steps.verify.outcome == '\''success'\''"]; "the previous generation is retired only after verification") |
  expect([.[] | select(.id == "admit") | .if]; ["steps.current.outputs.current == '\''true'\''"]; "admission runs only for the current generation") |
  expect([.[] | select(.name == "Retire caches that no job can restore") | .if]; ["steps.current.outputs.current == '\''true'\''"]; "retirement runs only for the current generation") |
  expect([.[] | select(.name == "Prepare snapshot") | .shell]; ["nix develop -c bash --noprofile --norc -euo pipefail {0}"]; "the snapshot is prepared in the devShell")
' >/dev/null

bazel=$(yq -er '.runs.steps[] | select(.name == "Mark the start of the build") | .env.SAVE' "$setup")
yq -o=json '.runs.steps' .github/actions/setup-nix/action.yml | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  [.[] | select((.uses // "") | startswith("nix-community/cache-nix-action@")) | .with.save] as $saves |
  require($saves == ["false","false"]; "both Nix cache actions must not save: expected [\"false\",\"false\"], found \($saves | tojson)")
' >/dev/null
bazel=$(translate "$bazel")
restore=$(yq -er '.runs.steps[] | select(.id == "restore") | .if' "$setup")
restore=$(translate "\${{ $restore }}")
prepare=$(yq -er '.runs.steps[] | select(.id == "prepare") | .if' "$save_action")
prepare=$(translate "\${{ $prepare }}")
name_body="$scratch/name.sh"
configure_body="$scratch/configure.sh"
restore_body="$scratch/install.sh"
yq -er '.runs.steps[] | select(.id == "name") | .run' "$setup" > "$name_body"
yq -er '.runs.steps[] | select(.name == "Configure Bazel for this runner") | .run' "$setup" > "$configure_body"
yq -er '.runs.steps[] | select(.name == "Record restored Bazel cache") | .run' "$setup" > "$restore_body"

export EVENT=pull_request REF=refs/pull/1/merge DEFAULT_REF=refs/heads/main STATUS=success
export OS=Linux ARCH=X64 JOB=preflight BAZEL_CACHE_JOB=linux-x86_64
export CACHE_HIT=false RESTORE_ONLY=false CACHE_SHELL=''
export MODE=merge SAVE=false PRUNE=true
for event_case in 'pull_request refs/pull/1/merge false' 'merge_group refs/heads/main false' \
  'workflow_dispatch refs/heads/main false' 'push refs/heads/other false' 'push refs/tags/v0.4.9 false' \
  'push refs/heads/main true'; do
  read -r EVENT REF expected <<< "$event_case"
  check "$EVENT $REF Bazel save eligibility" "$bazel" "$expected"
  check "$EVENT $REF may restore the trusted cache" "$restore" true
done
RESTORE_ONLY=true
check 'restore-only disables Bazel publication on main' "$bazel" false
RESTORE_ONLY=false CACHE_HIT=true
check 'an exact hit must not overwrite an immutable generation' "$bazel" false
for arch_case in 'Linux X64 linux-arm64' 'Linux ARM64 linux-x86_64' 'macOS ARM64 linux-arm64'; do
  read -r OS ARCH BAZEL_CACHE_JOB <<< "$arch_case"
  check "$OS $ARCH $BAZEL_CACHE_JOB does not restore a foreign cache" "$restore" false
  check "$OS $ARCH $BAZEL_CACHE_JOB does not publish a foreign cache" "$bazel" false
done
OS=Linux ARCH=X64 BAZEL_CACHE_JOB=linux-x86_64
check 'prepare requires publication eligibility' "$prepare" false
SAVE=true
check 'eligible trusted main may prepare a merged snapshot' "$prepare" true
STATUS=failure
check 'failed promotion cannot prepare a snapshot' "$prepare" false
STATUS=success

mkdir "$scratch/bazel-home"
for config_case in 'fastbuild ci 2' 'fastbuild ci 4' 'opt release 2'; do
  read -r mode config expected_slots <<< "$config_case"
  : >"$scratch/env"
  : >"$scratch/outputs"
  HOME="$scratch/bazel-home" COMPILATION_MODE="$mode" CACHE_JOB=linux-x86_64 INPUTS=inputs RUN=123-2 \
    GITHUB_ENV="$scratch/env" GITHUB_OUTPUT="$scratch/outputs" bash -eu "$name_body"
  grep -qx "BAZEL_CONFIG=$config" "$scratch/env"
  grep -qx "BAZEL_DISK_CACHE_KEY=bazel-v3-linux-x86_64-Linux-X64-$mode-default-inputs-123-2" "$scratch/env"
  grep -qx "default-inputs=bazel-v3-linux-x86_64-Linux-X64-$mode-default-inputs-" "$scratch/outputs"
  local_cpus=$expected_slots
  if [[ $mode == opt ]]; then local_cpus=4; fi
  : >"$scratch/env"
  HOME="$scratch/bazel-home" BAZEL_CONFIG="$config" LOCAL_CPUS="$local_cpus" GITHUB_ENV="$scratch/env" \
    BAZEL_DISK_CACHE="$scratch/disk" BAZEL_REPOSITORY_CACHE="$scratch/repository" \
    bash -eu -c 'mkdir() { [[ $# == 2 && $1 == -p && $2 == /tmp/zig-cache ]]; }; source "$1"' bash "$configure_body"
  grep -qx 'ZIG_CACHE_DIR=/tmp/zig-cache' "$scratch/env"
  grep -qx "build --local_resources=cpu=$expected_slots" "$scratch/bazel-home/.bazelrc"
  # Bazel 8's per-action /tmp hides --sandbox_writable_path, so Linux must also mount the Zig cache.
  grep -qx 'build --sandbox_add_mount_pair=/tmp/zig-cache' "$scratch/bazel-home/.bazelrc"
  grep -qx 'build --sandbox_writable_path=/tmp/zig-cache' "$scratch/bazel-home/.bazelrc"
done
: >"$scratch/bazel-home/.bazelrc"
: >"$scratch/env"
HOME="$scratch/bazel-home" OS=macOS BAZEL_CONFIG=ci LOCAL_CPUS=2 GITHUB_ENV="$scratch/env" \
  BAZEL_DISK_CACHE="$scratch/disk" BAZEL_REPOSITORY_CACHE="$scratch/repository" \
  bash -eu -c 'mkdir() { [[ $# == 2 && $1 == -p && $2 == /var/tmp/zig-cache ]]; }; source "$1"' bash "$configure_body"
grep -qx 'ZIG_CACHE_DIR=/var/tmp/zig-cache' "$scratch/env"
grep -qx 'build --sandbox_writable_path=/var/tmp/zig-cache' "$scratch/bazel-home/.bazelrc"
if grep -q 'sandbox_add_mount_pair' "$scratch/bazel-home/.bazelrc"; then exit 1; fi
install_snapshot
for kind in root checkout-child checkout-parent home-child home-parent target-child target-parent; do
  check_darwin_guard "$kind"
done
printf '%s policy cases, %s failures\n' "$cases" "$failures"
(( failures == 0 ))
