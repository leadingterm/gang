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
  expr=${expr//github.event.pull_request.head.repo.full_name/"\"\$HEAD_REPO\""}
  expr=${expr//github.event_name/"\"\$EVENT\""}
  expr=${expr//github.ref/"\"\$REF\""}
  expr=${expr//github.repository/"\"\$REPO\""}
  expr=${expr//github.job/"\"\$JOB\""}
  expr=${expr//runner.arch/"\"\$ARCH\""}
  expr=${expr//matrix.phase/"\"\$PHASE\""}
  expr=${expr//env.BAZEL_CACHE_JOB/"\"\$BAZEL_CACHE_JOB\""}
  expr=${expr//env.BAZEL_CURRENT_CACHE_HIT/"\"\$CURRENT_CACHE_HIT\""}
  expr=${expr//env.BAZEL_DISK_CACHE_SAVE/"\"\$SAVE\""}
  expr=${expr//runner.os/"\"\$OS\""}
  expr=${expr//steps.restore.outputs.cache-hit/"\"\$CACHE_HIT\""}
  expr=${expr//steps.pr.outputs.cache-hit/"\"\$PR_CACHE_HIT\""}
  expr=${expr//steps.validate.outcome/"\"\$VALIDATE_OUTCOME\""}
  expr=${expr//steps.shutdown.outcome/"\"\$SHUTDOWN_OUTCOME\""}
  expr=${expr//steps.prepare.outcome/"\"\$PREPARE_OUTCOME\""}
  expr=${expr//steps.prepare.outputs.has-snapshot/"\"\$HAS_SNAPSHOT\""}
  expr=${expr//job.status/"\"\$STATUS\""}
  expr=${expr//inputs.restore-only/"\"\$RESTORE_ONLY\""}
  expr=${expr//inputs.pr-checkpoint/"\"\$PR_CHECKPOINT\""}
  expr=${expr//inputs.cache-save/"\"\$CACHE_SAVE\""}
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

# The push promotion job is the only workflow that writes a queue-derived cache.
promotion="$script_dir/../.github/workflows/cache-promotion.yml"
yq -o=json '.' "$promotion" | jq -e '
  .on.push.branches == ["main"] and
  .concurrency.group == "cache-promotion-${{ github.ref }}" and
  .concurrency["cancel-in-progress"] == true and
  .permissions.contents == "read" and .permissions.actions == "read" and
  ([.jobs.promote.steps[] | select(.uses == "./.github/actions/setup-nix") |
    .with["cache-save"]] == ["true"]) and
  ([.jobs.promote.steps[] | select(.uses == "./.github/actions/setup-bazel") |
    [.with["cache-job"], .with["compilation-mode"]]] == [["${{ matrix.cache-job }}", "${{ matrix.compilation-mode }}"]]) and
  (.jobs.promote.strategy.matrix.include == [
    {"arch":"x86", "cache-job":"linux-x86_64", "cache-set":"x86", "compilation-mode":"fastbuild"},
    {"arch":"arm", "cache-job":"linux-arm64", "cache-set":"arm", "compilation-mode":"fastbuild"},
    {"arch":"x86", "cache-job":"linux-x86_64", "cache-set":"x86-opt", "compilation-mode":"opt"},
    {"arch":"arm", "cache-job":"linux-arm64", "cache-set":"arm-opt", "compilation-mode":"opt"}
  ]) and
  ([.jobs.select.steps[] | select(.name == "Select qualified queue run") |
    .run | contains("tools/queue_ci.py cache ")] == [true]) and
  ([.jobs.promote.steps[] | .run // "" | select(test("bazel (build|test)"))] | length == 0)
' >/dev/null

# yq parses the actual action YAML rather than matching source formatting.
bazel=$(yq -er '.runs.steps[] | select(.name == "Mark the start of the build") | .env.SAVE' "$script_dir/../.github/actions/setup-bazel/action.yml")
nix=$(yq -o=json '.runs.steps' "$script_dir/../.github/actions/setup-nix/action.yml" | jq -er '.[] | select((.uses // "") | startswith("nix-community/cache-nix-action@")) | .with.save')
bazel=$(translate "$bazel")
nix=$(translate "$nix")
current_hit=$(yq -er '.runs.steps[] | select(.name == "Mark the start of the build") | .env.CURRENT_CACHE_HIT' "$script_dir/../.github/actions/setup-bazel/action.yml")
current_hit=$(translate "$current_hit")
mark_body="$scratch/mark-start.sh"
yq -er '.runs.steps[] | select(.name == "Mark the start of the build") | .run' "$script_dir/../.github/actions/setup-bazel/action.yml" >"$mark_body"
configure_body="$scratch/configure-bazel.sh"
yq -er '.runs.steps[] | select(.name == "Configure Bazel for this runner") | .run' "$script_dir/../.github/actions/setup-bazel/action.yml" >"$configure_body"
name_body="$scratch/name-bazel.sh"
yq -er '.runs.steps[] | select(.id == "name") | .run' "$script_dir/../.github/actions/setup-bazel/action.yml" >"$name_body"
restore_body="$scratch/install-snapshot.sh"
yq -er '.runs.steps[] | select(.name == "Record restored Bazel cache") | .run' "$script_dir/../.github/actions/setup-bazel/action.yml" >"$restore_body"
checkpoint_body="$scratch/find-checkpoint.sh"
yq -er '.runs.steps[] | select(.id == "checkpoint") | .run' "$script_dir/../.github/actions/setup-bazel/action.yml" >"$checkpoint_body"
overlay_body="$scratch/overlay-checkpoint.sh"
yq -er '.runs.steps[] | select(.name == "Overlay the phase checkpoint") | .run' "$script_dir/../.github/actions/setup-bazel/action.yml" >"$overlay_body"
bazel_base=$(yq -er '.runs.steps[] | select(.id == "base") | .if' "$script_dir/../.github/actions/setup-bazel/action.yml")
bazel_pr=$(yq -er '.runs.steps[] | select(.id == "pr") | .if' "$script_dir/../.github/actions/setup-bazel/action.yml")
bazel_restore=$(yq -er '.runs.steps[] | select(.id == "restore") | .if' "$script_dir/../.github/actions/setup-bazel/action.yml")
# Step conditions omit the optional GitHub expression delimiters.
bazel_base=$(translate "\${{ $bazel_base }}")
bazel_pr=$(translate "\${{ $bazel_pr }}")
bazel_restore=$(translate "\${{ $bazel_restore }}")
nix_restore=$(yq -o=json '.runs.steps' "$script_dir/../.github/actions/setup-nix/action.yml" | jq -er '.[] | select((.uses // "") | startswith("nix-community/cache-nix-action@")) | .if')
nix_restore=$(translate "\${{ $nix_restore }}")
bazel_export=$(yq -er '.runs.steps[] | select(.name == "Export shard working set") | .if' "$script_dir/../.github/actions/save-bazel-cache/action.yml")
bazel_upload=$(yq -er '.runs.steps[] | select(.name == "Upload shard working set") | .if' "$script_dir/../.github/actions/save-bazel-cache/action.yml")
bazel_shutdown=$(yq -er '.runs.steps[] | select(.id == "shutdown") | .if' "$script_dir/../.github/actions/save-bazel-cache/action.yml")
bazel_prepare=$(yq -er '.runs.steps[] | select(.id == "prepare") | .if' "$script_dir/../.github/actions/save-bazel-cache/action.yml")
bazel_prepare_body="$scratch/bazel-prepare.sh"
yq -er '.runs.steps[] | select(.id == "prepare") | .run' "$script_dir/../.github/actions/save-bazel-cache/action.yml" >"$bazel_prepare_body"
bazel_save=$(yq -er '.runs.steps[] | select((.uses // "") | test("^actions/cache/save@")) | .if' "$script_dir/../.github/actions/save-bazel-cache/action.yml")
preflight_save=$(yq -er '.jobs.preflight.steps[] | select(.uses == "./.github/actions/save-bazel-cache") | .if' "$script_dir/../.github/workflows/pr.yml")
bazel_export=$(translate "\${{ $bazel_export }}")
bazel_upload=$(translate "\${{ $bazel_upload }}")
bazel_shutdown=$(translate "\${{ $bazel_shutdown }}")
bazel_prepare=$(translate "\${{ $bazel_prepare }}")
bazel_save=$(translate "\${{ $bazel_save }}")
preflight_save=$(translate "\${{ $preflight_save }}")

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

partial_snapshot() {
  local -x HOME="$scratch/snapshot-$STATUS" RUNNER_TEMP="$scratch/snapshot-$STATUS/tmp"
  local -x BAZEL_DISK_CACHE="$HOME/.cache/bazel-disk" BAZEL_REPOSITORY_CACHE="$HOME/.cache/bazel-repository"
  local -x BAZEL_CACHE_SNAPSHOT="$HOME/.cache/bazel-snapshot"
  local -x BAZEL_BASE_MANIFEST="$RUNNER_TEMP/base" BAZEL_RESTORED_MANIFEST="$RUNNER_TEMP/restored"
  local -x GITHUB_OUTPUT="$RUNNER_TEMP/output" GITHUB_STEP_SUMMARY="$RUNNER_TEMP/summary"
  local -x BAZEL_DISK_CACHE_EPOCH_SECONDS=1704067200 BAZEL_DISK_CACHE_KEY=pr-attempt SNAPSHOT_BUDGET=4096
  local -x SHARD=checks-1 GITHUB_RUN_ATTEMPT=2
  local baseline previous current archive
  printf -v baseline '%064x' 1
  printf -v previous '%064x' 2
  printf -v current '%064x' 3
  printf -v archive '%064x' 4
  mkdir -p "$RUNNER_TEMP" "$BAZEL_DISK_CACHE/cas/00" "$BAZEL_DISK_CACHE/ac/00"
  printf baseline >"$BAZEL_DISK_CACHE/cas/00/$baseline"
  printf previous >"$BAZEL_DISK_CACHE/ac/00/$previous"
  touch -t 202312300000 "$BAZEL_DISK_CACHE/ac/00/$previous"
  printf 'disk/cas/00/%s\0' "$baseline" >"$BAZEL_BASE_MANIFEST"
  tools/ci-cache.sh manifest "$BAZEL_DISK_CACHE" "$BAZEL_REPOSITORY_CACHE" >"$BAZEL_RESTORED_MANIFEST"
  MODE=checkpoint bash "$bazel_prepare_body" >&2 || return 1
  [[ $(cat "$GITHUB_OUTPUT") == has-snapshot=false ]] || return 1
  RUNNER_TEMP="$HOME/retry"
  mkdir "$RUNNER_TEMP"
  : >"$GITHUB_OUTPUT"
  printf current >"$BAZEL_DISK_CACHE/cas/00/$current"
  local checksum="$BAZEL_REPOSITORY_CACHE/content_addressable/sha256/$archive"
  mkdir -p "$checksum"
  python3 -c 'import hashlib, sys; sys.stdout.buffer.write(b"".join(hashlib.sha256(str(index).encode()).digest() for index in range(256)))' >"$checksum/file"
  printf marker >"$checksum/id-test"
  MODE=checkpoint bash "$bazel_prepare_body" >&2 || return 1
  local checkpoint="$RUNNER_TEMP/bazel-preflight.tar.zst"
  local archive_bytes before_bytes
  archive_bytes=$(wc -c <"$checkpoint" | tr -d ' ')
  before_bytes=$(sed -n "s/^Bazel snapshot: compressed bytes before=\([0-9]*\) after=$archive_bytes limit=4096; key: bazel-preflight-checks-1-2$/\1/p" "$GITHUB_STEP_SUMMARY")
  [[ -n $before_bytes ]] && (( before_bytes > 4096 && archive_bytes <= 4096 )) || return 1
  mkdir -p "$RUNNER_TEMP/bazel-preflight-restore" "$BAZEL_CACHE_SNAPSHOT/disk/cas/00"
  mv "$checkpoint" "$RUNNER_TEMP/bazel-preflight-restore"
  printf baseline >"$BAZEL_CACHE_SNAPSHOT/disk/cas/00/$baseline"
  bash -eu "$overlay_body" || return 1
  grep -qx 'has-snapshot=true' "$GITHUB_OUTPUT" &&
    [[ -f $BAZEL_DISK_CACHE/cas/00/$baseline && -f $BAZEL_DISK_CACHE/ac/00/$previous && -f $BAZEL_DISK_CACHE/cas/00/$current ]] &&
    [[ -f $checksum/file && ! -e $BAZEL_CACHE_SNAPSHOT/repository/content_addressable/sha256/$archive ]] &&
    [[ $(<"$BAZEL_CACHE_SNAPSHOT/disk/cas/00/$baseline") == baseline && -f $BAZEL_CACHE_SNAPSHOT/disk/ac/00/$previous && -f $BAZEL_CACHE_SNAPSHOT/disk/cas/00/$current ]] || return 1
  RUNNER_TEMP="$HOME/refused"
  mkdir "$RUNNER_TEMP"
  if MODE=checkpoint SNAPSHOT_BUDGET=1 bash "$bazel_prepare_body" >&2; then return 1; fi
  grep -qx 'Bazel snapshot refused: could not prepare an archive within 1 compressed bytes; key: bazel-preflight-checks-1-2' "$GITHUB_STEP_SUMMARY" &&
    [[ ! -e $RUNNER_TEMP/bazel-preflight.tar.zst ]]
}

find_checkpoint() {
  local phase=$1 attempt=$2 expected=$3
  local -x PHASE="$phase" GITHUB_RUN_ATTEMPT="$attempt" GITHUB_REPOSITORY=example-org/gang GITHUB_RUN_ID=123
  local -x GITHUB_OUTPUT="$scratch/checkpoint-output" CHECKPOINT_FIXTURE="$scratch/checkpoints.json"
  : >"$GITHUB_OUTPUT"
  bash -eu -c 'gh() { [[ $* == "api repos/example-org/gang/actions/runs/123/artifacts?per_page=100 --paginate" ]] && cat "$CHECKPOINT_FIXTURE"; }; source "$1"' bash "$checkpoint_body" &&
    [[ $(sed -n 's/^id=//p' "$GITHUB_OUTPUT") == "$expected" ]]
}

install_snapshot() {
  local -x HOME="$scratch/install" RUNNER_TEMP="$scratch/install/tmp" GITHUB_ENV="$scratch/install/env" BASE_PRESENT=true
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

check_current_hit() {
  local expected=$1 actual output name value emitted=missing
  cases=$((cases + 1))
  if ! actual=$(bash --noprofile --norc -c "if [[ $current_hit ]]; then printf true; else printf false; fi"); then
    printf 'FAIL: current-cache-hit expression evaluation failed\n' >&2
    failures=$((failures + 1))
    return
  fi
  if [[ $actual != "$expected" ]]; then
    printf 'FAIL: current-cache-hit restore=%s PR=%s (expected %s, got %s)\n' "$CACHE_HIT" "$PR_CACHE_HIT" "$expected" "$actual" >&2
    failures=$((failures + 1))
  fi
  : >"$scratch/hit.env"
  # Run the actual producer body; all touched paths belong to this fixture.
  if ! output=$(env CURRENT_CACHE_HIT="$actual" SAVE=false \
    GITHUB_ENV="$scratch/hit.env" GITHUB_STEP_SUMMARY="$scratch/hit.summary" \
    BAZEL_DISK_CACHE_EPOCH="$scratch/hit.epoch" \
    bash --noprofile --norc -e -u -o pipefail "$mark_body" 2>&1); then
    printf 'FAIL: current-cache-hit producer body: %s\n' "$output" >&2
    failures=$((failures + 1))
    return
  fi
  while IFS='=' read -r name value; do
    if [[ $name == BAZEL_CURRENT_CACHE_HIT ]]; then emitted=$value; fi
  done <"$scratch/hit.env"
  if [[ $emitted != "$expected" ]]; then
    printf 'FAIL: current-cache-hit env mapping (expected %s, got %s)\n' "$expected" "$emitted" >&2
    failures=$((failures + 1))
  fi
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

export EVENT=pull_request REF=refs/pull/1/merge DEFAULT_REF=refs/heads/main
export REPO=example-org/gang HEAD_REPO=example-org/gang OS=Linux ARCH=X64
export JOB=cache-x86_64 BAZEL_CACHE_JOB=linux-x86_64
export CACHE_HIT=false PR_CACHE_HIT=false RESTORE_ONLY=false CACHE_SAVE=true CACHE_SHELL='' PR_CHECKPOINT=''
export STATUS=success SHUTDOWN_OUTCOME=success PREPARE_OUTCOME=success HAS_SNAPSHOT=true
export MODE=save PRUNE=true VALIDATE_OUTCOME=success SAVE=true
export PHASE=binary

mkdir "$scratch/bazel-home"
for event_mode in 'pull_request fastbuild ci' 'merge_group fastbuild ci' 'merge_group opt release' 'push fastbuild ci' 'push opt release'; do
  read -r event compilation_mode mode <<<"$event_mode"
  cases=$((cases + 1))
  : >"$scratch/name.env"
  : >"$scratch/name.output"
  if ! HOME="$scratch/bazel-home" RUNNER_TEMP="$scratch" EVENT="$event" COMPILATION_MODE="$compilation_mode" \
    CACHE_JOB=linux-x86_64 INPUTS=inputs RUN=run PR_NUMBER=1 SHA=sha \
    GITHUB_ENV="$scratch/name.env" GITHUB_OUTPUT="$scratch/name.output" bash -eu "$name_body" ||
    ! grep -qx "BAZEL_CONFIG=$mode" "$scratch/name.env" ||
    ! grep -Eq "^BAZEL_DISK_CACHE_KEY=bazel-v3-linux-x86_64-Linux-X64-$compilation_mode-" "$scratch/name.env" ||
    ! awk -F= -v mode="-$compilation_mode-" 'index($2, mode)==0 { exit 1 } END { if (NR!=3) exit 1 }' "$scratch/name.output" ||
    ! HOME="$scratch/bazel-home" BAZEL_CONFIG="$mode" BAZEL_DISK_CACHE="$scratch/disk" BAZEL_REPOSITORY_CACHE="$scratch/repository" \
    bash --noprofile --norc -eu -c 'mkdir() { [[ $# == 2 && $1 == -p && $2 == /tmp/zig-cache ]]; }; source "$1"' bash "$configure_body" ||
    ! grep -qx "build --config=$mode" "$scratch/bazel-home/.bazelrc" ||
    ! grep -qx 'build --local_resources=cpu=2' "$scratch/bazel-home/.bazelrc"; then
    printf 'FAIL: Bazel config and cache keys for %s, %s\n' "$event" "$compilation_mode" >&2
    failures=$((failures + 1))
  fi
done

previous_prefix=
for run in run-1 run-2 next-run-1; do
  : >"$scratch/name.env"
  : >"$scratch/name.output"
  HOME="$scratch/bazel-home" RUNNER_TEMP="$scratch" EVENT=pull_request COMPILATION_MODE=fastbuild \
    CACHE_JOB=linux-x86_64 INPUTS=inputs RUN="$run" PR_NUMBER=1 SHA=sha \
    GITHUB_ENV="$scratch/name.env" GITHUB_OUTPUT="$scratch/name.output" bash -eu "$name_body"
  key=$(sed -n 's/^BAZEL_DISK_CACHE_KEY=//p' "$scratch/name.env")
  prefix=$(sed -n 's/^pr-run=//p' "$scratch/name.output")
  if [[ -n $prefix && $key == "$prefix"* && $prefix == *-pr1-inputs-sha-${run%-*}- ]]; then
    check "PR attempt $run uses its own key" "\"$key\" != \"${previous_key:-}\"" true
  else
    check "PR attempt $run uses its workflow run restore prefix" false true
  fi
  case $run in
    run-2) check 'all phases retry with the first attempt prefix' "\"$prefix\" == \"$previous_prefix\"" true ;;
    next-run-1) check 'a new workflow does not use an earlier attempt' "\"$prefix\" != \"$previous_prefix\"" true ;;
  esac
  previous_key=$key
  previous_prefix=$prefix
done
restore_keys=$(yq -er '.runs.steps[] | select(.id == "pr") | .with."restore-keys"' "$script_dir/../.github/actions/setup-bazel/action.yml")
cases=$((cases + 1))
if [[ $restore_keys != "\${{ steps.name.outputs.pr-run }}" ]]; then
  printf 'FAIL: PR restore does not use only the workflow-run prefix\n' >&2
  failures=$((failures + 1))
fi
cat >"$scratch/checkpoints.json" <<'JSON'
{"artifacts":[{"name":"bazel-preflight-checks-1-1","id":11,"expired":false,"size_in_bytes":201}]}
{"artifacts":[
  {"name":"bazel-preflight-binary-1","id":21,"expired":false,"size_in_bytes":301},
  {"name":"bazel-preflight-binary-2","id":22,"expired":false,"size_in_bytes":302},
  {"name":"bazel-preflight-checks-1-2","id":12,"expired":true,"size_in_bytes":202},
  {"name":"bazel-preflight-checks-1-3","id":13,"expired":false,"size_in_bytes":203},
  {"name":"bazel-preflight-checks-1-4","id":14,"expired":false,"size_in_bytes":204},
  {"name":"bazel-working-set-x86","id":31,"expired":false,"size_in_bytes":401}
]}
JSON
for fixture in 'checks-1 2 11' 'checks-1 3 11' 'checks-1 4 13' 'checks-4 2 21' 'checks-4 3 22' 'checks-4 1'; do
  read -r selected_phase selected_attempt selected_id <<< "$fixture"
  if find_checkpoint "$selected_phase" "$selected_attempt" "$selected_id"; then
    check "Phase $selected_phase restores checkpoint ${selected_id:-none} on attempt $selected_attempt" true true
  else
    check "Phase $selected_phase restores checkpoint ${selected_id:-none} on attempt $selected_attempt" false true
  fi
done
for STATUS in failure cancelled; do
  HEAD_REPO=$REPO SAVE=true MODE=save PRUNE=true VALIDATE_OUTCOME=success
  check "Same-repo PR runs save after $STATUS" "$preflight_save" true
  PHASE=checks-1
  check "Same-repo PR test shard saves after $STATUS" "$preflight_save" true
  PHASE=binary
  check "Bazel shuts down before saving after $STATUS" "$bazel_shutdown" true
  check "Bazel prepares a partial snapshot after $STATUS" "$bazel_prepare" true
  check "Bazel uploads a partial PR snapshot after $STATUS" "$bazel_save" true
  SAVE=false MODE=checkpoint
  check "Bazel stops before checkpointing after $STATUS" "$bazel_shutdown" true
  check "Bazel prepares its phase checkpoint after $STATUS" "$bazel_prepare" true
  check "Bazel never uses Actions cache for a checkpoint after $STATUS" "$bazel_save" false
  if partial_snapshot >"$scratch/snapshot-output" 2>&1; then
    check "Partial $STATUS snapshot keeps earlier AC and new CAS ahead of repository archives" true true
  else
    cat "$scratch/snapshot-output" >&2
    check "Partial $STATUS snapshot keeps earlier AC and new CAS ahead of repository archives" false true
  fi
  HAS_SNAPSHOT=false
  MODE=save
  check "Bazel skips the upload without a snapshot after $STATUS" "$bazel_save" false
  HAS_SNAPSHOT=true MODE=merge
  check "Bazel never prepares a baseline promotion after $STATUS" "$bazel_prepare" false
  check "Bazel never saves a baseline promotion after $STATUS" "$bazel_save" false
  HEAD_REPO=example-fork/gang
  check "Fork PR skips save after $STATUS" "$preflight_save" false
done
STATUS=success HEAD_REPO=$REPO
if install_snapshot; then
  check 'Bazel installs the restored cache and frees its staging path' true true
else
  check 'Bazel installs the restored cache and frees its staging path' false true
fi

check 'Bazel same-repository PR saves' "$bazel" true
check 'Nix same-repository PR saves' "$nix" true
HEAD_REPO=example-fork/gang
check 'Bazel fork PR does not save' "$bazel" false
check 'Nix fork PR does not save' "$nix" false
HEAD_REPO=
check 'Bazel missing head repository does not save' "$bazel" false
check 'Nix missing head repository does not save' "$nix" false
HEAD_REPO=$REPO EVENT=push REF=$DEFAULT_REF
check 'Bazel default-branch push saves' "$bazel" true
check 'Nix default-branch push saves' "$nix" true
REF=refs/heads/other
check 'Bazel non-default push does not save' "$bazel" false
check 'Nix non-default push does not save' "$nix" false
REF=refs/tags/v0.3.2
check 'Bazel release tag does not save' "$bazel" false
check 'Nix release tag does not save' "$nix" false
EVENT=workflow_dispatch REF=$DEFAULT_REF
check 'Bazel dispatch does not save' "$bazel" false
check 'Nix dispatch does not save' "$nix" false
EVENT=push OS=macOS
check 'Bazel macOS does not save' "$bazel" false
check 'Nix macOS does not save' "$nix" false
OS=Linux RESTORE_ONLY=true
check 'Bazel restore-only does not save' "$bazel" false
RESTORE_ONLY=false CACHE_SAVE=false
check 'Nix cache-save false does not save' "$nix" false
ARCH=ARM64 CACHE_SAVE=true EVENT=pull_request REF=refs/pull/1/merge
check 'Nix default shell on ARM does not save' "$nix" false
check 'Nix default shell on ARM does not restore' "$nix_restore" false
CACHE_SHELL=deploy
check 'Nix deploy shell on ARM saves' "$nix" true
check 'Nix deploy shell on ARM restores' "$nix_restore" true
ARCH=X64 CACHE_SHELL=
EVENT=push REF=$DEFAULT_REF
CACHE_SAVE=true CACHE_HIT=true
check 'Bazel exact restore hit does not save' "$bazel" false
CACHE_HIT=false PR_CACHE_HIT=true EVENT=pull_request
check 'Bazel exact PR cache hit does not save' "$bazel" false
PR_CACHE_HIT=false

# Prefix matches are not exact hits. Empty action outputs also remain false.
export RESTORED_KEY=current-prefix-match BASE_KEY=base-match PR_KEY=pr-prefix-match
for CACHE_HIT in true false ''; do
  for PR_CACHE_HIT in true false ''; do
    if [[ $CACHE_HIT == true || $PR_CACHE_HIT == true ]]; then expected=true; else expected=false; fi
    check_current_hit "$expected"
  done
done
CACHE_HIT=false PR_CACHE_HIT=false

export MODE=export PRUNE=true VALIDATE_OUTCOME=success SAVE=false CURRENT_CACHE_HIT=false
for HEAD_REPO in "$REPO" example-fork/gang; do
  for CURRENT_CACHE_HIT in true false '' prefix-match; do
    expected=true
    check "Bazel export exact-hit=$CURRENT_CACHE_HIT head=$HEAD_REPO" "$bazel_export" "$expected"
    check "Bazel upload exact-hit=$CURRENT_CACHE_HIT head=$HEAD_REPO" "$bazel_upload" "$expected"
    check "Bazel shutdown export exact-hit=$CURRENT_CACHE_HIT head=$HEAD_REPO" "$bazel_shutdown" "$expected"
  done
done
HEAD_REPO=$REPO CURRENT_CACHE_HIT=false PRUNE=false
check 'Bazel failed checks do not export' "$bazel_export" false
check 'Bazel failed checks do not upload' "$bazel_upload" false
check 'Bazel failed checks do not shut down for export' "$bazel_shutdown" false
PRUNE=true VALIDATE_OUTCOME=failure
check 'Bazel invalid mode validation blocks shutdown' "$bazel_shutdown" false
VALIDATE_OUTCOME=success MODE=save CURRENT_CACHE_HIT=true SAVE=true
check 'Bazel save-mode shutdown does not depend on export hit optimization' "$bazel_shutdown" true
check 'Bazel save mode does not export shards' "$bazel_export" false
check 'Bazel save mode does not upload shards' "$bazel_upload" false
MODE=export CURRENT_CACHE_HIT=false SAVE=false

export RESTORED_KEY='' BASE_KEY='' PR_KEY=''
for OS in macOS Linux; do
  for ARCH in ARM64 X64; do
    for JOB in cache-x86_64 linux-arm64-checks cross; do
      if [[ $JOB == cache-x86_64 ]]; then BAZEL_CACHE_JOB=linux-x86_64; else BAZEL_CACHE_JOB=$JOB; fi
      for EVENT in pull_request push workflow_dispatch; do
        REF=$DEFAULT_REF
        if [[ $OS != Linux || $ARCH != X64 || $JOB != cache-x86_64 ]]; then
          check "Bazel $OS/$ARCH/$JOB/$EVENT never restores base" "$bazel_base" false
          check "Bazel $OS/$ARCH/$JOB/$EVENT never restores PR" "$bazel_pr" false
          check "Bazel $OS/$ARCH/$JOB/$EVENT never restores current" "$bazel_restore" false
          check "Bazel $OS/$ARCH/$JOB/$EVENT never saves" "$bazel" false
        fi
        if [[ $OS != Linux || $ARCH != X64 || $JOB == cross ]]; then
          check "Nix $OS/$ARCH/$JOB/$EVENT never restores" "$nix_restore" false
          check "Nix $OS/$ARCH/$JOB/$EVENT never saves" "$nix" false
        else
          check "Nix $OS/$ARCH/$JOB/$EVENT restores shared x86 store" "$nix_restore" true
        fi
      done
    done
  done
done
OS=Linux ARCH=X64 JOB=cache-x86_64 BAZEL_CACHE_JOB=linux-x86_64 EVENT=pull_request
check 'Bazel Linux PR restores a base cache' "$bazel_base" true
check 'Bazel Linux PR restores a PR cache' "$bazel_pr" true
check 'Bazel Linux PR does not restore a non-PR cache' "$bazel_restore" false
for EVENT in push workflow_dispatch; do
  check "Bazel Linux $EVENT does not restore a base cache" "$bazel_base" false
  check "Bazel Linux $EVENT does not restore a PR cache" "$bazel_pr" false
  check "Bazel Linux $EVENT restores a current cache" "$bazel_restore" true
done

# The architecture and cache identity must match for every cache operation.
OS=Linux EVENT=merge_group REF=$DEFAULT_REF MODE=export PRUNE=true VALIDATE_OUTCOME=success SAVE=false CURRENT_CACHE_HIT=true
for pair in 'ARM64 linux-arm64 true' 'ARM64 linux-x86_64 false' 'X64 linux-arm64 false' 'X64 linux-x86_64 true'; do
  read -r ARCH BAZEL_CACHE_JOB eligible <<< "$pair"
  check "Bazel $ARCH/$BAZEL_CACHE_JOB restore" "$bazel_restore" "$eligible"
  check "Bazel $ARCH/$BAZEL_CACHE_JOB export" "$bazel_export" "$eligible"
  check "Bazel $ARCH/$BAZEL_CACHE_JOB upload" "$bazel_upload" "$eligible"
  check "Bazel $ARCH/$BAZEL_CACHE_JOB merge group never saves directly" "$bazel" false
  EVENT=push
  check "Bazel $ARCH/$BAZEL_CACHE_JOB promotion" "$bazel" "$eligible"
  EVENT=pull_request HEAD_REPO=example-fork/gang
  check "Bazel $ARCH/$BAZEL_CACHE_JOB fork never saves" "$bazel" false
  EVENT=merge_group HEAD_REPO=$REPO
done

for kind in root checkout-child checkout-parent home-child home-parent target-child target-parent; do
  check_darwin_guard "$kind"
done

printf '%s cases, %s failures\n' "$cases" "$failures"
(( failures == 0 ))
