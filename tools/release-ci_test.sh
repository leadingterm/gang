#!/usr/bin/env bash
# Exercise actual release selectors with a controlled GitHub boundary, without network calls.
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
body="$scratch/locate.sh"
yq -er '.jobs.locate.steps[] | select(.name == "Find the CI run to release") | .run' "$script_dir/../.github/workflows/release.yml" >"$body"
validation="$scratch/validate.sh"
yq -er '.jobs.locate.steps[] | select(.name == "Validate release changelog") | .run' "$script_dir/../.github/workflows/release.yml" >"$validation"
[[ $(yq -er '.jobs.publish.steps[] | select(.with["artifact-ids"]) | .with["artifact-ids"]' "$script_dir/../.github/workflows/release.yml") == "\${{ needs.locate.outputs.release-artifact-ids }}" ]]
[[ $(yq -er '.jobs.publish.steps[] | select(.with["artifact-ids"]) | .with["run-id"]' "$script_dir/../.github/workflows/release.yml") == "\${{ needs.locate.outputs.run-id }}" ]]
workflow="$script_dir/../.github/workflows/release.yml"
yq -o=json '.jobs' "$workflow" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  . as $jobs
  | require(($jobs.publish.needs == ["locate", "macos_release", "images", "amis", "controller_image"]); "publish needs locate, macos_release, images, amis and controller_image")
  | require(($jobs.controller_image.needs == "locate"); "controller_image needs locate")
  | require(($jobs.controller_image["runs-on"] == "ubuntu-24.04"); "controller_image runs on ubuntu-24.04")
  | require(([$jobs.controller_image.steps[] | select(.uses == "./.github/actions/download-artifact") | [.with.name, .with["run-id"]]] == [["gang-aarch64-unknown-linux-musl", "${{ needs.locate.outputs.run-id }}"]]); "controller_image downloads only the aarch64 binary of the located run")
  | require(($jobs.controller_image.permissions == {"contents":"read", "actions":"read"}); "controller_image permissions are contents and actions read")
  | require(([$jobs.controller_image.steps[] | select((.uses // "") | startswith("aws-actions/"))] == []); "controller_image uses no AWS action")
  | require(([$jobs.controller_image.steps[] | select(.name == "Build controller image") | .run | (contains("gang-controller.oci.tar") and contains("gang-controller.json") and contains("gang-binaries/aarch64-linux/gang") and contains("nix build -L --no-write-lock-file --override-input gang-binaries"))] == [true]); "controller_image builds the OCI tar and JSON from the aarch64 binary with nix build")
  | require(([$jobs.controller_image.steps[] | select(.with.name == "gang-controller") | [.["if"], .with.name, (.with.path | contains("gang-controller.oci.tar"))]] == [["env.PUBLISH == '\''true'\''", "gang-controller", true]]); "controller_image uploads gang-controller only when publishing")
  | require(([$jobs.publish.steps[] | select(.name == "Write SHA256SUMS") | .run | contains("sha256sum gang-*")] == [true]); "publish checksums every gang-* file")
  | require(([$jobs.publish.steps[] | select(.with.name == "gang-controller") | .with.path] == ["dist"]); "publish downloads gang-controller into dist")
  | require(($jobs.amiscopies.needs == ["locate", "amis"]); "amiscopies needs locate and amis")
  | require(($jobs.amiscopies["if"] == "${{ github.event_name == '\''push'\'' }}"); "amiscopies runs only on a push")
  | require(($jobs.amiscopies["runs-on"] == "ubuntu-24.04-arm"); "amiscopies runs on ubuntu-24.04-arm")
  | require(($jobs.amiscopies["timeout-minutes"] == 180); "amiscopies is limited to 180 minutes")
  | require(($jobs.amiscopies.permissions == {"contents":"read", "actions":"read", "id-token":"write"}); "amiscopies permissions are contents and actions read and id-token write")
  | require(([$jobs.amiscopies.steps[] | select((.uses // "") | startswith("actions/checkout@")) | .with["persist-credentials"]] == [false]); "amiscopies does not persist checkout credentials")
  | require(([$jobs.amiscopies.steps[] | select(.uses == "./.github/actions/setup-nix") | .with["cache-save"] // "false"] == ["false"]); "amiscopies does not save the Nix cache")
  | require(([$jobs.amiscopies.steps[] | select(.uses == "./.github/actions/download-artifact") | .with | [.name, .["run-id"]]] == [["gang-aarch64-unknown-linux-musl", "${{ needs.locate.outputs.run-id }}"]]); "amiscopies downloads only the aarch64 binary of the located run")
  | require(([$jobs.amiscopies.steps[] | select(.run == "chmod +x staged/gang-aarch64-unknown-linux-musl")] | length == 1); "amiscopies makes the binary executable once")
  | require(([$jobs.amiscopies.steps[] | select((.uses // "") | startswith("aws-actions/configure-aws-credentials@")) | .with] == [$jobs.amis.steps[] | select((.uses // "") | startswith("aws-actions/configure-aws-credentials@")) | .with]); "amiscopies configures AWS credentials as amis does")
  | require(([$jobs.amiscopies.steps[] | select((.uses // "") | startswith("actions/upload-artifact@"))] == []); "amiscopies uploads no artifact")
  | require(([$jobs.amiscopies.steps[] | select(.name == "Converge the public AMI catalog") | [.run, .env.PUBLICATION_SCOPE, .env.RELEASE, .env.IMAGE_HOME_REGION, .env.IMAGE_REGIONS]] == [["infra/scripts/publish-amis.sh", "catalog", "", "${{ needs.amis.outputs.home-region }}", "${{ needs.amis.outputs.image-regions }}"]]); "amiscopies converges the catalog with the regions amis reports")
  | require(([$jobs.amis.steps[] | select(.name == "Converge public AMIs") | [.env.PUBLICATION_SCOPE, .env.AMI_DEPLOY_REGIONS, .env.RELEASE, .env.IMAGES_DIR]] == [["${{ github.event_name == '\''push'\'' && '\''release'\'' || '\''catalog'\'' }}", "${{ vars.AMI_DEPLOY_REGIONS }}", "${{ github.event_name == '\''push'\'' && github.ref_name || '\'''\'' }}", "${{ github.event_name == '\''push'\'' && '\''images'\'' || '\'''\'' }}"]]); "amis converges with the scope, regions, release and images directory of a push")
  | require(($jobs.amis.outputs == {"home-region":"${{ steps.config.outputs.home-region }}", "image-regions":"${{ steps.config.outputs.image-regions }}"}); "amis reports its home region and image regions")
  | require(($jobs.images.needs == "locate"); "images needs locate")
  | require(($jobs.images["if"] == "${{ !(github.event_name == '\''workflow_dispatch'\'' && startsWith(github.ref, '\''refs/tags/v'\'')) }}"); "images is skipped for a tag backfill dispatch")
  | require(($jobs.images.strategy.matrix.include | length == 2); "images builds two architectures")
  | require(($jobs.amis.needs == ["locate", "macos_release", "images"]); "amis needs locate, macos_release and images")
  | require(($jobs.macos_release.needs == "locate"); "macos_release needs locate")
  | require(($jobs.macos_release["runs-on"] == "macos-15"); "macos_release runs on macos-15")
  | require(($jobs.macos_release["if"] == "${{ !(github.event_name == '\''workflow_dispatch'\'' && startsWith(github.ref, '\''refs/tags/v'\'')) }}"); "macos_release is skipped for a tag backfill dispatch")
  | require(([$jobs.macos_release.steps[] | select((.uses // "") | startswith("actions/checkout@")) | .with] == [{"ref":"${{ github.sha }}", "persist-credentials":false}]); "macos_release checks out the workflow commit without credentials")
  | require(([$jobs.macos_release.steps[] | select(.name == "Build the release binary") | .run | (contains("bazel build --config=release") and contains("//:gang"))] == [true]); "macos_release builds the release binary with bazel in release mode")
  | require(([$jobs.macos_release.steps[] | select(.uses == "./.github/actions/upload-gang") | .with] == [{"target":"aarch64-apple-darwin", "release-config":"true"}]); "macos_release uploads the Darwin binary with the release config")
  | require(([$jobs.publish.steps[] | select(.uses == "./.source/.github/actions/download-artifact") | select(.with.name == "gang-aarch64-apple-darwin") | [.with.path, .with["run-id"]]] == [["dist", null]]); "publish downloads the Darwin binary into dist from this run")
  | require(($jobs.amis["if"] == "${{ !cancelled() && ((github.event_name == '\''push'\'' && needs.locate.result == '\''success'\'' && needs.macos_release.result == '\''success'\'' && needs.images.result == '\''success'\'') || (github.event_name == '\''workflow_dispatch'\'' && startsWith(github.ref, '\''refs/tags/v'\''))) }}"); "amis runs only after a successful push chain or for a tag backfill")
  | require(([$jobs.images.steps[] | select((.uses // "") | startswith("aws-actions/configure-aws-credentials@"))] == []); "images uses no AWS credentials")
  | require(($jobs.locate.outputs == {"run-id":"${{ steps.ci.outputs.run-id }}", "release-artifact-ids":"${{ steps.ci.outputs.release-artifact-ids }}"}); "locate outputs the run id and the release artifact ids")
  | require(($jobs.locate.permissions == {"actions":"read", "contents":"read"}); "locate permissions are actions and contents read")
  | require(([$jobs.locate.steps[] | select((.uses // "") | startswith("actions/checkout@")) | .with] == [{"ref":"${{ github.sha }}", "fetch-depth":0, "persist-credentials":false}]); "locate checks out the workflow commit with full history and no credentials")
  | require(([$jobs.locate.steps[] | select(.id == "ci") | [.env.GH_TOKEN, .env.GH_REPO, .env.SHA]] == [["${{ github.token }}", "${{ github.repository }}", "${{ github.sha }}"]]); "locate finds the CI run with the github token for this commit")
  | require(([$jobs.locate.steps[] | select(.name == "Require the latest published predecessor") | [."if", .env.GH_TOKEN, .env.TAG, .run]] == [["github.event_name == '\''push'\''", "${{ github.token }}", "${{ github.ref_name }}", "python3 tools/release_predecessor.py check --candidate \"$TAG\""]]); "locate requires the latest published predecessor on a push")
  | require(([$jobs.locate.steps[] | select(.name == "Validate release changelog") | [."if", .env.RELEASE_COMMIT, .env.TAG, .env.CHANGELOG, .env.SECTION]] == [["${{ github.event_name == '\''push'\'' }}", "${{ github.sha }}", "${{ github.ref_name }}", "${{ runner.temp }}/validated-changelog.md", "${{ runner.temp }}/validated-section.md"]]); "locate validates the release changelog on a push")
  | require((([$jobs.locate.steps[] | .name // .uses] | index("Validate release changelog")) > ([$jobs.locate.steps[] | .uses // .name] | map(startswith("actions/checkout@")) | index(true))); "the changelog is validated after the checkout")
  | require((([$jobs.locate.steps[] | .name] | index("Validate release changelog")) < ([$jobs.locate.steps[] | .name] | index("Find the CI run to release"))); "the changelog is validated before the CI run is found")
  | require(([$jobs.locate.steps[] | select(.id == "dry-run")] == []); "locate has no dry-run step")
  | require(($jobs.publish["if"] | contains("github.event_name == '\''push'\''")); "publish runs on a push")
  | require(([$jobs.images.steps[] | select(.name == "Match the dry run'\''s images" or .with["run-id"] == "${{ needs.locate.outputs.dry-run-id }}")] == []); "images does not match a dry run")
  | require(([$jobs.images.steps[] | select(.name == "Build the images" or .name == "Compress the images") | .["if"]] == [null, null]); "the image build and compression steps are unconditional")
  | require(([$jobs.controller_image.steps[] | select(.name == "Build controller image") | .["if"]] == [null]); "the controller image build is unconditional")
  | require(([$jobs.verify_reproducibility.steps[] | select(.name == "Verify reproducibility") | [.["if"], (.run | contains("nix build -L --rebuild"))]] == [[null, true]]); "verify_reproducibility rebuilds with nix")
' >/dev/null
config_step="$scratch/config.sh"
yq -er '.jobs.amis.steps[] | select(.id == "config") | .run' "$workflow" >"$config_step"
export AMI_CONFIG_REGION=fixture-region GITHUB_ENV="$scratch/env"
aws() {
  [[ "$*" == "ssm get-parameter --region fixture-region --name /leadingterm/public-artifacts/gang --query Parameter.Value --output text" ]] || return 1
  printf '%s\n' "$CONFIG_VALUE"
}
export -f aws
export CONFIG_VALUE
for CONFIG_VALUE in \
  '{"home_region":"home-1","image_regions":["home-1","copy-2"]}' \
  '{"home_region":"bad region","image_regions":["home-1"]}' \
  '{"home_region":"home-1","image_regions":[]}' \
  '{"home_region":"home-1","image_regions":["copy-2\nbad"]}'; do
  : >"$GITHUB_ENV"
  : >"$scratch/config-output"
  status=0
  GITHUB_OUTPUT="$scratch/config-output" bash --noprofile --norc -euo pipefail "$config_step" >"$scratch/case.log" 2>&1 || status=$?
  if [[ $CONFIG_VALUE == '{"home_region":"home-1","image_regions":["home-1","copy-2"]}' ]]; then
    (( status == 0 ))
    [[ $(<"$GITHUB_ENV") == $'IMAGE_HOME_REGION=home-1\nIMAGE_REGIONS=home-1 copy-2' ]]
    [[ $(<"$scratch/config-output") == $'home-region=home-1\nimage-regions=home-1 copy-2' ]]
  else
    (( status != 0 ))
    [[ ! -s $GITHUB_ENV && ! -s $scratch/config-output ]]
  fi
done
export GH_REPO=example-org/gang SHA=0123456789012345678901234567890123456789
export GITHUB_OUTPUT="$scratch/output" CALLS="$scratch/calls"
python3() {
  case ${1:-} in
    tools/queue_ci.py)
      printf '%s\n' "$@" > "$CALLS"
      [[ $# == 6 && $2 == release && $3 == --sha && $4 == "$SHA" && $5 == --github-output && $6 == "$GITHUB_OUTPUT" ]] || return 1
      if [[ $CASE == failure ]]; then return 23; fi
      printf 'run-id=202\n' >> "$GITHUB_OUTPUT"
      ;;
    tools/changelog.py)
      [[ $# == 12 && $2 == --repo && $3 == . && $4 == render && $5 == --ref && $6 == "$RELEASE_COMMIT" && $7 == --tag && $8 == "$TAG" && $9 == --output && ${10} == "$CHANGELOG" && ${11} == --section-output && ${12} == "$SECTION" ]] || return 1
      printf 'validated\n' > "$CALLS"
      ;;
    *) return 1 ;;
  esac
}
export -f python3
cases=0
private_job="$scratch/private-locate.sh"
[[ $(yq -er '.jobs.locate.steps[0].if' "$workflow") == "github.event_name == 'push' && github.event.repository.private" ]]
yq -er '.jobs.locate.steps[0].run' "$workflow" >"$private_job"
printf '\nprintf reached > "%s"\n' "$CALLS" >>"$private_job"
rm -f "$CALLS"
status=0
bash --noprofile --norc -euo pipefail "$private_job" >"$scratch/case.log" 2>&1 || status=$?
[[ $status == 1 && ! -e $CALLS ]]
[[ $(<"$scratch/case.log") == '::error::Release publication requires the public repository because private mirrors skip the macOS job.' ]]
((cases += 1))
for CASE in success failure; do
  export CASE
  : >"$GITHUB_OUTPUT"
  rm -f "$CALLS"
  status=0
  bash --noprofile --norc -euo pipefail "$body" >"$scratch/case.log" 2>&1 || status=$?
  [[ -s $CALLS ]]
  if [[ $CASE == failure ]]; then
    (( status != 0 ))
    [[ ! -s $GITHUB_OUTPUT ]]
  else
    (( status == 0 ))
    [[ $(<"$GITHUB_OUTPUT") == run-id=202 ]]
  fi
  ((cases += 1))
done
export RELEASE_COMMIT="$SHA" TAG=v1.2.3 CHANGELOG="$scratch/changelog.md" SECTION="$scratch/section.md"
rm -f "$CALLS"
bash --noprofile --norc -euo pipefail "$validation"
[[ $(<"$CALLS") == validated ]]
((cases += 1))
# The real renderer must stop the job before its next step for an invalid tag.
export RELEASE_COMMIT
RELEASE_COMMIT=$(git -C "$script_dir/.." rev-parse HEAD)
export TAG=invalid
cat "$validation" > "$scratch/validation-job.sh"
printf '\nprintf reached > "%s"\n' "\$CALLS" >> "$scratch/validation-job.sh"
rm -f "$CALLS"
status=0
(unset -f python3; cd "$script_dir/.." && bash --noprofile --norc -euo pipefail "$scratch/validation-job.sh") >"$scratch/case.log" 2>&1 || status=$?
(( status != 0 ))
[[ ! -e $CALLS ]]
((cases += 1))
# Exercise the real bootstrap with isolated filesystem paths and fake privileged commands.
mkdir -p "$scratch/bin" "$scratch/etc/gang"
entrypoint=$(<"$script_dir/../infra/container/entrypoint.sh")
gang_dir=/etc/gang
entrypoint=${entrypoint//"$gang_dir"/"$scratch/etc/gang"}
printf '%s\n' "$entrypoint" >"$scratch/entrypoint.sh"
cat >"$scratch/bin/chown" <<'EOF'
#!/bin/sh
exit 0
EOF
cat >"$scratch/bin/su-exec" <<'EOF'
#!/bin/sh
[ -z "${GANG_CONFIG+x}${GANG_SECRET_0+x}${GANG_SECRET_1+x}${GANG_SECRET_FILES+x}" ] || exit 1
printf '%s\n' "$@" > "$TRACE_EXEC"
printf '%s' "${GANG_CONTROLLER_IDENTITY-}" > "$TRACE_IDENTITY"
printf '%s' "${GANG_CONTROLLER_LAUNCHED_AT-}" > "$TRACE_LAUNCHED"
EOF
cat >"$scratch/bin/wget" <<'EOF'
#!/bin/sh
[ "$*" = '-q -T 10 -O - http://169.254.170.2/v4/task' ] || exit 1
printf '%s' "$METADATA_RESPONSE"
EOF
chmod +x "$scratch/bin/"*
export PATH="$scratch/bin:$PATH" TRACE_EXEC="$scratch/exec" TRACE_IDENTITY="$scratch/identity" TRACE_LAUNCHED="$scratch/launched"
unset ECS_CONTAINER_METADATA_URI_V4 GANG_CONTROLLER_IDENTITY GANG_CONTROLLER_LAUNCHED_AT
printf 'nameserver 10.0.0.2\nsearch internal\n' >"$scratch/etc/resolv.conf"
export GANG_CONFIG=$'config contents\n' GANG_SECRET_FILES=$'0=database-password\n1=token' GANG_SECRET_0=$'password\n\n' GANG_SECRET_1='token value'
sh "$scratch/entrypoint.sh"
printf 'config contents\n' >"$scratch/expected-config"
printf 'password\n\n' >"$scratch/expected-secret"
cmp "$scratch/expected-config" "$scratch/etc/gang/gang.toml"
cmp "$scratch/expected-secret" "$scratch/etc/gang/secrets/database-password"
[[ $(<"$scratch/etc/gang/secrets/token") == 'token value' ]]
[[ $(stat -c %a "$scratch/etc/gang/gang.toml") == 600 ]]
[[ $(stat -c %a "$scratch/etc/gang/secrets/token") == 600 ]]
[[ $(stat -c %a "$scratch/etc/gang") == 755 ]]
[[ $(stat -c %a "$scratch/etc/gang/secrets") == 700 ]]
[[ $(<"$TRACE_EXEC") == $'65532:65532\n/usr/local/bin/gang\nserver\n--config\n'"$scratch/etc/gang/gang.toml" ]]
[[ $(<"$scratch/etc/resolv.conf") == $'nameserver 10.0.0.2\nsearch internal' ]]
[[ ! -e "$scratch/etc/gang/upstream-resolv.conf" ]]
((cases += 1))
for bad in '../escape' '.' 'bad/name' 'bad name'; do
  export GANG_SECRET_FILES="0=$bad"
  if sh "$scratch/entrypoint.sh" >"$scratch/case.log" 2>&1; then
    printf 'unsafe secret filename accepted: %s\n' "$bad" >&2
    exit 1
  fi
  ((cases += 1))
done
export ECS_CONTAINER_METADATA_URI_V4=http://169.254.170.2/v4
export GANG_SECRET_FILES=$'0=database-password\n1=token'
export METADATA_RESPONSE='{"TaskARN":"arn:aws:ecs:example:123:task/cluster/stable","Containers":[{"Name":"controller","CreatedAt":"2026-11-22T12:34:56.123Z"}]}'
expected_identity=$(printf '%s' 'arn:aws:ecs:example:123:task/cluster/stable' | sha256sum)
expected_identity=${expected_identity%% *}
sh "$scratch/entrypoint.sh"
[[ $(<"$TRACE_IDENTITY") == "$expected_identity" ]]
[[ $(<"$TRACE_LAUNCHED") == '2026-11-22T12:34:56.123Z' ]]
sh "$scratch/entrypoint.sh"
[[ $(<"$TRACE_IDENTITY") == "$expected_identity" ]]
[[ $(<"$TRACE_LAUNCHED") == '2026-11-22T12:34:56.123Z' ]]
((cases += 1))
responses=(
  '{}'
  '{"TaskARN":"invalid"}'
  'not-json'
  '{"TaskARN":"arn:task","Containers":[]}'
  '{"TaskARN":"arn:task","Containers":[{"Name":"controller","CreatedAt":"invalid"}]}'
  '{"TaskARN":"arn:task","Containers":[{"Name":"controller"}]}'
  '{"TaskARN":"arn:task","Containers":[{"Name":"controller","CreatedAt":"2026-11-22T12:34:56Z"},{"Name":"controller","CreatedAt":"2026-11-22T12:34:56Z"}]}'
)
for response in "${responses[@]}"; do
  export METADATA_RESPONSE="$response"
  rm -f "$TRACE_EXEC"
  if sh "$scratch/entrypoint.sh" >"$scratch/case.log" 2>&1 || [[ -e $TRACE_EXEC ]]; then
    printf 'invalid task metadata reached controller\n' >&2
    exit 1
  fi
  ((cases += 1))
done
printf '%d cases, 0 failures\n' "$cases"
