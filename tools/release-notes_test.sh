#!/usr/bin/env bash
# Exercise the actual release workflow steps without publishing or a network.
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
workflow="$script_dir/../.github/workflows/release.yml"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
render="$scratch/render.sh"
sums="$scratch/sums.sh"
publish="$scratch/publish.sh"
yq -er '.jobs.publish.steps[] | select(.name == "Render changelog") | .run' "$workflow" >"$render"
yq -er '.jobs.publish.steps[] | select(.name == "Write SHA256SUMS") | .run' "$workflow" >"$sums"
yq -er '.jobs.publish.steps[] | select(.name == "Publish the release") | .run' "$workflow" >"$publish"
yq -o=json '.jobs.publish.steps' "$workflow" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  def expect($found; $wanted; $message): require($found == $wanted; "\($message): expected \($wanted | tojson), found \($found | tojson)");
  expect([.[] | select((.uses // "") | startswith("actions/checkout@")) | .with]; [{"ref":"${{ github.sha }}", "path":".source", "fetch-depth":0, "persist-credentials":false}]; "publish checks out the release commit into .source with history") |
  expect([.[] | select(.name == "Render changelog") | [.env.RELEASE_COMMIT, .env.TAG, .env.SECTION]]; [["${{ github.sha }}", "${{ github.ref_name }}", "${{ runner.temp }}/release-section.md"]]; "the changelog is rendered for the release commit and tag") |
  expect([.[] | select(.name == "Publish the release") | [.env.SECTION, .env.NOTES, .env.RUN_URL]]; [["${{ runner.temp }}/release-section.md", "${{ runner.temp }}/release-notes.md", "${{ github.server_url }}/${{ github.repository }}/actions/runs/${{ needs.locate.outputs.run-id }}"]]; "the release is published with its section, notes and run URL") |
  expect([.[] | select((.uses // "") | startswith("actions/attest-build-provenance@")) | .with["subject-checksums"]]; ["dist/SHA256SUMS"]; "provenance attests the checksums") |
  require(([.[] | .name] | index("Render changelog")) < ([.[] | .name] | index("Write SHA256SUMS")); "the changelog is rendered before the checksums are written") |
  require(([.[] | .name] | index("Write SHA256SUMS")) < ([.[] | .name] | index("Publish the release")); "the checksums are written before the release is published")
' >/dev/null
export RELEASE_COMMIT=0123456789012345678901234567890123456789
export RUN_URL=https://github.com/example-org/gang/actions/runs/123
export SECTION="$scratch/section.md" NOTES="$scratch/notes.md" capture="$scratch/capture"
export FIXTURE="$scratch/fixture.md"
printf '%s\n' '## v1.2.3' '' "Keep \`code\`, \$variables, \"quotes\", and \$(literal) intact." '' 'Upgrade warning: preserve the database.' > "$FIXTURE"
python3() {
  [[ $# == 12 && $1 == .source/tools/changelog.py && $2 == --repo && $3 == .source && $4 == render && $5 == --ref && $6 == "$RELEASE_COMMIT" && $7 == --tag && $8 == "$TAG" && $9 == --output && ${10} == dist/CHANGELOG.md && ${11} == --section-output && ${12} == "$SECTION" ]] || return 1
  if [[ ${RENDER_FAIL:-false} == true ]]; then return 23; fi
  cp "$FIXTURE" "$SECTION"
  cp "$FIXTURE" dist/CHANGELOG.md
}
export -f python3
gh() {
  [[ $1 == release && $2 == create && $3 == "$TAG" ]] || return 1
  shift 3
  local notes='' generated=false prerelease=false verified=false darwin=0 linux_x86=0 linux_arm=0 changelog=0 sums=0 fixture=0
  while (( $# )); do
    case "$1" in
      --notes-file) notes=$2; shift 2 ;;
      --title) [[ $2 == "$TAG" ]] || return 1; shift 2 ;;
      --generate-notes) generated=true; shift ;;
      --prerelease) prerelease=true; shift ;;
      --verify-tag) verified=true; shift ;;
      gang-aarch64-apple-darwin) ((darwin += 1)); shift ;;
      gang-x86_64-unknown-linux-musl) ((linux_x86 += 1)); shift ;;
      gang-aarch64-unknown-linux-musl) ((linux_arm += 1)); shift ;;
      gang-upgrade-fixture.json) ((fixture += 1)); shift ;;
      CHANGELOG.md) ((changelog += 1)); shift ;;
      SHA256SUMS) ((sums += 1)); shift ;;
      *) return 1 ;;
    esac
  done
  [[ $notes == "$NOTES" ]] || return 1
  cmp "$EXPECTED_NOTES" "$notes" || return 1
  [[ $generated == true && $verified == true && $prerelease == "$EXPECTED_PRERELEASE" ]] || return 1
  [[ $linux_x86 == 1 && $linux_arm == 1 && $changelog == 1 && $sums == 1 && $fixture == 1 ]] || return 1
  [[ $darwin == 1 ]] || return 1
  printf 'published\n' >"$capture"
}
export -f gh
cases=0
for TAG in v1.2.3 v1.2.3-rc.1; do
  export TAG EXPECTED_PRERELEASE=false
  if [[ $TAG == *-* ]]; then EXPECTED_PRERELEASE=true; fi
  root="$scratch/$TAG"
  mkdir -p "$root/dist"
  printf 'binary\n' >"$root/dist/gang-x86_64-unknown-linux-musl"
  printf 'binary\n' >"$root/dist/gang-aarch64-unknown-linux-musl"
  (cd "$root" && bash --noprofile --norc -euo pipefail "$render")
  cmp "$FIXTURE" "$root/dist/CHANGELOG.md"
  printf '{}\n' >"$root/dist/gang-upgrade-fixture.json"
  if (cd "$root/dist" && bash --noprofile --norc -euo pipefail "$sums"); then
    printf 'missing Darwin binary must prevent checksum publication\n' >&2
    exit 1
  fi
  printf 'binary\n' >"$root/dist/gang-aarch64-apple-darwin"
  rm "$root/dist/gang-upgrade-fixture.json"
  if (cd "$root/dist" && bash --noprofile --norc -euo pipefail "$sums"); then
    printf 'missing upgrade fixture must prevent checksum publication\n' >&2
    exit 1
  fi
  printf '{}\n' >"$root/dist/gang-upgrade-fixture.json"
  (cd "$root/dist" && bash --noprofile --norc -euo pipefail "$sums" && sha256sum --check --strict SHA256SUMS)
  [[ $(grep -c '  CHANGELOG.md$' "$root/dist/SHA256SUMS") == 1 ]]
  [[ $(grep -c '  gang-upgrade-fixture.json$' "$root/dist/SHA256SUMS") == 1 ]]
  export EXPECTED_NOTES="$scratch/expected.md"
  cat "$FIXTURE" > "$EXPECTED_NOTES"
  printf '\n\n%s\n' "Binaries built and tested by CI run $RUN_URL. Primary public AMIs of each architecture: gang-amis.json." >> "$EXPECTED_NOTES"
  (cd "$root/dist" && bash --noprofile --norc -euo pipefail "$publish")
  [[ -f $capture ]]
  rm "$capture"
  ((cases += 1))
done
export RENDER_FAIL=true
rm "$SECTION"
if (cd "$root" && bash --noprofile --norc -euo pipefail "$render"); then
  echo 'render failure must stop publication' >&2
  exit 1
fi
if (cd "$root/dist" && bash --noprofile --norc -euo pipefail "$publish"); then
  echo 'missing section must stop publication' >&2
  exit 1
fi
[[ ! -e $capture ]]
((cases += 1))
printf '%d cases, 0 failures\n' "$cases"
