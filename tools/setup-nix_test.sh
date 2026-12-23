#!/usr/bin/env bash
# The pinned Nix archive fetch of the setup-nix action: it verifies the digest, retries a failed or
# corrupt response and then succeeds, gives up with a clear error, and the install unpacks only what it
# fetched. `curl` is replaced by a fake that serves a scripted sequence of responses.
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
action_dir="$script_dir/../.github/actions/setup-nix"
fetch="$action_dir/fetch-nix-archive.sh"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

fail() { echo "$1" >&2; exit 1; }

case "$(uname -m)" in x86_64) arch=x86_64 ;; *) arch=aarch64 ;; esac
case "$(uname -s)" in Darwin) system=$arch-darwin ;; *) system=$arch-linux ;; esac
name=nix-2.34.7-$system.tar.zstd
printf 'the pinned archive\n' >"$scratch/good"
if command -v sha256sum >/dev/null; then good=$(sha256sum "$scratch/good" | cut -d' ' -f1); else good=$(shasum -a 256 "$scratch/good" | cut -d' ' -f1); fi
printf '%s  %s\n' "$good" "$name" >"$scratch/sums"

mkdir "$scratch/bin"
cat >"$scratch/bin/curl" <<'CURL'
#!/usr/bin/env bash
# Answers the n-th call with the n-th word of $RESPONSES: good, corrupt or error.
set -euo pipefail
n=$(($(cat "$CALLS" 2>/dev/null || echo 0) + 1))
echo "$n" >"$CALLS"
out= url=
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  case ${args[i]} in --output) out=${args[i + 1]} ;; http*) url=${args[i]} ;; esac
done
echo "$url" >>"$URLS"
read -r -a responses <<<"$RESPONSES"
case ${responses[n - 1]:-error} in
  good) cp "$GOOD" "$out" ;;
  corrupt) printf '<html>502 Bad Gateway</html>\n' >"$out" ;;
  error) exit 22 ;;
esac
CURL
chmod +x "$scratch/bin/curl"
export PATH="$scratch/bin:$PATH" CALLS="$scratch/calls" URLS="$scratch/urls" GOOD="$scratch/good" FETCH_RETRY_DELAYS="0 0 0"

run() { # RESPONSES -> status; resets the fake and the destination
  rm -rf "$scratch/dest" "$CALLS" "$URLS"
  RESPONSES=$1 "$fetch" "$scratch/sums" v35 2.34.7 "$scratch/dest" >"$scratch/log" 2>&1
}
calls() { cat "$CALLS"; }

run "good" || fail "a good first response failed"
[[ $(calls) == 1 && $(<"$scratch/dest/$name") == "the pinned archive" ]] || fail "the good response was not stored"
[[ $(<"$URLS") == "https://github.com/nixbuild/nix-quick-install-action/releases/download/v35/$name" ]] || fail "wrong URL: $(<"$URLS")"

run "corrupt good" || { cat "$scratch/log" >&2; fail "a corrupt first response was not retried"; }
[[ $(calls) == 2 && $(<"$scratch/dest/$name") == "the pinned archive" ]] || fail "the retry did not store the good response"

run "error corrupt error good" || fail "a failed request and two corrupt ones were not retried to success"
[[ $(calls) == 4 ]] || fail "wrong number of attempts: $(calls)"

status=0
run "corrupt corrupt corrupt corrupt" || status=$?
(( status != 0 )) || fail "four corrupt responses were accepted"
grep -q "Could not fetch https://github.com/nixbuild/nix-quick-install-action/releases/download/v35/$name after 4 attempts: sha256 is " "$scratch/log" || fail "no clear error: $(<"$scratch/log")"
[[ $(calls) == 4 ]] || fail "gave up after $(calls) attempts"
[[ -z $(ls "$scratch/dest") ]] || fail "a corrupt download was left in the destination: $(ls "$scratch/dest")"

status=0
run "error error error error" || status=$?
(( status != 0 )) || fail "four failed requests were accepted"
grep -q "the request failed" "$scratch/log" || fail "a failed request is not named: $(<"$scratch/log")"

printf 'not a digest  %s\n' "$name" >"$scratch/bad-sums"
status=0
rm -rf "$scratch/dest" "$CALLS"
RESPONSES=good "$fetch" "$scratch/bad-sums" v35 2.34.7 "$scratch/dest" >"$scratch/log" 2>&1 || status=$?
(( status != 0 )) || fail "an entry that is not a SHA-256 was accepted"
[[ ! -e $CALLS ]] || fail "downloaded before checking the pin"
status=0
RESPONSES=good "$fetch" "$scratch/sums" v35 9.9.9 "$scratch/dest" >"$scratch/log" 2>&1 || status=$?
(( status != 0 )) || fail "an unpinned version was fetched"

# The checked-in pins cover every system a job runs on, for the version the action installs.
sums="$action_dir/nix-archives.sha256"
for s in x86_64-linux aarch64-linux aarch64-darwin; do
  grep -Eq "^[0-9a-f]{64}  nix-2\.34\.7-$s\.tar\.zstd$" "$sums" || fail "no pin for $s"
done
[[ $(wc -l <"$sums" | tr -d ' ') == 3 ]] || fail "unexpected entries in $sums"
yq -o=json '.' "$action_dir/action.yml" | jq -e '
  def require($ok; $message): if $ok then . else error($message) end;
  [.runs.steps[] | select(.id == "nix-archive")] as $fetch
  | [.runs.steps[] | select((.uses // "") | startswith("nixbuild/nix-quick-install-action@"))] as $install
  | require($fetch | length == 1; "one nix-archive step, found \($fetch | length)")
  | require($install | length == 1; "one nix-quick-install step, found \($install | length)")
  | require($fetch[0].env.NIX_VERSION == "2.34.7"; "the fetch step pins Nix 2.34.7, found \($fetch[0].env.NIX_VERSION)")
  | require($install[0].with.nix_version == "${{ steps.nix-archive.outputs.version }}"; "the install takes the verified version, found \($install[0].with.nix_version)")
  | require($install[0].with.nix_archives_url == "${{ steps.nix-archive.outputs.url }}"; "the install unpacks the verified archive, found \($install[0].with.nix_archives_url)")
  | require(([.runs.steps[].id // ""] | index("nix-archive")) < ([.runs.steps[] | (.uses // "") | startswith("nixbuild/")] | index(true)); "the fetch step runs before the install")
' >/dev/null || fail "the install does not unpack what the fetch step verified"
echo "setup-nix: the pinned Nix archive is verified, retried on a bad response, and the only thing the install unpacks"
