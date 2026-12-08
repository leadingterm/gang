#!/usr/bin/env bash
# Fetches the pinned Nix archive for this runner into DEST, verified against SUMS, so that the install
# never unpacks an HTTP error page or a truncated download. The release hosts archives named
# nix-VERSION-SYSTEM.tar.zstd; SUMS is a sha256sum listing of them.
# Usage: fetch-nix-archive.sh SUMS RELEASE VERSION DEST
# Retries on a failed request and on a digest mismatch, waiting FETCH_RETRY_DELAYS seconds (space
# separated, one wait per retry) between attempts.
set -euo pipefail
if (( $# != 4 )); then
  echo "Usage: $0 SUMS RELEASE VERSION DEST" >&2
  exit 2
fi
sums=$1 release=$2 version=$3 dest=$4
read -r -a delays <<<"${FETCH_RETRY_DELAYS-5 15 45}"

case "$(uname -m)" in
  x86_64) arch=x86_64 ;;
  arm64 | aarch64) arch=aarch64 ;;
  *) echo "::error::Unsupported architecture: $(uname -m)" >&2; exit 1 ;;
esac
case "$(uname -s)" in
  Darwin) system=$arch-darwin ;;
  Linux) system=$arch-linux ;;
  *) echo "::error::Unsupported operating system: $(uname -s)" >&2; exit 1 ;;
esac
name=nix-$version-$system.tar.zstd
url=https://github.com/nixbuild/nix-quick-install-action/releases/download/$release/$name

expected=$(awk -v name="$name" '$2 == name { print $1 }' "$sums")
if [[ ! $expected =~ ^[0-9a-f]{64}$ ]]; then
  echo "::error::No pinned SHA-256 for $name in $sums; add it with the release that serves it." >&2
  exit 1
fi

digest() {
  if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

mkdir -p "$dest"
partial=$(mktemp "$dest/$name.XXXXXX")
trap 'rm -f "$partial"' EXIT
attempt=0
while true; do
  attempt=$((attempt + 1))
  reason=
  if ! curl --fail --silent --show-error --location --connect-timeout 20 --max-time 300 --output "$partial" "$url"; then
    reason="the request failed"
  else
    actual=$(digest "$partial")
    if [[ $actual == "$expected" ]]; then
      mv "$partial" "$dest/$name"
      echo "Fetched $name (sha256 $expected) on attempt $attempt"
      exit 0
    fi
    reason="sha256 is $actual, not $expected"
  fi
  if (( attempt > ${#delays[@]} )); then
    echo "::error::Could not fetch $url after $attempt attempts: $reason" >&2
    exit 1
  fi
  echo "Attempt $attempt for $url failed ($reason); retrying in ${delays[attempt-1]} s" >&2
  sleep "${delays[attempt-1]}"
done
