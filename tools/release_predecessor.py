"""Prepare and enforce the checksum-pinned Gate 2 predecessor."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.request import urlopen


REPOSITORY = "leadingterm/gang"
PIN = Path(__file__).resolve().parents[1] / "bazel/releases/predecessor.json"
ARCHITECTURES = ("aarch64", "x86_64")
VERSION = re.compile(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")
SHA256 = re.compile(r"[0-9a-f]{64}")


def release_version(tag: str) -> tuple[int, ...]:
    match = VERSION.fullmatch(tag)
    if not match:
        raise ValueError(f"expected a stable release tag, got {tag!r}")
    return tuple(map(int, match.groups()))


def parse_checksums(sums: str) -> dict[str, str]:
    assets = {f"gang-{arch}-unknown-linux-musl": arch for arch in ARCHITECTURES}
    digests = {}
    for line in sums.splitlines():
        words = line.split()
        if len(words) != 2 or words[1] not in assets:
            continue
        digest, asset = words
        arch = assets[asset]
        if arch in digests or not SHA256.fullmatch(digest):
            raise ValueError(f"duplicate or invalid SHA256SUMS entry for {asset}")
        digests[arch] = digest
    for asset, arch in assets.items():
        if arch not in digests:
            raise ValueError(f"SHA256SUMS lacks {asset}")
    return digests


def prepare(pin: Path, tag: str, sums: str, source_digest: str) -> None:
    release_version(tag)
    if not SHA256.fullmatch(source_digest):
        raise ValueError("invalid source archive SHA-256")
    digests = parse_checksums(sums)
    data = {"tag": tag, "binaries": {arch: digests[arch] for arch in ARCHITECTURES}, "source": source_digest}
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=pin.parent, delete=False) as staged:
        path = Path(staged.name)
        try:
            json.dump(data, staged, indent=2)
            staged.write("\n")
            staged.close()
            path.chmod(0o644)
            path.replace(pin)
        finally:
            path.unlink(missing_ok=True)


def check(pin: Path, latest: str, candidate: str | None = None) -> None:
    latest_version = release_version(latest)
    data = json.loads(pin.read_text(encoding="utf-8"))
    if data.get("tag") != latest:
        raise ValueError(f"latest published release is {latest}; advance the Gate 2 predecessor pin")
    if candidate is not None and release_version(candidate) <= latest_version:
        raise ValueError(f"candidate {candidate} is not newer than predecessor {latest}")


def gh(*arguments: str) -> str:
    return subprocess.check_output(["gh", *arguments], text=True, timeout=60)


def source_checksum(tag: str) -> str:
    url = f"https://codeload.github.com/{REPOSITORY}/tar.gz/refs/tags/{tag}"
    digest = hashlib.sha256()
    with urlopen(url, timeout=30) as archive:
        while chunk := archive.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("advance")
    commands.add_parser("check").add_argument("--candidate")
    args = parser.parse_args()
    try:
        latest = gh("api", f"repos/{REPOSITORY}/releases/latest", "--jq", ".tag_name").strip()
        release_version(latest)
        if args.command == "advance":
            sums = gh("release", "download", latest, "--repo", REPOSITORY,
                      "--pattern", "SHA256SUMS", "--output", "-")
            prepare(PIN, latest, sums, source_checksum(latest))
            check(PIN, gh("api", f"repos/{REPOSITORY}/releases/latest", "--jq", ".tag_name").strip())
        else:
            check(PIN, latest, args.candidate)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"release predecessor: {error}", file=sys.stderr)
        return 1
    print(f"Gate 2 predecessor: {latest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
