"""Prepare and enforce the checksum-pinned Gate 2 predecessor."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from changelog import ChangelogError, version


REPOSITORY = "leadingterm/gang"
PIN = Path(__file__).resolve().parents[1] / "bazel/releases/predecessor.json"
ARCHITECTURES = ("aarch64", "x86_64")
FIXTURE = "gang-upgrade-fixture.json"
SHA256 = re.compile(r"[0-9a-f]{64}")


def release_version(tag: str) -> tuple[int, int, int]:
    major, minor, patch, prerelease = version(tag)
    if prerelease is not None:
        raise ValueError(f"expected a stable release tag, got {tag!r}")
    return major, minor, patch


def parse_checksums(sums: str) -> dict[str, str]:
    assets = {f"gang-{arch}-unknown-linux-musl" for arch in ARCHITECTURES}
    required = assets | {FIXTURE}
    digests = {}
    for line in sums.splitlines():
        words = line.split()
        if len(words) != 2 or words[1] not in assets | {FIXTURE}:
            continue
        digest, asset = words
        if asset in digests or not SHA256.fullmatch(digest):
            raise ValueError(f"duplicate or invalid SHA256SUMS entry for {asset}")
        digests[asset] = digest
    for asset in sorted(required):
        if asset not in digests:
            raise ValueError(f"SHA256SUMS lacks {asset}")
    return digests


def prepare(pin: Path, tag: str, sums: str) -> None:
    release_version(tag)
    digests = parse_checksums(sums)
    binaries = {arch: digests[f"gang-{arch}-unknown-linux-musl"] for arch in ARCHITECTURES}
    data = {"tag": tag, "binaries": binaries, "fixture": digests[FIXTURE]}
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
    if not SHA256.fullmatch(data.get("fixture", "")):
        raise ValueError(f"predecessor {latest} pins no valid {FIXTURE} digest")
    if candidate is not None and version(candidate)[:3] <= latest_version:
        raise ValueError(f"candidate {candidate} is not newer than predecessor {latest}")


def gh(*arguments: str) -> str:
    return subprocess.check_output(["gh", *arguments], text=True, timeout=60)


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
            prepare(PIN, latest, sums)
            check(PIN, gh("api", f"repos/{REPOSITORY}/releases/latest", "--jq", ".tag_name").strip())
        else:
            check(PIN, latest, args.candidate)
    except (ChangelogError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"release predecessor: {error}", file=sys.stderr)
        return 1
    print(f"Gate 2 predecessor: {latest}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
