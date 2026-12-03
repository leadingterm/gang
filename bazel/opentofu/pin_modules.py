"""Pin the Go module manifests and ZIPs needed to vendor verified OpenTofu source."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import tempfile
from pathlib import Path


def unescape(value: str) -> str:
    return re.sub(r"!([a-z])", lambda match: match[1].upper(), value)


def pin_modules(go: Path, source: Path, cache: Path, scratch: Path) -> dict[str, str]:
    manifests = {name: (source / name).read_bytes() for name in ("go.mod", "go.sum")}
    sums = {tuple(line.split()[:2]) for line in manifests["go.sum"].decode().splitlines()}
    env = dict(
        os.environ,
        GO111MODULE="on",
        GOENV="off",
        GOFLAGS="",
        GOWORK="off",
        GOMAXPROCS="2",
        GOTOOLCHAIN="local",
        GOROOT=str(go.parent.parent),
        GOMODCACHE=str(cache),
        GOPATH=str(scratch / "gopath"),
        GOCACHE=str(scratch / "cache"),
        GOPROXY="https://proxy.golang.org",
        GOSUMDB="sum.golang.org",
        GOPRIVATE="",
        GONOPROXY="",
        GONOSUMDB="",
        GOINSECURE="",
        GOVCS="*:off",
    )
    subprocess.run([go, "mod", "vendor", "-o", scratch / "vendor"], cwd=source, env=env, check=True)
    if any((source / name).read_bytes() != content for name, content in manifests.items()):
        raise ValueError("vendoring changed the pinned OpenTofu module manifests")

    proxy = cache / "cache" / "download"
    pins = {}
    modules = []
    for path in sorted(proxy.glob("**/@v/*")):
        relative = path.relative_to(proxy)
        if path.suffix not in {".mod", ".zip"} or not path.is_file():
            continue
        module = unescape("/".join(relative.parts[:-2]))
        version = unescape(path.stem)
        if (module, version) not in sums and (module, version + "/go.mod") not in sums:
            continue
        if path.suffix == ".zip":
            modules.append(f"{module}@{version}")
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1 << 20), b""):
                digest.update(chunk)
        pins[relative.as_posix()] = digest.hexdigest()

    if not modules:
        raise ValueError("vendoring produced no OpenTofu module archives")
    checksum_workspace = scratch / "sumdb"
    checksum_workspace.mkdir()
    subprocess.run(
        [go, "mod", "download", "-json", *modules],
        cwd=checksum_workspace,
        env=env,
        check=True,
        stdout=subprocess.DEVNULL,
    )
    return pins


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", required=True, type=Path, help="path to the pinned Go executable")
    parser.add_argument("--source", required=True, type=Path, help="verified unpacked OpenTofu source")
    parser.add_argument("--cache", type=Path, help="reuse an isolated module cache for this source")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="opentofu-pins-") as temporary:
        scratch = Path(temporary)
        cache = args.cache.resolve() if args.cache else scratch / "modules"
        pins = pin_modules(args.go.resolve(), args.source.resolve(), cache, scratch)
    print(json.dumps(pins, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
