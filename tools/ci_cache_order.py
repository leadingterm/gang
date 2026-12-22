#!/usr/bin/env python3
"""Plan how to evict a staged Bazel cache, lowest value first, one whole unit at a time.

A unit is either an action result (its entry and the blobs it names) or a repository archive (its payload
and markers). A blob is never a unit of its own: Bazel treats a result whose blob is missing as a cache
miss, so a half-evicted result is dead weight. Evicting a result removes its entry, and each blob it names
goes with the last result that names it; a blob no result names, and a result naming a blob that is gone,
are dead already and go first.

Value density is the jobs that used a unit, times the seconds its loss costs them, per compressed byte.
A result costs the execution time Bazel records in it, and its bytes are its entry plus each blob's bytes
divided among the results that name the blob. An archive costs the time to download its bytes again at
the given rate. Ties go to the oldest.

Usage: ci_cache_order.py [--uses USES] --fetch-rate BYTES_PER_SECOND STAGE
       ci_cache_order.py --dangling STAGE
       ci_cache_order.py --check-uses USES
USES is a NUL-delimited `<count> <path>` record per unit: the number of jobs that used it, absent meaning
one. The plan is one NUL-terminated `<compressed bytes freed>\\t<path>...` record per eviction, paths
relative to STAGE. --dangling lists the results that name a blob the stage lacks."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
import hashlib
import re
import subprocess
import sys

# Field numbers of build.bazel.remote.execution.v2 messages.
ACTION_RESULT_OUTPUT_FILES = 2
ACTION_RESULT_OUTPUT_DIRECTORIES = 3
ACTION_RESULT_STDOUT_DIGEST = 6
ACTION_RESULT_STDERR_DIGEST = 8
ACTION_RESULT_METADATA = 9
OUTPUT_FILE_DIGEST = 2
OUTPUT_DIRECTORY_TREE = 3
METADATA_EXECUTION_START = 7
METADATA_EXECUTION_COMPLETED = 8
DIGEST_HASH = 1
TREE_ROOT = 1
TREE_CHILDREN = 2
DIRECTORY_FILES = 1
FILE_NODE_DIGEST = 2

HASH = re.compile(r"^[0-9a-f]{64}$")
# Bazel never stores the empty blob: every result with an empty stream names it.
EMPTY = hashlib.sha256(b"").hexdigest()
USE_COUNT = re.compile(r"^ *([0-9]+) ([^\s]+)$")
CHUNK = 1 << 20


class CostError(Exception):
    """Bytes that are not the protobuf message they must be."""


class UsesError(Exception):
    """A use-count record that is not `<count> <path>`."""


def varint(data: bytes, index: int) -> tuple[int, int]:
    value = shift = 0
    while True:
        if index >= len(data):
            raise CostError("truncated varint")
        byte = data[index]
        index += 1
        value |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            return value, index


def fields(data: bytes):
    """Yields (field number, value) of one message; length-delimited values are bytes, varints ints."""
    index = 0
    while index < len(data):
        key, index = varint(data, index)
        number, kind = key >> 3, key & 7
        if kind == 0:
            value, index = varint(data, index)
        elif kind == 2:
            length, index = varint(data, index)
            if index + length > len(data):
                raise CostError("truncated field")
            value = data[index:index + length]
            index += length
        elif kind == 1:
            value, index = data[index:index + 8], index + 8
        elif kind == 5:
            value, index = data[index:index + 4], index + 4
        else:
            raise CostError(f"unsupported wire type {kind}")
        yield number, value


def message(data: bytes, number: int):
    return (value for field_, value in fields(data) if field_ == number)


def digest_hash(data: bytes) -> str | None:
    for value in message(data, DIGEST_HASH):
        text = value.decode("ascii", "replace")
        return text if HASH.match(text) and text != EMPTY else None
    return None


def timestamp(data: bytes) -> float:
    seconds = nanos = 0
    for number, value in fields(data):
        if number == 1:
            seconds = value
        elif number == 2:
            nanos = value
    return seconds + nanos / 1e9


def execution_seconds(result: bytes) -> float:
    for metadata in message(result, ACTION_RESULT_METADATA):
        start = completed = None
        for number, value in fields(metadata):
            if number == METADATA_EXECUTION_START:
                start = timestamp(value)
            elif number == METADATA_EXECUTION_COMPLETED:
                completed = timestamp(value)
        if start is not None and completed is not None and completed > start:
            return completed - start
    return 0.0


def tree_files(tree: bytes) -> list[str]:
    hashes = []
    directories = [*message(tree, TREE_ROOT), *message(tree, TREE_CHILDREN)]
    for directory in directories:
        for node in message(directory, DIRECTORY_FILES):
            for value in message(node, FILE_NODE_DIGEST):
                found = digest_hash(value)
                if found:
                    hashes.append(found)
    return hashes


def compressed_size(path: Path) -> int:
    """The bytes `zstd -3` makes of the file, as ci-cache.sh measures the stage."""
    with subprocess.Popen(["zstd", "-q", "-3", "-c", "--", str(path)], stdout=subprocess.PIPE) as process:
        total = 0
        while chunk := process.stdout.read(CHUNK):
            total += len(chunk)
    if process.returncode:
        raise OSError(f"zstd failed on {path}")
    return total


@dataclass
class Blob:
    path: str
    size: int


@dataclass
class Result:
    path: str
    seconds: float
    mtime: float
    size: int
    names: set[str]
    broken: bool = False


@dataclass
class Unit:
    density: float
    mtime: float
    path: str
    files: list[str] = field(default_factory=list)
    names: set[str] = field(default_factory=set)
    size: int = 0


def stage_files(stage: Path, pattern: str):
    for path in sorted((stage / "disk").glob(pattern)):
        if path.is_file():
            yield path


def read_blobs(stage: Path) -> dict[str, Blob]:
    blobs = {}
    for path in stage_files(stage, "**/cas/??/*"):
        blobs[path.name] = Blob(str(path.relative_to(stage)), compressed_size(path))
    return blobs


def read_results(stage: Path, blobs: dict[str, Blob]) -> list[Result]:
    results = []
    for path in stage_files(stage, "**/ac/??/*"):
        try:
            data = path.read_bytes()
            seconds = execution_seconds(data)
            names = references(data, blobs, stage)
        except CostError:
            # Bazel cannot use an entry that is not a result, so it is dead and costs nothing.
            seconds, names = 0.0, set()
            results.append(Result(str(path.relative_to(stage)), 0.0, path.stat().st_mtime,
                                  compressed_size(path), names, broken=True))
            continue
        results.append(Result(str(path.relative_to(stage)), seconds, path.stat().st_mtime,
                              compressed_size(path), names))
    return results


def references(result: bytes, blobs: dict[str, Blob], stage: Path) -> set[str]:
    """Every blob a hit of this result needs."""
    needed: set[str] = set()
    for output in message(result, ACTION_RESULT_OUTPUT_FILES):
        for value in message(output, OUTPUT_FILE_DIGEST):
            found = digest_hash(value)
            if found:
                needed.add(found)
    for number in (ACTION_RESULT_STDOUT_DIGEST, ACTION_RESULT_STDERR_DIGEST):
        for value in message(result, number):
            found = digest_hash(value)
            if found:
                needed.add(found)
    for output in message(result, ACTION_RESULT_OUTPUT_DIRECTORIES):
        for value in message(output, OUTPUT_DIRECTORY_TREE):
            found = digest_hash(value)
            if not found:
                continue
            needed.add(found)
            if found in blobs:
                try:
                    needed.update(tree_files((stage / blobs[found].path).read_bytes()))
                except CostError:
                    needed.add("0" * 64)  # a tree that cannot be read names a blob nothing has
    return needed


def dangling(stage: Path) -> list[str]:
    blobs = read_blobs(stage)
    return [r.path for r in read_results(stage, blobs) if r.broken or not r.names <= blobs.keys()]


def read_uses(path: Path | None) -> dict[str, int]:
    jobs: dict[str, int] = {}
    if path is None:
        return jobs
    for record in path.read_bytes().split(b"\0")[:-1] if path.stat().st_size else []:
        found = USE_COUNT.match(record.decode("utf-8", "replace"))
        if not found:
            raise UsesError(f"invalid use count record: {record!r}")
        jobs[found.group(2)] = int(found.group(1))
    return jobs


def archives(stage: Path, jobs: dict[str, int], fetch_rate: int) -> list[Unit]:
    units = []
    root = stage / "repository" / "content_addressable" / "sha256"
    for payload in sorted(root.glob("*/file")) if root.is_dir() else []:
        folder = payload.parent
        files = sorted(p for p in folder.iterdir() if p.is_file())
        size = sum(compressed_size(p) for p in files)
        relative = str(folder.relative_to(stage))
        count = jobs.get(f"{relative}/file", 1)
        units.append(Unit(count / fetch_rate, payload.stat().st_mtime, relative, [relative], set(), size))
    return units


def plan(stage: Path, jobs: dict[str, int], fetch_rate: int) -> list[tuple[int, list[str]]]:
    blobs = read_blobs(stage)
    results = read_results(stage, blobs)
    named: dict[str, int] = defaultdict(int)
    for result in results:
        for name in result.names:
            named[name] += 1
    alive = [r for r in results if not r.broken and r.names <= blobs.keys()]
    sharers: dict[str, int] = defaultdict(int)
    for result in alive:
        for name in result.names:
            sharers[name] += 1
    units: list[Unit] = []
    for result in results:
        if result in alive:
            size = result.size + sum(blobs[n].size / sharers[n] for n in result.names)
            density = jobs.get(result.path, 1) * result.seconds / max(size, 1)
        else:
            density = 0.0
        units.append(Unit(density, result.mtime, result.path, [result.path], result.names, result.size))
    for name, blob in blobs.items():
        if not named[name]:
            path = stage / blob.path
            units.append(Unit(0.0, path.stat().st_mtime, blob.path, [blob.path], set(), blob.size))
    units.extend(archives(stage, jobs, fetch_rate))
    units.sort(key=lambda u: (u.density, u.mtime, u.path))
    steps = []
    for unit in units:
        files, freed = list(unit.files), unit.size
        for name in sorted(unit.names):
            named[name] -= 1
            if named[name] == 0 and name in blobs:
                files.append(blobs[name].path)
                freed += blobs[name].size
        steps.append((freed, files))
    return steps


def main(arguments: list[str]) -> int:
    uses = None
    rate = None
    stage = None
    check = False
    check_uses = False
    index = 0
    while index < len(arguments):
        argument = arguments[index]
        if argument == "--uses" and index + 1 < len(arguments):
            uses, index = Path(arguments[index + 1]), index + 2
        elif argument == "--fetch-rate" and index + 1 < len(arguments):
            rate, index = int(arguments[index + 1]), index + 2
        elif argument == "--dangling":
            check, index = True, index + 1
        elif argument == "--check-uses" and index + 1 < len(arguments):
            uses, check_uses, index = Path(arguments[index + 1]), True, index + 2
        elif stage is None and not argument.startswith("--"):
            stage, index = Path(arguments[index]), index + 1
        else:
            stage = None
            break
    if check_uses:
        try:
            read_uses(uses)
        except UsesError as error:
            print(f"ci_cache_order: {error}", file=sys.stderr)
            return 1
        return 0
    if stage is None or (not check and not rate):
        print(__doc__.split("Usage:")[1].split("USES is")[0].strip(), file=sys.stderr)
        return 2
    out = sys.stdout.buffer
    if check:
        for path in dangling(stage):
            out.write(path.encode() + b"\0")
        return 0
    try:
        jobs = read_uses(uses)
    except UsesError as error:
        print(f"ci_cache_order: {error}", file=sys.stderr)
        return 1
    for freed, files in plan(stage, jobs, rate):
        out.write(("\t".join([str(freed), *files]) + "\0").encode())
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
