#!/usr/bin/env python3
"""Price every unit of a Bazel disk cache in seconds of work its loss would cost.

An action result records when the action started and finished executing; that duration is what a cache
miss costs. The result's own entry is priced at that duration, and each output blob (declared outputs,
standard streams, and every file under an output tree) at its share of the durations of the results that
need it. A blob no result needs is priced at zero.

Usage: ci_cache_cost.py DISK_CACHE
Prints one NUL-terminated `<seconds>\\t<path relative to the disk cache's parent>` record per unit."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path
import re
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


class CostError(Exception):
    """Bytes that are not the protobuf message they must be."""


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
    return (value for field, value in fields(data) if field == number)


def digest_hash(data: bytes) -> str | None:
    for value in message(data, DIGEST_HASH):
        text = value.decode("ascii", "replace")
        return text if HASH.match(text) else None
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


class Cache:
    def __init__(self, disk: Path):
        self.disk = disk

    def blob(self, hash_: str) -> bytes | None:
        for path in self.disk.glob(f"**/cas/{hash_[:2]}/{hash_}"):
            return path.read_bytes()
        return None

    def references(self, result: bytes) -> set[str]:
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
                tree = self.blob(found)
                if tree is not None:
                    needed.update(tree_files(tree))
        return needed


def price(disk: Path) -> list[tuple[float, str]]:
    cache = Cache(disk)
    units: list[tuple[float, str]] = []
    blob_seconds: dict[str, float] = defaultdict(float)
    for path in sorted(disk.glob("**/ac/??/*")):
        if not path.is_file():
            continue
        try:
            result = path.read_bytes()
            seconds = execution_seconds(result)
            needed = cache.references(result)
        except CostError:
            # Bazel cannot use an entry that is not a result, so losing it costs nothing.
            seconds, needed = 0.0, set()
        units.append((seconds, f"{disk.name}/{path.relative_to(disk)}"))
        for hash_ in needed:
            blob_seconds[hash_] += seconds / len(needed)
    for path in sorted(disk.glob("**/cas/??/*")):
        if path.is_file():
            units.append((blob_seconds.get(path.name, 0.0), f"{disk.name}/{path.relative_to(disk)}"))
    return units


def main(arguments: list[str]) -> int:
    if len(arguments) != 1:
        print("usage: ci_cache_cost.py DISK_CACHE", file=sys.stderr)
        return 2
    disk = Path(arguments[0])
    if not disk.is_dir():
        return 0
    out = sys.stdout.buffer
    for seconds, path in price(disk):
        out.write(f"{seconds:.6f}\t{path}\0".encode())
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
