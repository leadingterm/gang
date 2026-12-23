#!/usr/bin/env python3
"""Select every visible lint test and every visible test affected by the diff for PR preflight.

A changed file that no rule in the Bazel graph lists, or that the graph cannot place, selects every test.
The manifest also says whether the e2e scenarios and the VFS VM test run, each of which the merge queue runs: they
do when a changed file reaches the target they run on, and the manifest states why they do or do not."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import sys


LABEL = re.compile(r"^//[A-Za-z0-9_./+~-]*:[A-Za-z0-9_./+~=-]+$")
PATH = re.compile(r"^[A-Za-z0-9_./+~-]+$")
LINT = re.compile(r"_(?:clippy|rustfmt)_test$")
VISIBLE_TESTS = (
    'let roots = //... except attr("tags", "(^|, |\\[)manual(, |\\]$)", //...) '
    'in tests($roots)'
)
# The e2e scenarios run on this target's output, so a change that reaches it can fail them.
E2E_BUNDLE = "//crates/gang-e2e:bundle"
# The lazy VFS test in the privileged VM is this target: its dependencies are the files that can fail it.
VFS_VM_TEST = "//e2e:vfs_linux_vm"
# OpenTofu contracts need only the OpenTofu toolchain, which has its own seed, not the gang binary.
OPENTOFU_TESTS = 'attr("tags", "(^|, |\\[)opentofu(, |\\]$)", //...)'


def query(expression: str) -> set[str]:
    result = subprocess.run(
        [os.environ.get("BAZEL", "bazel"), "query", "--output=label", expression],
        check=True, stdout=subprocess.PIPE, text=True,
    )
    labels = set(result.stdout.splitlines())
    if any(not LABEL.fullmatch(label) for label in labels):
        raise ValueError("Bazel returned an unsupported label")
    return labels


def ordinary_doc(path: str) -> bool:
    if path in {"README.md", "CHANGELOG.md", "LICENSE"}:
        return True
    if "/" not in path and path.startswith("LICENSE-"):
        return True
    if path in {"docs/API.md", "docs/PLAN.md"}:
        return False
    return path.startswith(("docs/", "notes/", "changes/")) and path.endswith(".md")


def graph_input(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    return (
        path in {"ui/package.json", "ui/pnpm-lock.yaml"}
        or name in {"BUILD", "BUILD.bazel", "WORKSPACE", "WORKSPACE.bazel", "MODULE.bazel", "MODULE.bazel.lock", "Cargo.toml", "Cargo.lock", "Cargo.Bazel.lock", "flake.nix", "flake.lock", ".bazelrc", ".bazelversion", "rust-toolchain", "rust-toolchain.toml"}
        or name.endswith((".bzl", ".bazelrc"))
        or "toolchain" in name.lower()
        or name.startswith("Cargo.")
    )


def select(base: str, head: str) -> dict[str, list[str] | bool | str]:
    if base.startswith("-") or head.startswith("-"):
        raise ValueError("Git refs must not start with '-'")
    diff = subprocess.run(
        ["git", "diff", "--no-renames", "--name-only", "-z", base, head, "--"],
        check=True, stdout=subprocess.PIPE,
    ).stdout
    paths = [os.fsdecode(path) for path in diff.split(b"\0") if path]
    visible = query(VISIBLE_TESTS)
    lint = sorted(label for label in visible if LINT.search(label))
    tests = {label for label in visible if not LINT.search(label)}
    opentofu = query(OPENTOFU_TESTS)

    def manifest(
        selected: set[str], build_binary: bool, e2e: tuple[bool, str], vfs_vm: tuple[bool, str],
    ) -> dict[str, list[str] | bool | str]:
        return {
            "lint": lint, "tests": sorted(selected), "build_binary": build_binary,
            "e2e": e2e[0], "e2e_reason": e2e[1], "vfs_vm": vfs_vm[0], "vfs_vm_reason": vfs_vm[1],
        }

    def all_tests() -> dict[str, list[str] | bool | str]:
        unattributed = (True, "the change cannot be attributed to a part of the graph")
        return manifest(tests, True, unattributed, unattributed)

    def gate(target: str, affected: set[str]) -> tuple[bool, str]:
        reaches = target in affected
        return reaches, f"a changed file reaches {target}" if reaches else f"no changed file reaches {target}"

    seeds: list[str] = []
    sources: dict[str, str] | None = None
    for path in paths:
        # Even documentation deletions and unsafe paths must not hide graph changes.
        if not PATH.fullmatch(path) or not Path(path).is_file() or graph_input(path):
            return all_tests()
        if ordinary_doc(path):
            continue
        if sources is None:
            sources = {}
            for label in query('kind("source file", //...:*)'):
                package, target = label[2:].split(":", 1)
                filename = f"{package}/{target}" if package else target
                sources[filename] = label
        label = sources.get(path)
        if label is None:
            return all_tests()
        seeds.append(label)
    if not seeds:
        return manifest(
            set(), False,
            (False, "documentation only: no changed file reaches the e2e harness"),
            (False, "documentation only: no changed file reaches the VFS VM test"),
        )
    seed_set = " ".join(sorted(set(seeds)))
    # A seed that no rule in the graph lists is consumed outside it: by a repository rule or a module
    # extension, like modules.lock.json or a patch series. Its tests are unknowable here, so run them all.
    unconsumed = query(f"let seeds = set({seed_set}) in $seeds except deps(rdeps(//..., $seeds, 1) except $seeds, 1)")
    if unconsumed:
        return all_tests()
    affected = query(f"rdeps(//..., set({seed_set}))")
    selected = tests & affected
    return manifest(
        selected, bool(selected - opentofu) or "//:gang" in affected,
        gate(E2E_BUNDLE, affected), gate(VFS_VM_TEST, affected),
    )


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        print("usage: ci_pr_targets.py BASE HEAD", file=sys.stderr)
        return 2
    try:
        manifest = select(args[0], args[1])
    except (OSError, subprocess.CalledProcessError, ValueError) as error:
        print(f"ci_pr_targets: {error}", file=sys.stderr)
        return 1
    print(json.dumps(manifest, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
