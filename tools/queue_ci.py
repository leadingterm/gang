#!/usr/bin/env python3
"""Select full merge-queue CI evidence for an exact landed commit."""

import argparse
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
import re
import sys
import time
from pathlib import Path

from github_api import GitHubApi, GitHubApiError

SHA = re.compile(r"[0-9a-f]{40}\Z")
CHECKS = frozenset(("release-validation", "lint", "cross", "linux-x86_64", "linux-arm64", "e2e-gate-1", "e2e-gate-2"))
LINUX = ("gang-x86_64-unknown-linux-musl", "gang-aarch64-unknown-linux-musl")
DARWIN = "gang-aarch64-apple-darwin"
MACOS_RELEASE_JOB = "macos-release"
RELEASE_ASSETS = {
    LINUX[0]: "linux-x86_64-bundle",
    LINUX[1]: "linux-arm64-bundle",
    DARWIN: MACOS_RELEASE_JOB,
    "gang-upgrade-fixture": "linux-x86_64-bundle",
}
MACOS_WAIT_SECONDS = 70 * 60
MACOS_POLL_SECONDS = 30
X86_WORKING = tuple(f"bazel-working-set-x86-{n}" for n in (1, 2, 3, 4, "lint"))
ARM_WORKING = tuple(f"bazel-working-set-arm64-{name}" for name in ("checks", "cross"))
X86_OPT = "bazel-working-set-x86-bundle"
ARM_OPT = "bazel-working-set-arm64-bundle"
WORKING = X86_WORKING + ARM_WORKING + (X86_OPT, ARM_OPT)


class ReleaseQualificationError(ValueError):
    def __init__(self, run_id: int, job: str, reason: str):
        self.run_id = run_id
        self.job = job
        super().__init__(f"CI run {run_id} job {job}: {reason}")


@dataclass(frozen=True)
class ReleaseRun:
    run_id: int
    tree_sha: str
    artifact_ids: tuple[int, ...]


@dataclass(frozen=True)
class CacheRun:
    run_id: int
    tree_sha: str
    x86_working_set_artifact_ids: tuple[int, ...]
    arm_working_set_artifact_ids: tuple[int, ...]
    x86_opt_working_set_artifact_id: int
    arm_opt_working_set_artifact_id: int


def mapping(value: object) -> dict:
    if not isinstance(value, dict):
        raise ValueError("expected API object")
    return value


def string(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("expected API string")
    return value


def positive_id(value: object) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError("expected positive API ID")
    return value


def page_items(api: GitHubApi, route: str, key: str) -> list:
    result = []
    for page in api.pages(route):
        items = mapping(page).get(key)
        if not isinstance(items, list):
            raise ValueError(f"invalid {key} page")
        result.extend(items)
    return result


def unsuccessful_checks(jobs: list) -> tuple[str, ...]:
    relevant = {name: [] for name in sorted(CHECKS)}
    for item in jobs:
        job = mapping(item)
        name = string(job.get("name"))
        if name in relevant:
            status = string(job.get("status"))
            conclusion = job.get("conclusion")
            if conclusion is not None:
                string(conclusion)
            relevant[name].append((status, conclusion))
    return tuple(name for name, values in relevant.items() if values != [("completed", "success")])


def wait_for_macos(api: GitHubApi, route: str, run_id: int, jobs: list) -> None:
    deadline = time.monotonic() + MACOS_WAIT_SECONDS
    while True:
        matches = [job for job in map(mapping, jobs) if job.get("name") == MACOS_RELEASE_JOB]
        if len(matches) != 1:
            raise ReleaseQualificationError(run_id, MACOS_RELEASE_JOB, "expected exactly one job")
        job = matches[0]
        status, conclusion = job.get("status"), job.get("conclusion")
        if status == "completed" and conclusion == "success":
            if failed := unsuccessful_checks(jobs):
                raise ReleaseQualificationError(run_id, failed[0], "required checks changed while waiting for macos-release")
            return
        if status not in ("queued", "in_progress", "waiting", "requested", "pending") or conclusion is not None:
            raise ReleaseQualificationError(run_id, MACOS_RELEASE_JOB, f"did not succeed (status={status!r}, conclusion={conclusion!r})")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ReleaseQualificationError(run_id, MACOS_RELEASE_JOB, "timed out waiting for success")
        time.sleep(min(MACOS_POLL_SECONDS, remaining))
        if time.monotonic() >= deadline:
            raise ReleaseQualificationError(run_id, MACOS_RELEASE_JOB, "timed out waiting for success")
        jobs = page_items(api, route, "jobs")


def qualified_candidates(api: GitHubApi, sha: str) -> Iterator[tuple[int, str, str, list]]:
    if not SHA.fullmatch(sha):
        raise ValueError("SHA must be 40 lowercase hexadecimal characters")
    base = f"/repos/{api.repository}"
    comparison = mapping(api.request("GET", f"{base}/compare/{sha}...main"))
    if string(comparison.get("status")) not in ("identical", "ahead"):
        raise ValueError("commit is not an ancestor of main")
    commit = mapping(api.request("GET", f"{base}/commits/{sha}"))
    if string(commit.get("sha")) != sha:
        raise ValueError("commit SHA mismatch")
    tree = string(mapping(mapping(commit.get("commit")).get("tree")).get("sha"))
    if not SHA.fullmatch(tree):
        raise ValueError("invalid commit tree SHA")
    runs = page_items(api, f"{base}/actions/workflows/ci.yml/runs?head_sha={sha}&event=merge_group&per_page=100", "workflow_runs")
    candidates = []
    for item in runs:
        run = mapping(item)
        run_id = positive_id(run.get("id"))
        created = string(run.get("created_at"))
        event = string(run.get("event"))
        status = string(run.get("status"))
        if "conclusion" not in run:
            raise ValueError("missing run conclusion")
        if run["conclusion"] is not None:
            string(run["conclusion"])
        head = string(run.get("head_sha"))
        branch = string(run.get("head_branch"))
        path = string(run.get("path"))
        repo = string(mapping(run.get("repository")).get("full_name"))
        head_repo = string(mapping(run.get("head_repository")).get("full_name"))
        head_commit = mapping(run.get("head_commit"))
        commit_id = string(head_commit.get("id"))
        tree_id = string(head_commit.get("tree_id"))
        if (status in ("in_progress", "completed") and event == "merge_group"
                and head == sha and branch.startswith("gh-readonly-queue/main/")
                and path == ".github/workflows/ci.yml" and repo == api.repository
                and head_repo == api.repository and commit_id == sha and tree_id == tree):
            candidates.append((created, run_id))
    for _, run_id in sorted(candidates, reverse=True):
        route = f"{base}/actions/runs/{run_id}/jobs?filter=latest&per_page=100"
        jobs = page_items(api, route, "jobs")
        if not unsuccessful_checks(jobs):
            yield run_id, tree, route, jobs


def artifact_ids(api: GitHubApi, run_id: int, names: Iterable[str]) -> dict[str, list[int]]:
    artifacts = page_items(api, f"/repos/{api.repository}/actions/runs/{run_id}/artifacts?per_page=100", "artifacts")
    found: dict[str, list[int]] = {name: [] for name in names}
    for item in artifacts:
        artifact = mapping(item)
        name = string(artifact.get("name"))
        artifact_id = positive_id(artifact.get("id"))
        expired = artifact.get("expired")
        if type(expired) is not bool:
            raise ValueError("invalid artifact expiration")
        if name in found and not expired:
            found[name].append(artifact_id)
    return found


def select_release_run(api: GitHubApi, sha: str) -> ReleaseRun:
    candidate = next(qualified_candidates(api, sha), None)
    if candidate is None:
        raise ValueError("no qualified merge-queue CI run for commit")
    run_id, tree, route, jobs = candidate
    wait_for_macos(api, route, run_id, jobs)
    found = artifact_ids(api, run_id, RELEASE_ASSETS)
    for name, job in RELEASE_ASSETS.items():
        if len(found[name]) != 1:
            raise ReleaseQualificationError(run_id, job, f"expected exactly one unexpired {name} artifact")
    ids = tuple(found[name][0] for name in RELEASE_ASSETS)
    if len(ids) != len(set(ids)):
        raise ValueError(f"CI run {run_id} has duplicate release artifact IDs")
    return ReleaseRun(run_id, tree, ids)


def select_cache_run(api: GitHubApi, sha: str) -> CacheRun:
    required = LINUX + WORKING
    for run_id, tree, _, _ in qualified_candidates(api, sha):
        found = artifact_ids(api, run_id, required + (DARWIN,))
        if any(len(found[name]) != 1 for name in required) or len(found[DARWIN]) > 1:
            continue
        ids = [found[name][0] for name in required] + found[DARWIN]
        if len(ids) != len(set(ids)):
            continue
        return CacheRun(
            run_id, tree, tuple(found[name][0] for name in X86_WORKING),
            tuple(found[name][0] for name in ARM_WORKING), found[X86_OPT][0], found[ARM_OPT][0],
        )
    raise ValueError("no qualified merge-queue CI run for commit")


def main(argv: list[str] | None = None, api: GitHubApi | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    release = modes.add_parser("release")
    cache = modes.add_parser("cache")
    for mode in (release, cache):
        mode.add_argument("--sha", required=True)
        mode.add_argument("--github-output", required=True)
    args = parser.parse_args(argv)
    try:
        client = api if api is not None else GitHubApi.from_env()
        if args.mode == "release":
            result = select_release_run(client, args.sha)
            artifacts = {"release-artifact-ids": result.artifact_ids}
        else:
            result = select_cache_run(client, args.sha)
            artifacts = {
                "x86-working-set-artifact-ids": result.x86_working_set_artifact_ids,
                "arm-working-set-artifact-ids": result.arm_working_set_artifact_ids,
                "x86-opt-working-set-artifact-id": (result.x86_opt_working_set_artifact_id,),
                "arm-opt-working-set-artifact-id": (result.arm_opt_working_set_artifact_id,),
            }
        with Path(args.github_output).open("a", encoding="utf-8") as output:
            output.write(f"run-id={result.run_id}\ntree-sha={result.tree_sha}\n")
            for name, ids in artifacts.items():
                output.write(f"{name}=" + ",".join(map(str, ids)) + "\n")
    except (GitHubApiError, ValueError, OSError) as error:
        print(f"queue CI selection failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
