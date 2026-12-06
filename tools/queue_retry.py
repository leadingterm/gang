#!/usr/bin/env python3
"""Re-enqueue a pull request that a merge-queue CI run ejected only because GitHub lost a runner."""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass
from collections.abc import Iterator

from github_api import GitHubApi, GitHubApiError
from queue_ci import CHECKS, MACOS_JOB

BOT = "github-actions[bot]"
WORKFLOW_PATH = ".github/workflows/ci.yml"
QUEUE_BRANCH = re.compile(r"gh-readonly-queue/main/pr-([1-9][0-9]*)-[0-9a-f]{40}\Z")
SHA = re.compile(r"[0-9a-f]{40}\Z")
# Messages GitHub itself writes as the failure annotation of a job whose runner never finished it.
# A test, a build, a timeout or a download error never produces one of these.
INFRASTRUCTURE_FAILURES = tuple(
    re.compile(pattern)
    for pattern in (
        r"lost communication with the server",
        r"The runner has received a shutdown signal",
        r"The hosted runner encountered an error while running your job",
        r"Received request to deprovision",
        r"The job was not acquired by Runner of type hosted even after multiple attempts",
    )
)
# A lost runner ends its job as a failure or a cancellation; skipped jobs are consequences, not causes.
UNSUCCESSFUL = frozenset(("failure", "cancelled", "timed_out"))
# expectedHeadOid makes GitHub refuse the enqueue if the branch moved since this tool read it.
ENQUEUE = (
    "mutation($pr: ID!, $head: GitObjectID!) { enqueuePullRequest(input: {pullRequestId: $pr, expectedHeadOid: $head}) "
    "{ mergeQueueEntry { id } } }"
)
IS_QUEUED = "query($pr: ID!) { node(id: $pr) { ... on PullRequest { isInMergeQueue } } }"


class RetryError(Exception):
    """Invalid GitHub data or a run that this tool must not act on."""


@dataclass(frozen=True)
class Decision:
    retry: bool
    reason: str


def object_value(value: object, description: str) -> dict:
    if not isinstance(value, dict):
        raise RetryError(f"invalid {description}: expected object")
    return value


def text(value: object, description: str) -> str:
    if not isinstance(value, str):
        raise RetryError(f"invalid {description}: expected string")
    return value


def items(api: GitHubApi, route: str, key: str | None = None) -> Iterator[object]:
    for page in api.pages(route):
        batch = object_value(page, route).get(key) if key else page
        if not isinstance(batch, list):
            raise RetryError(f"invalid list response for {route}")
        yield from batch


def is_infrastructure(messages: list[str]) -> bool:
    return any(pattern.search(message) for message in messages for pattern in INFRASTRUCTURE_FAILURES)


def decide(failed: dict[str, bool]) -> Decision:
    """Retry only when a job lost its runner and nothing else failed outside the queue's own gates.

    `failed` maps each failed job name to whether its annotations show a lost runner.
    """
    queue_gates = CHECKS | {MACOS_JOB}
    real = sorted(name for name, infrastructure in failed.items() if not infrastructure and name not in queue_gates)
    lost = sorted(name for name, infrastructure in failed.items() if infrastructure)
    if real:
        return Decision(False, f"real failure in {', '.join(real)}")
    if not lost:
        return Decision(False, "no job lost its runner")
    return Decision(True, f"only lost runners: {', '.join(lost)}")


def failed_jobs(api: GitHubApi, run_id: int) -> dict[str, bool]:
    base = f"/repos/{api.repository}"
    failed: dict[str, bool] = {}
    for item in items(api, f"{base}/actions/runs/{run_id}/jobs?filter=latest&per_page=100", "jobs"):
        job = object_value(item, "job")
        if job.get("conclusion") not in UNSUCCESSFUL:
            continue
        name = text(job.get("name"), "job name")
        job_id = job.get("id")
        if type(job_id) is not int or job_id <= 0:
            raise RetryError("invalid job ID")
        annotations = items(api, f"{base}/check-runs/{job_id}/annotations?per_page=100")
        messages = [text(object_value(entry, "annotation").get("message"), "annotation") for entry in annotations]
        failed[name] = is_infrastructure(messages)
    return failed


def queued_run(api: GitHubApi, run_id: int) -> int:
    """Return the PR number of a failed merge-queue CI run of this repository, or raise."""
    run = object_value(api.request("GET", f"/repos/{api.repository}/actions/runs/{run_id}"), "run")
    repository = object_value(run.get("repository"), "run repository")
    if (
        run.get("event") != "merge_group"
        or run.get("conclusion") != "failure"
        or run.get("status") != "completed"
        or run.get("path") != WORKFLOW_PATH
        or repository.get("full_name") != api.repository
    ):
        raise RetryError("not a failed merge-queue run of this repository's CI workflow")
    match = QUEUE_BRANCH.fullmatch(text(run.get("head_branch"), "run branch"))
    if match is None:
        raise RetryError("run branch is not a merge-queue branch")
    return int(match.group(1))


def marker(head: str) -> str:
    return f"<!-- queue-retry:{head} -->"


def already_retried(api: GitHubApi, number: int, head: str) -> bool:
    comments = items(api, f"/repos/{api.repository}/issues/{number}/comments?per_page=100")
    for entry in comments:
        comment = object_value(entry, "comment")
        author = object_value(comment.get("user"), "comment author")
        if author.get("login") == BOT and marker(head) in text(comment.get("body"), "comment body"):
            return True
    return False


def reenqueue(api: GitHubApi, run_id: int, number: int, reason: str, dry_run: bool) -> str:
    base = f"/repos/{api.repository}"
    pr = object_value(api.request("GET", f"{base}/pulls/{number}"), "pull request")
    head = text(object_value(pr.get("head"), "PR head").get("sha"), "PR head SHA")
    node = text(pr.get("node_id"), "PR node ID")
    if not SHA.fullmatch(head):
        raise RetryError("invalid PR head SHA")
    if pr.get("state") != "open" or pr.get("merged") is not False:
        return f"PR #{number} is no longer open"
    queued = object_value(api.request("POST", "/graphql", {"query": IS_QUEUED, "variables": {"pr": node}}), "response")
    if object_value(object_value(queued.get("data"), "data").get("node"), "node").get("isInMergeQueue") is not False:
        return f"PR #{number} is already in the merge queue"
    if already_retried(api, number, head):
        return f"PR #{number} was already re-enqueued once for {head[:12]}"
    if dry_run:
        return f"would re-enqueue PR #{number} ({reason})"
    body = (
        f"{marker(head)}\nThe merge-queue run [{run_id}](https://github.com/{api.repository}/actions/runs/{run_id}) "
        f"ejected this PR because {reason}, with no test or build failure. Re-enqueuing it once for {head[:12]}."
    )
    api.request("POST", f"{base}/issues/{number}/comments", {"body": body})
    result = object_value(api.request("POST", "/graphql", {"query": ENQUEUE, "variables": {"pr": node, "head": head}}), "response")
    if result.get("errors"):
        raise RetryError("GitHub refused to enqueue the pull request")
    return f"re-enqueued PR #{number} ({reason})"


def main(argv: list[str] | None = None, api: GitHubApi | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", type=int, required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    try:
        client = api if api is not None else GitHubApi.from_env()
        number = queued_run(client, args.run_id)
        decision = decide(failed_jobs(client, args.run_id))
        message = (
            reenqueue(client, args.run_id, number, decision.reason, args.dry_run)
            if decision.retry
            else f"PR #{number} stays ejected: {decision.reason}"
        )
    except (GitHubApiError, RetryError) as error:
        print(f"queue retry failed: {error}", file=sys.stderr)
        return 1
    print(message)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
