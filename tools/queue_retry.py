#!/usr/bin/env python3
"""Re-enqueue a pull request that a merge-queue CI run ejected only because GitHub lost a runner."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass

from github_api import GitHubApi, GitHubApiError
from queue_ci import CHECKS, MACOS_JOB

BOT = "github-actions[bot]"
WORKFLOW_PATH = ".github/workflows/ci.yml"
QUEUE_BRANCH = re.compile(r"gh-readonly-queue/main/pr-([1-9][0-9]*)-[0-9a-f]{40}\Z")
SHA = re.compile(r"[0-9a-f]{40}\Z")
# Messages GitHub itself writes as the annotation of a job whose runner never finished it.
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
# Anything the job's own commands or limits produce. Workflow commands in PR code can print any
# message, so a runner-loss message only counts when none of these accompanies it.
JOB_OWN_FAILURES = tuple(
    re.compile(pattern)
    for pattern in (
        r"Process completed with exit code",
        r"has timed out after",
        r"exceeded the maximum execution time",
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
PULL_REF = "refs/queue-retry/pull"


class RetryError(Exception):
    """Invalid GitHub data or a run that this tool must not act on."""


@dataclass(frozen=True)
class FailedJob:
    job_id: int
    name: str
    lost_runner: bool


@dataclass(frozen=True)
class QueueRun:
    pull_number: int
    head_sha: str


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


def positive_id(value: object, description: str) -> int:
    if type(value) is not int or value <= 0:
        raise RetryError(f"invalid {description}")
    return value


def items(api: GitHubApi, route: str, key: str | None = None) -> Iterator[object]:
    for page in api.pages(route):
        batch = object_value(page, route).get(key) if key else page
        if not isinstance(batch, list):
            raise RetryError(f"invalid list response for {route}")
        yield from batch


def lost_runner(job: dict, messages: list[str]) -> bool:
    """A job lost its runner when GitHub says so and nothing the job itself ran failed."""
    steps = job.get("steps")
    if not isinstance(steps, list) or any(object_value(step, "step").get("conclusion") == "failure" for step in steps):
        return False
    if any(pattern.search(message) for message in messages for pattern in JOB_OWN_FAILURES):
        return False
    return any(pattern.search(message) for message in messages for pattern in INFRASTRUCTURE_FAILURES)


def decide(failed: list[FailedJob]) -> Decision:
    """Retry only when a job lost its runner and nothing else failed outside the queue's own gates."""
    queue_gates = CHECKS | {MACOS_JOB}
    real = sorted(job.name for job in failed if not job.lost_runner and job.name not in queue_gates)
    lost = sorted(job.name for job in failed if job.lost_runner)
    if real:
        return Decision(False, f"real failure in {', '.join(real)}")
    if not lost:
        return Decision(False, "no job lost its runner")
    return Decision(True, f"only lost runners: {', '.join(lost)}")


def failed_jobs(api: GitHubApi, run_id: int) -> list[FailedJob]:
    base = f"/repos/{api.repository}"
    failed = []
    for item in items(api, f"{base}/actions/runs/{run_id}/jobs?filter=latest&per_page=100", "jobs"):
        job = object_value(item, "job")
        if job.get("conclusion") not in UNSUCCESSFUL:
            continue
        job_id = positive_id(job.get("id"), "job ID")
        annotations = items(api, f"{base}/check-runs/{job_id}/annotations?per_page=100")
        messages = [text(object_value(entry, "annotation").get("message"), "annotation") for entry in annotations]
        failed.append(FailedJob(job_id, text(job.get("name"), "job name"), lost_runner(job, messages)))
    return failed


def queue_run(api: GitHubApi, run_id: int) -> QueueRun:
    """Describe a failed merge-queue CI run of this repository, or raise."""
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
    head = text(run.get("head_sha"), "run head SHA")
    if match is None or not SHA.fullmatch(head):
        raise RetryError("run is not a merge-queue group commit")
    return QueueRun(int(match.group(1)), head)


def git(*args: str, repo: str) -> str:
    done = subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True, check=False)
    if done.returncode:
        raise RetryError(f"git {args[0]} failed")
    return done.stdout.strip()


def tested_content_unchanged(repo: str, run_head: str, number: int, pr_head: str) -> bool:
    """Whether the PR head is exactly what the failed run tested.

    GitHub builds a group commit as a single-parent commit whose tree is the merge of the pull
    request head into its parent, so merging the current head into that parent again gives the
    same tree if and only if the content did not change since the group was built.
    """
    git("fetch", "--quiet", "--no-tags", "origin", run_head, f"+refs/pull/{number}/head:{PULL_REF}", repo=repo)
    if git("rev-parse", PULL_REF, repo=repo) != pr_head:
        raise RetryError("the pull request ref does not match the head GitHub reports")
    parents = git("rev-list", "--parents", "-n", "1", run_head, repo=repo).split()[1:]
    if len(parents) != 1:
        return False
    merged = subprocess.run(
        ["git", "-C", repo, "merge-tree", "--write-tree", parents[0], pr_head],
        capture_output=True,
        text=True,
        check=False,
    )
    if merged.returncode:
        return False
    return merged.stdout.split("\n", 1)[0] == git("rev-parse", f"{run_head}^{{tree}}", repo=repo)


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


def reenqueue(api: GitHubApi, repo: str, run_id: int, run: QueueRun, reason: str, dry_run: bool) -> str:
    base = f"/repos/{api.repository}"
    number = run.pull_number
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
    if not tested_content_unchanged(repo, run.head_sha, number, head):
        return f"PR #{number} stays ejected: its content changed since run {run_id} tested it"
    if dry_run:
        return f"would re-enqueue PR #{number} ({reason})"
    result = object_value(
        api.request("POST", "/graphql", {"query": ENQUEUE, "variables": {"pr": node, "head": head}}), "response"
    )
    if result.get("errors"):
        raise RetryError("GitHub refused to enqueue the pull request")
    body = (
        f"{marker(head)}\nThe merge-queue run [{run_id}](https://github.com/{api.repository}/actions/runs/{run_id}) "
        f"ejected this PR because {reason}. Re-enqueued once for {head[:12]}."
    )
    api.request("POST", f"{base}/issues/{number}/comments", {"body": body})
    return f"re-enqueued PR #{number} ({reason})"


def main(argv: list[str] | None = None, api: GitHubApi | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", type=int, required=True)
    parser.add_argument("--repo", default=".", help="checkout whose origin is this repository")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--print-pr", action="store_true", help="print pr=<number> for the run and stop")
    args = parser.parse_args(argv)
    try:
        client = api if api is not None else GitHubApi.from_env()
        run = queue_run(client, args.run_id)
        if args.print_pr:
            print(f"pr={run.pull_number}")
            return 0
        decision = decide(failed_jobs(client, args.run_id))
        message = (
            reenqueue(client, args.repo, args.run_id, run, decision.reason, args.dry_run)
            if decision.retry
            else f"PR #{run.pull_number} stays ejected: {decision.reason}"
        )
    except (GitHubApiError, RetryError) as error:
        print(f"queue retry failed: {error}", file=sys.stderr)
        return 1
    print(message)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
