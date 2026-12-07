import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import queue_runner_loss
from github_api import GitHubApiError

LOST = "The hosted runner: GitHub Actions 1000123 lost communication with the server. Anything in your workflow that terminates the runner process can cause this error."
SHUTDOWN = "The runner has received a shutdown signal. This can happen when the runner service is stopped, or a manually started runner is canceled."
EXIT_ONE = "Process completed with exit code 1."
HEAD = "c" * 40
GROUP = "d" * 40
RUN = 7
BRANCH = "gh-readonly-queue/main/pr-42-" + "a" * 40


def job(job_id, name, conclusion="failure", step_conclusion="success"):
    return {"id": job_id, "name": name, "conclusion": conclusion, "steps": [{"name": "Test", "conclusion": step_conclusion}]}


def unchanged(value):
    return patch.object(queue_runner_loss, "tested_content_unchanged", return_value=value)


class FakeApi:
    repository = "org/repo"

    def __init__(self):
        self.run = {
            "event": "merge_group", "conclusion": "failure", "status": "completed",
            "path": ".github/workflows/ci.yml", "repository": {"full_name": "org/repo"},
            "head_branch": BRANCH, "head_sha": GROUP,
        }
        self.jobs = [
            job(1, "linux-x86_64-shards (3)", "cancelled"),
            job(2, "release-validation", step_conclusion="failure"),
            job(3, "linux-x86_64", step_conclusion="failure"),
            job(4, "lint-checks", "success"),
        ]
        self.annotations = {
            1: [{"message": LOST}],
            2: [{"message": EXIT_ONE}],
            3: [{"message": EXIT_ONE}],
        }
        self.pr = {"state": "open", "merged": False, "node_id": "PR_node", "head": {"sha": HEAD}}
        self.queued = False
        self.comments = []
        self.writes = []
        self.comment_fails = False

    def request(self, method, route, payload=None):
        if method == "GET" and route == "/repos/org/repo/actions/runs/7":
            return self.run
        if method == "GET" and route == "/repos/org/repo/pulls/42":
            return self.pr
        if method == "POST" and route == "/graphql":
            if "isInMergeQueue" in payload["query"]:
                return {"data": {"node": {"isInMergeQueue": self.queued}}}
            raise AssertionError(payload)
        if method == "POST" and route == "/repos/org/repo/issues/42/comments":
            if self.comment_fails:
                raise GitHubApiError("down", status=502)
            self.writes.append(("comment", payload["body"]))
            return {}
        raise AssertionError((method, route))

    def pages(self, route):
        if "/actions/runs/7/jobs" in route:
            middle = len(self.jobs) // 2
            yield {"jobs": self.jobs[:middle]}
            yield {"jobs": self.jobs[middle:]}
        elif "/check-runs/" in route:
            yield self.annotations.get(int(route.split("/check-runs/")[1].split("/")[0]), [])
        elif route.startswith("/repos/org/repo/issues/42/comments"):
            yield self.comments
        else:
            raise AssertionError(route)

    def kinds(self):
        return [kind for kind, _ in self.writes]


class QueueRunnerLossTest(unittest.TestCase):
    def setUp(self):
        self.api = FakeApi()

    def run_tool(self, *extra, same_content=True):
        with unchanged(same_content):
            return queue_runner_loss.main(["--run-id", str(RUN), *extra], api=self.api)

    def test_lost_runner_with_only_queue_gates_failing_is_reported_once(self):
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.kinds(), ["comment"])
        body = self.api.writes[0][1]
        self.assertIn(f"<!-- queue-runner-loss:{HEAD} -->", body)
        self.assertIn("gh pr merge 42 --repo org/repo --auto", body)

    def test_a_head_whose_content_changed_since_the_run_is_never_reported(self):
        self.assertEqual(self.run_tool(same_content=False), 0)
        self.assertEqual(self.api.writes, [])

    def test_a_real_failure_next_to_a_lost_runner_stays_ejected(self):
        self.api.jobs.append(job(6, "linux-arm64-checks", step_conclusion="failure"))
        self.api.annotations[6] = [{"message": EXIT_ONE}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_a_job_that_prints_a_runner_loss_message_itself_is_a_real_failure(self):
        # PR code can emit `::error::<any text>`, which becomes an annotation GitHub did not write.
        self.api.jobs[0] = job(1, "linux-x86_64-shards (3)", "failure", step_conclusion="failure")
        self.api.annotations[1] = [{"message": LOST}, {"message": EXIT_ONE}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_a_forged_loss_next_to_an_exit_annotation_on_a_job_whose_steps_all_passed_stays_ejected(self):
        # `::error::` in PR code can write both messages while every step still reports success.
        self.api.jobs[0] = job(1, "linux-x86_64-shards (3)", "failure")
        self.api.annotations[1] = [{"message": LOST}, {"message": EXIT_ONE}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_the_comment_repeats_nothing_from_the_run_and_hedges(self):
        self.api.jobs[0] = job(1, "**click** [here](https://evil.example) (3)", "cancelled")
        self.assertEqual(self.run_tool(), 0)
        body = self.api.writes[0][1]
        self.assertNotIn("evil.example", body)
        self.assertNotIn("click", body)
        self.assertIn("out-of-memory", body)

    def test_a_failed_step_alone_makes_a_job_real_even_without_an_exit_annotation(self):
        self.api.jobs[0] = job(1, "linux-x86_64-shards (3)", "failure", step_conclusion="failure")
        self.api.annotations[1] = [{"message": LOST}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_timeouts_and_download_errors_are_not_lost_runners(self):
        for message in (
            "The action 'Test' has timed out after 55 minutes.",
            "Unable to download artifact(s): Failed to ListArtifacts: Unable to make request: ETIMEDOUT",
            "The job has exceeded the maximum execution time of 60m0s",
        ):
            with self.subTest(message=message):
                self.api.annotations[1] = [{"message": message}]
                self.assertEqual(self.run_tool(), 0)
                self.assertEqual(self.api.writes, [])

    def test_every_known_runner_loss_message_counts(self):
        for message in (
            LOST,
            SHUTDOWN,
            "The hosted runner encountered an error while running your job. (Error Type: Disconnect).",
            "Received request to deprovision: The request was cancelled by the remote provider.",
            "The job was not acquired by Runner of type hosted even after multiple attempts",
        ):
            with self.subTest(message=message):
                self.api = FakeApi()
                self.api.annotations[1] = [{"message": message}]
                self.assertEqual(self.run_tool(), 0)
                self.assertEqual(self.api.kinds(), ["comment"])

    def test_a_cancelled_job_counts_only_with_a_runner_loss_message(self):
        self.api.annotations[1] = [{"message": "The job has exceeded the maximum execution time of 60m0s"}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_jobs_with_the_same_display_name_are_judged_separately(self):
        self.api.jobs.append(job(6, "linux-x86_64-shards (3)", step_conclusion="failure"))
        self.api.annotations[6] = [{"message": EXIT_ONE}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_gates_alone_without_a_lost_runner_stay_ejected(self):
        self.api.jobs = [item for item in self.api.jobs if item["id"] != 1]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_macos_is_judged_like_any_job_because_the_queue_requires_it(self):
        self.api.jobs.append(job(5, "macos", step_conclusion="failure"))
        self.api.annotations[5] = [{"message": EXIT_ONE}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])
        self.api = FakeApi()
        self.api.jobs.append(job(5, "macos", "cancelled"))
        self.api.annotations[5] = [{"message": SHUTDOWN}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.kinds(), ["comment"])

    def test_second_ejection_of_the_same_head_is_not_reported_again(self):
        self.api.comments = [{"user": {"login": "github-actions[bot]"}, "body": f"x {queue_runner_loss.marker(HEAD)} y"}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_a_marker_from_someone_else_does_not_count(self):
        self.api.comments = [{"user": {"login": "mallory"}, "body": queue_runner_loss.marker(HEAD)}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.kinds(), ["comment"])

    def test_a_new_head_gets_its_own_report(self):
        self.api.comments = [{"user": {"login": "github-actions[bot]"}, "body": queue_runner_loss.marker("e" * 40)}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.kinds(), ["comment"])

    def test_closed_merged_or_queued_pull_requests_are_left_alone(self):
        for change in ({"state": "closed"}, {"merged": True}):
            with self.subTest(change=change):
                self.api = FakeApi()
                self.api.pr.update(change)
                self.assertEqual(self.run_tool(), 0)
                self.assertEqual(self.api.writes, [])
        self.api = FakeApi()
        self.api.queued = True
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_dry_run_writes_nothing(self):
        self.assertEqual(self.run_tool("--dry-run"), 0)
        self.assertEqual(self.api.writes, [])

    def test_print_pr_names_the_pull_request_without_classifying(self):
        self.api.jobs = None
        with unchanged(True), patch("builtins.print") as printed:
            self.assertEqual(queue_runner_loss.main(["--run-id", str(RUN), "--print-pr"], api=self.api), 0)
        printed.assert_called_once_with("pr=42")

    def test_runs_that_are_not_failed_queue_runs_of_ci_are_refused(self):
        for change in (
            {"event": "pull_request"},
            {"conclusion": "success"},
            {"conclusion": "cancelled"},
            {"status": "in_progress"},
            {"path": ".github/workflows/pr.yml"},
            {"repository": {"full_name": "org/other"}},
            {"head_branch": "feature/pr-42"},
            {"head_branch": "gh-readonly-queue/main/pr-42-short"},
            {"head_branch": "gh-readonly-queue/other/pr-42-" + "a" * 40},
            {"head_sha": "short"},
        ):
            with self.subTest(change=change):
                self.api = FakeApi()
                self.api.run.update(change)
                self.assertEqual(self.run_tool(), 1)
                self.assertEqual(self.api.writes, [])

    def test_a_failed_comment_fails_the_tool(self):
        self.api.comment_fails = True
        self.assertEqual(self.run_tool(), 1)
        self.assertEqual(self.api.writes, [])

    def test_api_failures_fail_the_tool(self):
        def broken(method, route, payload=None):
            raise GitHubApiError("down", status=502)

        self.api.request = broken
        self.assertEqual(self.run_tool(), 1)

    def test_malformed_job_data_fails_the_tool(self):
        self.api.jobs[0]["id"] = "1"
        self.assertEqual(self.run_tool(), 1)


class DecideTest(unittest.TestCase):
    def test_pure_decision_table(self):
        def failed(name, lost=False):
            return queue_runner_loss.FailedJob(1, name, lost)

        gates = [failed("release-validation"), failed("lint"), failed("e2e-gate-2")]
        self.assertTrue(queue_runner_loss.decide([*gates, failed("shards", True)]).runner_lost)
        self.assertFalse(queue_runner_loss.decide([*gates, failed("shards")]).runner_lost)
        self.assertFalse(queue_runner_loss.decide([*gates, failed("shards", True), failed("bundle")]).runner_lost)
        self.assertFalse(queue_runner_loss.decide(gates).runner_lost)
        self.assertFalse(queue_runner_loss.decide([]).runner_lost)
        self.assertTrue(queue_runner_loss.decide([failed("release-validation", True)]).runner_lost)


def run_git(repo, *args, env=None):
    done = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=True, env=env)
    return done.stdout.strip()


class TestedContentTest(unittest.TestCase):
    """The proof that a head is what the failed group commit tested, against real git objects."""

    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        root = Path(self.scratch.name)
        self.origin = root / "origin.git"
        self.repo = root / "clone"
        subprocess.run(["git", "init", "-q", "--bare", str(self.origin)], check=True)
        subprocess.run(["git", "init", "-q", str(self.repo)], check=True)
        for key, value in (("user.name", "t"), ("user.email", "t@example.com"), ("commit.gpgsign", "false")):
            run_git(self.repo, "config", key, value)
        run_git(self.repo, "remote", "add", "origin", str(self.origin))
        (self.repo / "base.txt").write_text("base\n")
        run_git(self.repo, "add", "base.txt")
        run_git(self.repo, "commit", "-q", "-m", "base")
        self.base = run_git(self.repo, "rev-parse", "HEAD")
        self.pr_head = self.commit_on_base("feature.txt", "feature\n")
        merged_tree = run_git(self.repo, "merge-tree", "--write-tree", self.base, self.pr_head).splitlines()[0]
        self.group = run_git(self.repo, "commit-tree", merged_tree, "-p", self.base, "-m", "group")
        for ref in (f"{self.group}:refs/heads/gh-readonly-queue/main/pr-42-{self.base}", f"{self.pr_head}:refs/pull/42/head"):
            run_git(self.repo, "push", "-q", "origin", ref)
        # The queue deletes its branch after an ejection; the commit stays fetchable by SHA.
        run_git(self.origin, "update-ref", "-d", f"refs/heads/gh-readonly-queue/main/pr-42-{self.base}")
        run_git(self.origin, "config", "uploadpack.allowAnySHA1InWant", "true")

    def commit_on_base(self, name, content):
        run_git(self.repo, "checkout", "-q", "--detach", self.base)
        (self.repo / name).write_text(content)
        run_git(self.repo, "add", name)
        run_git(self.repo, "commit", "-q", "-m", f"add {name}")
        return run_git(self.repo, "rev-parse", "HEAD")

    def push_pull(self, commit):
        run_git(self.repo, "push", "-q", "-f", "origin", f"{commit}:refs/pull/42/head")

    def check(self, head):
        return queue_runner_loss.tested_content_unchanged(str(self.repo), self.group, 42, head)

    def test_the_head_the_group_was_built_from_is_unchanged(self):
        self.assertTrue(self.check(self.pr_head))

    def test_a_rewritten_head_with_the_same_content_is_unchanged(self):
        run_git(self.repo, "checkout", "-q", "--detach", self.pr_head)
        run_git(self.repo, "commit", "-q", "--amend", "-m", "reworded")
        reworded = run_git(self.repo, "rev-parse", "HEAD")
        self.push_pull(reworded)
        self.assertTrue(self.check(reworded))

    def test_a_head_with_new_content_is_changed(self):
        run_git(self.repo, "checkout", "-q", "--detach", self.pr_head)
        (self.repo / "extra.txt").write_text("late push\n")
        run_git(self.repo, "add", "extra.txt")
        run_git(self.repo, "commit", "-q", "-m", "late push")
        late = run_git(self.repo, "rev-parse", "HEAD")
        self.push_pull(late)
        self.assertFalse(self.check(late))

    def test_a_head_that_edits_the_same_line_differently_is_changed(self):
        other = self.commit_on_base("base.txt", "base but different\n")
        self.push_pull(other)
        self.assertFalse(self.check(other))

    def test_a_pull_ref_that_disagrees_with_the_reported_head_is_an_error(self):
        with self.assertRaises(queue_runner_loss.ReportError):
            self.check(self.base)

    def test_a_group_commit_with_two_parents_is_never_trusted(self):
        tree = run_git(self.repo, "rev-parse", f"{self.group}^{{tree}}")
        two = run_git(self.repo, "commit-tree", tree, "-p", self.base, "-p", self.pr_head, "-m", "two parents")
        run_git(self.repo, "push", "-q", "origin", f"{two}:refs/heads/other")
        self.assertFalse(queue_runner_loss.tested_content_unchanged(str(self.repo), two, 42, self.pr_head))


if __name__ == "__main__":
    unittest.main()
