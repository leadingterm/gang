import unittest

import queue_retry
from github_api import GitHubApiError

LOST = "The hosted runner: GitHub Actions 1000123 lost communication with the server. Anything in your workflow that terminates the runner process can cause this error."
SHUTDOWN = "The runner has received a shutdown signal. This can happen when the runner service is stopped, or a manually started runner is canceled."
HEAD = "c" * 40
RUN = 7
BRANCH = "gh-readonly-queue/main/pr-42-" + "a" * 40


def job(job_id, name, conclusion="failure"):
    return {"id": job_id, "name": name, "conclusion": conclusion}


class FakeApi:
    repository = "org/repo"

    def __init__(self):
        self.run = {
            "event": "merge_group", "conclusion": "failure", "status": "completed",
            "path": ".github/workflows/ci.yml", "repository": {"full_name": "org/repo"},
            "head_branch": BRANCH,
        }
        self.jobs = [
            job(1, "linux-x86_64-shards (3)"),
            job(2, "release-validation"),
            job(3, "linux-x86_64"),
            job(4, "lint-checks", "success"),
            job(5, "macos"),
        ]
        self.annotations = {
            1: [{"message": LOST}],
            2: [{"message": "Process completed with exit code 1."}],
            3: [{"message": "Process completed with exit code 1."}],
            5: [{"message": "Process completed with exit code 1."}],
        }
        self.pr = {"state": "open", "merged": False, "node_id": "PR_node", "head": {"sha": HEAD}}
        self.queued = False
        self.comments = []
        self.writes = []
        self.enqueue_errors = None

    def request(self, method, route, payload=None):
        if method == "GET" and route == "/repos/org/repo/actions/runs/7":
            return self.run
        if method == "GET" and route == "/repos/org/repo/pulls/42":
            return self.pr
        if method == "POST" and route == "/graphql":
            if "isInMergeQueue" in payload["query"]:
                return {"data": {"node": {"isInMergeQueue": self.queued}}}
            self.writes.append(("enqueue", payload["variables"]))
            return {"errors": self.enqueue_errors} if self.enqueue_errors else {"data": {}}
        if method == "POST" and route == "/repos/org/repo/issues/42/comments":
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


class QueueRetryTest(unittest.TestCase):
    def setUp(self):
        self.api = FakeApi()

    def run_tool(self, *extra):
        return queue_retry.main(["--run-id", str(RUN), *extra], api=self.api)

    def test_lost_runner_with_only_queue_gates_failing_is_retried_once(self):
        self.assertEqual(self.run_tool(), 0)
        kinds = [kind for kind, _ in self.api.writes]
        self.assertEqual(kinds, ["comment", "enqueue"])
        self.assertIn(f"<!-- queue-retry:{HEAD} -->", self.api.writes[0][1])
        self.assertEqual(self.api.writes[1][1], {"pr": "PR_node", "head": HEAD})

    def test_a_real_failure_next_to_a_lost_runner_stays_ejected(self):
        self.api.jobs.append(job(6, "linux-arm64-checks"))
        self.api.annotations[6] = [{"message": "Process completed with exit code 1."}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_timeouts_and_download_errors_are_not_lost_runners(self):
        for message in (
            "The action 'Test' has timed out after 55 minutes.",
            "Unable to download artifact(s): Failed to ListArtifacts: Unable to make request: ETIMEDOUT",
            "The job running on runner GitHub Actions 5 has exceeded the maximum execution time of 60 minutes.",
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
                self.api.annotations[1] = [{"message": "Process completed with exit code 1."}, {"message": message}]
                self.assertEqual(self.run_tool(), 0)
                self.assertEqual([kind for kind, _ in self.api.writes], ["comment", "enqueue"])

    def test_a_cancelled_job_with_a_lost_runner_counts_but_a_plain_one_does_not(self):
        self.api.jobs[0]["conclusion"] = "cancelled"
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual([kind for kind, _ in self.api.writes], ["comment", "enqueue"])
        self.api = FakeApi()
        self.api.jobs[0]["conclusion"] = "cancelled"
        self.api.annotations[1] = [{"message": "The job has exceeded the maximum execution time of 60m0s"}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_gates_alone_without_a_lost_runner_stay_ejected(self):
        self.api.annotations[1] = [{"message": "Process completed with exit code 1."}]
        self.api.jobs = [item for item in self.api.jobs if item["id"] != 1]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_advisory_macos_failure_does_not_block_a_retry(self):
        self.assertEqual(self.api.jobs[-1]["name"], "macos")
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual([kind for kind, _ in self.api.writes], ["comment", "enqueue"])

    def test_second_ejection_of_the_same_head_is_not_retried(self):
        self.api.comments = [{"user": {"login": "github-actions[bot]"}, "body": f"x {queue_retry.marker(HEAD)} y"}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(self.api.writes, [])

    def test_a_marker_from_someone_else_does_not_count(self):
        self.api.comments = [{"user": {"login": "mallory"}, "body": queue_retry.marker(HEAD)}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(len(self.api.writes), 2)

    def test_a_new_head_gets_its_own_retry(self):
        self.api.comments = [{"user": {"login": "github-actions[bot]"}, "body": queue_retry.marker("d" * 40)}]
        self.assertEqual(self.run_tool(), 0)
        self.assertEqual(len(self.api.writes), 2)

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
        ):
            with self.subTest(change=change):
                self.api = FakeApi()
                self.api.run.update(change)
                self.assertEqual(self.run_tool(), 1)
                self.assertEqual(self.api.writes, [])

    def test_refused_enqueue_is_an_error_after_the_marker_comment(self):
        self.api.enqueue_errors = [{"message": "not mergeable"}]
        self.assertEqual(self.run_tool(), 1)
        self.assertEqual([kind for kind, _ in self.api.writes], ["comment", "enqueue"])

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
        gates = {"release-validation": False, "lint": False, "e2e-gate-2": False}
        self.assertTrue(queue_retry.decide({**gates, "shards": True}).retry)
        self.assertFalse(queue_retry.decide({**gates, "shards": False}).retry)
        self.assertFalse(queue_retry.decide({**gates, "shards": True, "bundle": False}).retry)
        self.assertFalse(queue_retry.decide(gates).retry)
        self.assertFalse(queue_retry.decide({}).retry)
        self.assertTrue(queue_retry.decide({"release-validation": True}).retry)


if __name__ == "__main__":
    unittest.main()
