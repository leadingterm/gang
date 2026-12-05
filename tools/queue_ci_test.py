import contextlib
import copy
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import queue_ci
from github_api import GitHubApiError

SHA = "a" * 40
TREE = "b" * 40
RELEASE_MODE = ["release", "--repository-visibility", "public"]


def run(run_id=1):
    return {"id": run_id, "created_at": f"2026-01-{run_id:02}T00:00:00Z", "event": "merge_group",
            "status": "completed", "conclusion": "success",
            "head_sha": SHA, "head_branch": "gh-readonly-queue/main/pr-1-abc",
            "path": ".github/workflows/ci.yml", "repository": {"full_name": "org/repo"},
            "head_repository": {"full_name": "org/repo"},
            "head_commit": {"id": SHA, "tree_id": TREE}}


class FakeApi:
    repository = "org/repo"

    def __init__(self):
        self.status = "ahead"
        self.runs = [run()]
        self.jobs = {1: [{"name": name, "status": "completed", "conclusion": "success"} for name in (*sorted(queue_ci.CHECKS), queue_ci.MACOS_JOB)]}
        self.artifacts = {1: [{"name": name, "id": index, "expired": False}
                              for index, name in enumerate(queue_ci.LINUX + queue_ci.WORKING + (queue_ci.DARWIN, "gang-upgrade-fixture"), 1)]}
        self.fail_pages = None

    def request(self, method, route, payload=None):
        if "/compare/" in route:
            return {"status": self.status}
        return {"sha": SHA, "commit": {"tree": {"sha": TREE}}}

    def pages(self, route):
        if "/workflows/" in route:
            key, data = "workflow_runs", self.runs
        else:
            run_id = int(route.split("/actions/runs/")[1].split("/")[0])
            key = "jobs" if "/jobs?" in route else "artifacts"
            data = (self.jobs if key == "jobs" else self.artifacts)[run_id]
        middle = len(data) // 2
        yield {key: data[:middle]}
        if self.fail_pages == key:
            raise GitHubApiError("pagination failed")
        yield {key: data[middle:]}


class QueueCiTest(unittest.TestCase):
    def setUp(self):
        self.api = FakeApi()

    def select_release(self):
        return queue_ci.select_release_run(self.api, SHA)

    def select_cache(self):
        return queue_ci.select_cache_run(self.api, SHA)

    def rejected(self):
        with self.assertRaises(ValueError):
            self.select_cache()

    def test_selection_and_actual_cli_output(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "output"
            self.assertEqual(queue_ci.main(["cache", "--sha", SHA, "--github-output", str(path)], self.api), 0)
            self.assertEqual(path.read_text(), f"run-id=1\ntree-sha={TREE}\nx86-working-set-artifact-ids=3,4,5,6,7\narm-working-set-artifact-ids=8,9,10\n")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "output"
            self.assertEqual(queue_ci.main([*RELEASE_MODE, "--sha", SHA, "--github-output", str(path)], self.api), 0)
            self.assertEqual(path.read_text(), f"run-id=1\ntree-sha={TREE}\nrelease-artifact-ids=1,2,11,12\n")

    def test_private_release_fails_before_api_access(self):
        with (tempfile.TemporaryDirectory() as directory,
              patch.object(queue_ci.GitHubApi, "from_env") as factory,
              contextlib.redirect_stderr(io.StringIO()) as stderr):
            path = Path(directory) / "output"
            args = ["release", "--repository-visibility", "private", "--sha", SHA, "--github-output", str(path)]
            self.assertEqual(queue_ci.main(args), 1)
            self.assertIn("requires a public repository", stderr.getvalue())
            factory.assert_not_called()
            self.assertFalse(path.exists())

    def test_invalid_sha_and_ancestry(self):
        for sha in ("A" * 40, "a" * 39, "a" * 41):
            with self.assertRaises(ValueError):
                queue_ci.select_release_run(self.api, sha)
        for status in ("behind", "diverged"):
            self.api.status = status
            self.rejected()
        self.api.status = "identical"
        self.assertEqual(self.select_release().run_id, 1)

    def test_run_trust_and_exact_head(self):
        mutations = {"event": "pull_request", "head_sha": "c" * 40, "head_branch": "main",
                     "path": ".github/workflows/pr.yml", "repository": {"full_name": "evil/repo"},
                     "head_repository": {"full_name": "evil/repo"},
                     "head_commit": {"id": SHA, "tree_id": "c" * 40}}
        for field, value in mutations.items():
            with self.subTest(field=field):
                self.api.runs = [run()]
                self.api.runs[0][field] = value
                self.rejected()
        self.api.runs = [run()]
        self.api.runs[0]["event"] = "push"
        self.rejected()
        self.api.runs = [run()]
        self.api.runs[0]["head_commit"]["id"] = "c" * 40
        self.rejected()

    def test_run_status_and_required_tree_id(self):
        self.api.runs[0]["status"] = "in_progress"
        self.api.runs[0]["conclusion"] = None
        self.assertEqual(self.select_release().run_id, 1)
        self.api.runs[0]["status"] = "queued"
        self.rejected()
        for field in ("status", "conclusion"):
            for value in ([], 7):
                self.api.runs = [run()]
                self.api.runs[0][field] = value
                self.rejected()
            self.api.runs = [run()]
            del self.api.runs[0][field]
            self.rejected()
        self.api.runs = [run()]
        self.api.runs[0]["head_commit"] = {"id": SHA, "tree": {"sha": TREE}}
        self.rejected()

    def test_critical_jobs_missing_failure_duplicates_and_advisory(self):
        original = copy.deepcopy(self.api.jobs[1])
        for name in queue_ci.CHECKS:
            for conclusion in ("failure", "cancelled", "skipped", None):
                self.api.jobs[1] = copy.deepcopy(original)
                next(job for job in self.api.jobs[1] if job["name"] == name)["conclusion"] = conclusion
                self.rejected()
            self.api.jobs[1] = [job for job in original if job["name"] != name]
            self.rejected()
            self.api.jobs[1] = copy.deepcopy(original) + [{"name": name, "status": "completed", "conclusion": "success"}]
            self.rejected()
            self.api.jobs[1] = copy.deepcopy(original)
            next(job for job in self.api.jobs[1] if job["name"] == name)["status"] = "in_progress"
            self.rejected()
        self.api.jobs[1] = [job for job in original if job["name"] != "macos"]
        with self.assertRaisesRegex(queue_ci.ReleaseQualificationError, "macos.*exactly one job"):
            self.select_release()
        self.assertEqual(self.select_cache().run_id, 1)

    def test_release_rejects_missing_darwin_artifact_after_success(self):
        self.api.artifacts[1] = [artifact for artifact in self.api.artifacts[1] if artifact["name"] != queue_ci.DARWIN]
        with self.assertRaisesRegex(queue_ci.ReleaseQualificationError, "macos.*gang-aarch64-apple-darwin"):
            self.select_release()
        self.assertEqual(self.select_cache().run_id, 1)

    def test_release_rejects_missing_upgrade_fixture(self):
        self.api.artifacts[1].pop()
        with self.assertRaisesRegex(queue_ci.ReleaseQualificationError, "linux-x86_64-bundle.*gang-upgrade-fixture"):
            self.select_release()

    def test_release_waits_for_macos_even_if_artifact_exists(self):
        macos = next(job for job in self.api.jobs[1] if job["name"] == "macos")
        macos.update(status="in_progress", conclusion=None)
        with patch.object(queue_ci.time, "sleep", side_effect=lambda _: macos.update(status="completed", conclusion="success")) as wait:
            self.assertEqual(self.select_release().artifact_ids, (1, 2, 11, 12))
            wait.assert_called_once_with(queue_ci.MACOS_POLL_SECONDS)

    def test_changed_required_check_is_named_after_macos_wait(self):
        macos = next(job for job in self.api.jobs[1] if job["name"] == "macos")
        cross = next(job for job in self.api.jobs[1] if job["name"] == "cross")
        macos.update(status="in_progress", conclusion=None)

        def finish_jobs(_):
            macos.update(status="completed", conclusion="success")
            cross["conclusion"] = "failure"

        with patch.object(queue_ci.time, "sleep", side_effect=finish_jobs):
            with self.assertRaises(queue_ci.ReleaseQualificationError) as error:
                self.select_release()
            self.assertEqual(error.exception.job, "cross")

    def test_release_rejects_failed_macos_even_if_artifact_exists(self):
        macos = next(job for job in self.api.jobs[1] if job["name"] == "macos")
        for conclusion in ("failure", "cancelled", "skipped", "timed_out"):
            with self.subTest(conclusion=conclusion):
                macos["conclusion"] = conclusion
                with self.assertRaisesRegex(queue_ci.ReleaseQualificationError, f"macos.*{conclusion}"):
                    self.select_release()

    def test_release_wait_is_bounded(self):
        macos = next(job for job in self.api.jobs[1] if job["name"] == "macos")
        macos.update(status="queued", conclusion=None)
        with (patch.object(queue_ci.time, "monotonic", side_effect=[0, 0, 10]),
              patch.object(queue_ci, "MACOS_WAIT_SECONDS", 10),
              patch.object(queue_ci.time, "sleep") as wait):
            with self.assertRaisesRegex(queue_ci.ReleaseQualificationError, "macos.*timed out"):
                self.select_release()
            wait.assert_called_once_with(10)

    def test_artifact_validation(self):
        original = copy.deepcopy(self.api.artifacts[1])
        for index in range(len(queue_ci.LINUX + queue_ci.WORKING)):
            self.api.artifacts[1] = copy.deepcopy(original)
            self.api.artifacts[1][index]["expired"] = True
            self.rejected()
            self.api.artifacts[1] = copy.deepcopy(original) + [copy.deepcopy(original[index])]
            self.rejected()
        self.api.artifacts[1] = copy.deepcopy(original)
        self.api.artifacts[1][1]["id"] = 0
        self.rejected()
        self.api.artifacts[1] = copy.deepcopy(original)
        self.api.artifacts[1][1]["id"] = self.api.artifacts[1][0]["id"]
        self.rejected()
        for expired in (False, True):
            self.api.artifacts[1] = copy.deepcopy(original)
            darwin = next(artifact for artifact in self.api.artifacts[1] if artifact["name"] == queue_ci.DARWIN)
            if expired:
                darwin["expired"] = True
            else:
                self.api.artifacts[1].append({**darwin, "id": 13})
            with self.assertRaisesRegex(queue_ci.ReleaseQualificationError, "macos.*unexpired.*darwin"):
                self.select_release()

    def test_arm_working_sets_missing_or_duplicate_fail_closed(self):
        original = copy.deepcopy(self.api.artifacts[1])
        for name in queue_ci.ARM_WORKING:
            with self.subTest(name=name):
                self.api.artifacts[1] = [artifact for artifact in copy.deepcopy(original) if artifact["name"] != name]
                self.rejected()
                artifact = next(artifact for artifact in original if artifact["name"] == name)
                self.api.artifacts[1] = copy.deepcopy(original) + [copy.deepcopy(artifact)]
                self.rejected()

    def test_older_run_fallback_and_latest_jobs(self):
        self.api.runs = [run(1), run(2)]
        self.api.jobs[2] = copy.deepcopy(self.api.jobs[1])
        self.api.jobs[2][0]["conclusion"] = "failure"
        self.api.artifacts[2] = copy.deepcopy(self.api.artifacts[1])
        self.assertEqual(self.select_cache().run_id, 1)
        self.api.jobs[2][0]["conclusion"] = "success"
        self.assertEqual(self.select_cache().run_id, 2)

    def test_pagination_errors_fail_closed(self):
        for key in ("workflow_runs", "jobs", "artifacts"):
            self.api.fail_pages = key
            with self.subTest(key=key), self.assertRaises(GitHubApiError):
                self.select_cache()

    def test_malformed_page_and_from_env(self):
        with patch.object(self.api, "pages", return_value=iter([{"workflow_runs": None}])):
            with self.assertRaises(ValueError):
                self.select_release()
        with tempfile.TemporaryDirectory() as directory, patch.object(queue_ci.GitHubApi, "from_env", return_value=self.api) as factory:
            self.assertEqual(queue_ci.main([*RELEASE_MODE, "--sha", SHA, "--github-output", str(Path(directory) / "out")]), 0)
            factory.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
