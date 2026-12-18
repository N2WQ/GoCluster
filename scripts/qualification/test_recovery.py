"""Drive hourly eligibility with recorded API shapes and a fixed UTC clock."""

from datetime import UTC, datetime
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import recovery
import release
from test_history import Inventory


SHA = "a" * 40
NOW = datetime(2026, 12, 16, 10, 30, tzinfo=UTC)
ENV = dict(GITHUB_ACTIONS="true", RUNNER_ENVIRONMENT="github-hosted",
           GITHUB_REPOSITORY="N2WQ/GoCluster", GITHUB_RUN_ATTEMPT="1",
           GITHUB_EVENT_NAME="schedule", GITHUB_REF="refs/heads/main",
           GITHUB_SHA=SHA, GITHUB_RUN_NUMBER="3", GITHUB_RUN_ID="103")


def run(number, stamp):
    return dict(id=100+number, run_number=number, created_at=stamp, workflow_id=265923733,
                path=".github/workflows/release.yml", status="completed", run_attempt=1,
                head_branch="main", event="schedule", head_sha="b"*40)


class Runs:
    def __init__(self):
        self.first = run(1, "2026-12-15T14:16:18Z")
        self.first.update(event="push", head_branch="qualify-stage4")
        self.prior = run(2, "2026-12-16T08:30:00Z")
        self.current = run(3, "2026-12-16T10:30:00Z")
        self.current.update(head_sha=SHA, status="in_progress")
        self.rows = [self.current, self.prior, self.first]
        self.step = dict(name="Compare captured commit with latest release",
                         status="completed", conclusion="success", started_at="2026-12-16T08:31:00Z")
        self.start = dict(name="start", run_id=102, head_sha=self.prior["head_sha"],
                          run_attempt=1, status="completed", conclusion="success", steps=[self.step])
        self.jobs = dict(total_count=1, jobs=[self.start])
        self.paths = []

    def get(self, path):
        self.paths.append(path)
        if path == "actions/workflows/release.yml/runs?per_page=100":
            return dict(workflow_runs=self.rows, total_count=len(self.rows))
        if path == "actions/runs/102/attempts/1/jobs?per_page=100":
            return self.jobs
        raise AssertionError(path)

    def allowed(self, now=NOW):
        return recovery.admit(self, now, 3, 103, SHA)[0]


class RecoveryTests(unittest.TestCase):
    def test_window_and_midnight(self):
        api = Runs()
        api.prior.update(event="push", head_branch="qualify-stage4",
                         created_at="2026-12-16T07:00:00Z")
        for stamp, expected in (("08:29:59", False), ("08:30:00", True), ("23:59:59", True)):
            api.current["created_at"] = "2026-12-16T"+stamp+"Z"
            self.assertEqual(api.allowed(datetime.fromisoformat(api.current["created_at"])), expected)
        self.assertFalse(api.allowed(datetime(2026, 12, 17, 9, tzinfo=UTC)))
        self.assertFalse(api.allowed(NOW.replace(hour=8, minute=29)))
        # A job admitted yesterday cannot start a comparison today.
        with (patch.dict(os.environ, ENV | dict(ADMISSION_DAY="2026-12-15")),
              patch("release.datetime") as clock, patch("release.subprocess.check_output", return_value=SHA),
              patch("release.select") as select):
            clock.now.return_value = NOW
            with self.assertRaisesRegex(RuntimeError, "expired"):
                release.main("select")
            select.assert_not_called()

    def test_missed_and_cancelled(self):
        api = Runs()
        # No trigger at 08:30 means no run number was allocated.
        api.rows = [api.first, api.current]
        api.current["run_number"] = 2
        self.assertTrue(recovery.admit(api, NOW, 2, 103, SHA)[0])
        self.assertEqual(len(api.paths), 1)
        # GitHub supplies timestamps even for skipped jobs and steps.
        api = Runs()
        api.start.update(steps=[], conclusion="skipped", started_at="2026-12-16T08:30:03Z")
        self.assertTrue(api.allowed())
        for result in ("failure", "cancelled", "timed_out"):
            api.start.update(steps=[api.step], conclusion=result)
            api.step["conclusion"] = "skipped"
            self.assertTrue(api.allowed())

    def test_claim_survives_rerun_and_failure(self):
        for result in ("success", "failure", "cancelled", "timed_out"):
            api = Runs()
            # A new commit and a manual rerun cannot reopen today's attempt.
            api.prior.update(run_attempt=2, conclusion="success")
            api.start["conclusion"] = api.step["conclusion"] = result
            self.assertFalse(api.allowed())
            self.assertEqual(api.paths[-1], "actions/runs/102/attempts/1/jobs?per_page=100")
        for outcome in ("unchanged", "ci failure", "unknown publication", "cleanup failure"):
            with self.subTest(outcome=outcome):
                api = Runs()
                api.prior["conclusion"] = "success" if outcome == "unchanged" else "failure"
                self.assertFalse(api.allowed())

    def test_intervening_runs(self):
        api = Runs()
        api.current.update(run_number=5, id=105)
        skipped = run(4, "2026-12-16T10:00:00Z")
        push = run(3, "2026-12-16T09:30:00Z")
        push.update(event="push", head_branch="qualify-stage4")
        api.rows.extend([push, skipped])
        skipped_job = dict(api.start, run_id=104, steps=[], conclusion="skipped")

        original = api.get

        def get(path):
            if path == "actions/runs/104/attempts/1/jobs?per_page=100":
                return dict(total_count=1, jobs=[skipped_job])
            return original(path)

        with patch.object(api, "get", side_effect=get):
            self.assertFalse(recovery.admit(api, NOW, 5, 105, SHA)[0])
            api.start.update(steps=[], conclusion="skipped")
            self.assertTrue(recovery.admit(api, NOW, 5, 105, SHA)[0])
            api.rows.remove(push)
            with self.assertRaisesRegex(RuntimeError, "missing run #3"):
                recovery.admit(api, NOW, 5, 105, SHA)

    def test_history_integrity(self):
        for changes in (dict(status="queued"), dict(status="in_progress"), dict(head_branch="fork"),
                        dict(event="workflow_dispatch"), dict(id=103), dict(run_number=1),
                        dict(workflow_id=42), dict(created_at="2026-12-16T10:31:00Z")):
            api = Runs()
            api.prior.update(changes)
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                api.allowed()
        for changes in (dict(run_attempt=2), dict(head_sha="b"*40), dict(id=104), dict(event="push")):
            api = Runs()
            api.current.update(changes)
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                api.allowed()
        for missing in range(3):
            api = Runs()
            api.start.update(conclusion="skipped", steps=[])
            api.rows.pop(missing)
            with self.assertRaises(RuntimeError):
                api.allowed()
        api = Runs()
        api.rows *= 34
        with self.assertRaises(RuntimeError):
            api.allowed()
        with patch.object(api, "get", side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                api.allowed()

    def test_incomplete_attempt(self):
        for changes in (dict(steps=[]), dict(conclusion="cancelled", steps=[]),
                        dict(run_attempt=2), dict(head_sha=SHA), dict(run_id=101),
                        dict(status="in_progress"), dict(name="renamed")):
            api = Runs()
            api.start.update(changes)
            with self.subTest(changes=changes), self.assertRaises(RuntimeError):
                api.allowed()
        for result in ("skipped", "unknown", None):
            api = Runs()
            api.step["conclusion"] = result
            with self.assertRaises(RuntimeError):
                api.allowed()
        api = Runs()
        api.jobs["total_count"] = 2
        with self.assertRaises(RuntimeError):
            api.allowed()
        api.jobs["jobs"].append(api.start)
        with self.assertRaises(RuntimeError):
            api.allowed()

    def test_entry_points(self):
        with (tempfile.TemporaryDirectory() as tmp, patch("recovery.datetime", wraps=datetime) as clock,
              patch("recovery.GitHub") as client, patch("release.subprocess.check_output", return_value=SHA),
              patch.dict(os.environ, ENV | dict(GITHUB_STEP_SUMMARY=tmp+"/summary",
                                               GITHUB_OUTPUT=tmp+"/output"))):
            clock.now.return_value = NOW
            out = Path(tmp, "output")
            client.return_value = Runs()
            recovery.main()
            self.assertEqual(out.read_text().splitlines(), ["allowed=false", "day=2026-12-16"])
            client.return_value.start.update(steps=[], conclusion="skipped")
            recovery.main()
            self.assertEqual(out.read_text().splitlines()[-2:], ["allowed=true", "day=2026-12-16"])
            with (patch.dict(os.environ, ADMISSION_DAY="2026-12-16"),
                  patch("release.datetime") as selected_clock,
                  patch("archive_history.predict", return_value="d" * 40) as predicted,
                  patch("release.GitHub", return_value=Inventory()), patch("release.subprocess.run")):
                selected_clock.now.return_value = NOW
                release.main("select")
                self.assertIn("changed=true", out.read_text().splitlines())
                self.assertIn("history_parent=" + "d" * 40, out.read_text().splitlines())
                predicted.assert_called_once()
            with patch.dict(os.environ, GITHUB_RUN_ATTEMPT="2"):
                with self.assertRaises(RuntimeError):
                    recovery.main()
            client.reset_mock()
            with patch.dict(os.environ, GITHUB_EVENT_NAME="push", GITHUB_REF="refs/heads/qualify-stage4"):
                recovery.main()
                client.assert_not_called()
                self.assertIn("Read-only branch rehearsal", Path(tmp, "summary").read_text())
