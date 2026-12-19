"""Cross-source release admission using the original GitHub run and job records."""

from datetime import datetime, timedelta
import os
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch

import qualify
import recovery
import release
import repository
from test_recovery import ENV, NOW, SHA, Runs, run

BOT = dict(id=369972313, login="gocluster-release-scheduler[bot]")
HUMAN = dict(id=17, login="maintainer")
SLOT = "2026-12-16T10:30:00.000Z"
APP = ENV | dict(GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_ACTOR_ID="369972313",
                 GITHUB_ACTOR=BOT["login"], GITHUB_TRIGGERING_ACTOR=BOT["login"],
                 SCHEDULER_BOT_ID="369972313", SCHEDULER_SLOT=SLOT)
WRITER = dict(GH_TOKEN="release", HISTORY_TOKEN="archive", HISTORY_INSTALLATION="194929888",
              HISTORY_APP="gocluster-release-history")


def dispatch(row, actor=BOT):
    row.update(event="workflow_dispatch", actor=actor, triggering_actor=actor)


class Scheduler(unittest.TestCase):
    def test_both_orders_and_repeated_delivery(self):
        for earlier, later in ((True, False), (False, True), (True, True)):
            api = Runs()
            api.prior["created_at"] = api.current["created_at"]
            if earlier:
                dispatch(api.prior)
            if later:
                dispatch(api.current)
            for result in ("success", "failure", "cancelled", "timed_out", "skipped"):
                with self.subTest(earlier=earlier, later=later, result=result):
                    api.start["conclusion"] = api.step["conclusion"] = result
                    api.start["steps"] = [] if result == "skipped" else [api.step]
                    allowed, _ = recovery.admit(api, NOW, 3, 103, SHA, slot=SLOT if later else None)
                    self.assertEqual(allowed, result == "skipped")

    def test_three_runs_out_of_order(self):
        api = Runs()
        dispatch(api.prior)
        api.current.update(run_number=4, id=104)
        pending = run(3, api.current["created_at"])
        pending["status"] = "pending"
        api.rows.insert(0, pending)
        with self.assertRaisesRegex(RuntimeError, "unfinished"):
            recovery.admit(api, NOW, 4, 104, SHA)
        # A later run can only look past this one after a proven missed start.
        pending["status"] = "completed"
        original = api.get

        def get(path):
            if path == "actions/runs/103/attempts/1/jobs?per_page=100":
                return dict(total_count=1, jobs=[dict(api.start, run_id=103, steps=[], conclusion="skipped")])
            return original(path)

        with patch.object(api, "get", side_effect=get):
            self.assertFalse(recovery.admit(api, NOW, 4, 104, SHA)[0])
            api.start.update(steps=[], conclusion="skipped")
            self.assertTrue(recovery.admit(api, NOW, 4, 104, SHA)[0])

    def test_history_after_rollback_and_manual_rerun(self):
        api = Runs()
        dispatch(api.prior)
        api.prior.update(triggering_actor=HUMAN, run_attempt=2)
        with patch.dict(os.environ, SCHEDULER_BOT_ID="17"):
            self.assertFalse(api.allowed())
            self.assertIn("actions/runs/102/attempts/1/jobs?per_page=100", api.paths)
            api.prior["created_at"] = "2026-12-15T23:30:49Z"
            self.assertTrue(api.allowed())
        api = Runs()
        dispatch(api.prior, HUMAN)
        api.prior.update(status="in_progress", head_branch="other")
        self.assertTrue(api.allowed())
        self.assertEqual(api.paths, [recovery.RUNS])
        for actor in (None, {}, {"id": True}, {"id": "369972313"}):
            api.prior["actor"] = actor
            with self.assertRaises(RuntimeError):
                api.allowed()

    def test_window_and_current_run_evidence(self):
        api = Runs()
        dispatch(api.current)
        api.start.update(steps=[], conclusion="skipped")
        api.current["created_at"] = "2026-12-16T10:30:49Z"

        def allowed(now, slot=SLOT):
            return recovery.admit(api, now, 3, 103, SHA, slot=slot)[0]

        self.assertTrue(allowed(NOW + timedelta(seconds=3599)))
        self.assertFalse(allowed(NOW + timedelta(hours=1)))
        for bad in ("", SLOT + "\n", SLOT.replace(":30:", ":31:"), SLOT.replace("16T", "32T"),
                    "2026-12-16T11:30:00.000Z"):
            self.assertFalse(allowed(NOW + timedelta(minutes=5), bad))
        api.current["created_at"] = "2026-12-16T10:29:59Z"
        self.assertFalse(allowed(NOW + timedelta(minutes=5)))
        api.current["created_at"] = "2026-12-16T23:30:49Z"
        self.assertFalse(allowed(NOW.replace(day=17, hour=0, minute=1), SLOT.replace("10:", "23:")))
        for changed in (dict(actor=HUMAN), dict(triggering_actor=HUMAN), dict(head_branch="other"),
                        dict(event="schedule"), dict(run_attempt=2)):
            with patch.dict(api.current, changed), self.assertRaises(RuntimeError):
                allowed(NOW)

    def test_entry_and_slow_history(self):
        api = Runs()
        dispatch(api.current)
        api.start.update(steps=[], conclusion="skipped")
        with (tempfile.TemporaryDirectory() as tmp,
              patch.dict(os.environ, APP | dict(GITHUB_STEP_SUMMARY=tmp+"/summary", GITHUB_OUTPUT=tmp+"/output")),
              patch("recovery.GitHub", return_value=api), patch("recovery.datetime", wraps=datetime) as clock):
            clock.now.side_effect = [NOW, NOW, NOW, NOW + timedelta(hours=1)]
            recovery.main()
            recovery.main()
            self.assertEqual(Path(tmp, "output").read_text().splitlines(),
                             ["allowed=true", "day=2026-12-16", "allowed=false", "day=2026-12-16"])

    def test_archive_writer(self):
        with (patch.dict(os.environ, ENV | dict(START_ATTEMPT="1") | WRITER),
              patch("release.subprocess.check_output", return_value=SHA) as git,
              patch("release.history.prune") as prune, patch("release.publish") as publish):
            for phase in ("publish", "prune"):
                for changes in (dict(HISTORY_TOKEN=""), dict(HISTORY_TOKEN="release"),
                                dict(GH_TOKEN=""), dict(HISTORY_APP="gocluster-release-scheduler"),
                                dict(HISTORY_INSTALLATION="1")):
                    with self.subTest(phase=phase, changes=changes), patch.dict(os.environ, changes):
                        with self.assertRaisesRegex(RuntimeError, "dedicated GoCluster history writer"):
                            release.main(phase)
            with self.assertRaisesRegex(RuntimeError, "unexpected history writer"):
                release.main("select")
            git.assert_not_called()
            publish.assert_not_called()
            prune.assert_not_called()

            with (tempfile.TemporaryDirectory() as tmp,
                  patch.dict(os.environ, WRITER | dict(RUNNER_TEMP=tmp, BUILD_RECORD="{}",
                             BASE_SHA="b"*40, BASE_TAG="261215r44b5", BASE_ID="482628968")),
                  patch("release.report.load_identity", return_value=dict(base="b"*40, base_tag="261215r44b5")),
                  patch("release.subprocess.run")):
                release.main("publish")
                publish.assert_called_once()
                self.assertEqual(publish.call_args.args[0].history_token, "archive")
                self.assertNotIn("HISTORY_TOKEN", os.environ)

    def test_archive_workflow(self):
        workflow = Path(__file__).resolve().parents[2] / ".github/workflows/release.yml"
        source = workflow.read_text(encoding="utf8")
        before, writers = source.split("\n  publish:\n")
        publish, retention = writers.split("\n  retention:\n")
        self.assertNotIn("HISTORY_APP_", before)
        self.assertNotIn("steps.history.", before)
        self.assertNotIn("id-token: write", source)
        for job, phase in ((publish, "publish"), (retention, "prune")):
            with self.subTest(phase=phase):
                self.assertEqual(job.count("secrets."), 1)
                self.assertIn("github.ref == 'refs/heads/main'", job)
                self.assertIn("github.run_attempt == '1'", job)
                self.assertIn("    environment: release-history-writer\n", job)
                mint, run = job.split("uses: actions/create-github-app-token@")
                self.assertIn("persist-credentials: false", mint)
                self.assertTrue(run.startswith("acaece7d8da19e4b5d04e168913c70a76932682e "))
                for line in ("client-id: ${{ vars.HISTORY_APP_CLIENT_ID }}",
                             "private-key: ${{ secrets.HISTORY_APP_PRIVATE_KEY }}",
                             "owner: N2WQ", "repositories: GoCluster", "permission-contents: write",
                             "GH_TOKEN: ${{ github.token }}", "HISTORY_TOKEN: ${{ steps.history.outputs.token }}",
                             "HISTORY_INSTALLATION: ${{ steps.history.outputs.installation-id }}",
                             "HISTORY_APP: ${{ steps.history.outputs.app-slug }}"):
                    self.assertIn("          " + line + "\n", run)
                self.assertTrue(run.rstrip().endswith("run: python3 -B scripts/qualification/release.py " + phase))

    def test_job_and_write_guards(self):
        with (patch.dict(os.environ, APP | dict(RUNNER_TEMP=str(Path.cwd()), START_ATTEMPT="1")),
              patch("repository.http.client.HTTPSConnection") as network,
              patch("release.subprocess.check_output", return_value=SHA),
              patch("release.history.prune") as prune):
            runpy.run_path(repository.__file__, run_name="__main__")
            # An already admitted run may legitimately finish in a later slot.
            with patch.dict(os.environ, WRITER):
                release.main("prune")
                self.assertNotIn("HISTORY_TOKEN", os.environ)
            prune.assert_called_once()
            self.assertEqual(prune.call_args.args[0].history_token, "archive")
            for changes in (dict(GITHUB_ACTOR_ID="17"), dict(GITHUB_ACTOR="maintainer"),
                            dict(GITHUB_TRIGGERING_ACTOR="maintainer"), dict(GITHUB_RUN_ATTEMPT="2"),
                            dict(SCHEDULER_BOT_ID=""), dict(SCHEDULER_BOT_ID="17", GITHUB_ACTOR_ID="17"),
                            dict(GITHUB_REPOSITORY="fork/GoCluster"), dict(RUNNER_ENVIRONMENT="self-hosted"),
                            dict(GITHUB_REF="refs/tags/main"), dict(GITHUB_REF="refs/heads/Main")):
                with self.subTest(changes=changes), patch.dict(os.environ, WRITER | changes):
                    with self.assertRaises(RuntimeError):
                        repository.GitHub(writer=True).publish(1)
                    with self.assertRaises(RuntimeError):
                        qualify.main("linux-amd64", None, None)
                    with self.assertRaisesRegex(RuntimeError, "expected a trusted hosted job|unexpected release event"):
                        release.main("publish")
            network.assert_not_called()
            response = network.return_value.getresponse.return_value
            response.status = 200
            response.read.return_value = b"{}"
            with patch.dict(os.environ, GH_TOKEN="fixture"):
                repository.GitHub(writer=True).publish(1)
            network.return_value.request.assert_called_once()


if __name__ == "__main__":
    unittest.main()
