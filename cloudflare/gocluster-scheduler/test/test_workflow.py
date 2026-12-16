"""Exercise the Python step copied directly from the proof workflow."""
import contextlib
import datetime
import io
import os
from pathlib import Path
import textwrap
import unittest
from unittest.mock import patch

WORKFLOW = Path(__file__).resolve().parents[3] / ".github/workflows/scheduler-proof.yml"
SOURCE = WORKFLOW.read_text(encoding="utf-8")
STEP = compile(textwrap.dedent(SOURCE.split("        run: |\n")[1]), str(WORKFLOW), "exec")
ENV = dict(EXPECTED_ID="42", GITHUB_ACTOR_ID="42", GITHUB_ACTOR="proof[bot]",
           GITHUB_TRIGGERING_ACTOR="proof[bot]", GITHUB_RUN_ATTEMPT="1",
           GITHUB_REPOSITORY="N2WQ/GoCluster", GITHUB_REF="refs/heads/main",
           GITHUB_EVENT_NAME="workflow_dispatch", SLOT="2026-12-16T23:30:00.000Z",
           GITHUB_SHA="a" * 40, GITHUB_RUN_ID="123")


class Clock(datetime.datetime):
    @classmethod
    def now(cls, tz):
        return cls(2026, 12, 16, 23, 31, tzinfo=tz)


def run_step(**changes):
    with patch.dict(os.environ, ENV | changes, clear=True), patch("datetime.datetime", Clock):
        with contextlib.redirect_stdout(io.StringIO()) as output:
            exec(STEP, {})
            return output.getvalue()


class Proof(unittest.TestCase):
    def test_binding(self):
        for line in ("permissions: {}", "EXPECTED_ID: ${{ vars.SCHEDULER_BOT_ID }}",
                     "SLOT: ${{ inputs.slot }}", "shell: python"):
            self.assertIn(line, SOURCE)
        for forbidden in ("uses:", "secrets.", "contents: write", "if:"):
            self.assertNotIn(forbidden, SOURCE)
        self.assertIn("GITHUB_RUN_ID 123", run_step())

    def test_half_hour_window(self):
        # The final slot crosses midnight. Check both edges independently.
        for day, hour, minute, second, accepted in (
            (16, 23, 29, 59, False), (16, 23, 30, 0, True),
            (17, 0, 29, 59, True), (17, 0, 30, 0, False),
        ):
            now = Clock(2026, 12, day, hour, minute, second, tzinfo=datetime.timezone.utc)
            with self.subTest(now=now), patch.object(Clock, "now", return_value=now):
                if accepted:
                    self.assertIn("GITHUB_RUN_ID 123", run_step())
                else:
                    with self.assertRaisesRegex(SystemExit, "Invalid or expired"):
                        run_step()

    def test_reject(self):
        for changes in (dict(EXPECTED_ID=""), dict(EXPECTED_ID="43"), dict(GITHUB_ACTOR_ID=""),
                        dict(GITHUB_TRIGGERING_ACTOR="owner"), dict(GITHUB_RUN_ATTEMPT="2"),
                        dict(GITHUB_REPOSITORY="other/GoCluster"), dict(GITHUB_EVENT_NAME="push"),
                        dict(GITHUB_REF="refs/tags/main"), dict(GITHUB_REF="refs/heads/other"),
                        dict(SLOT="2026-12-16T23:29:00.000Z"), dict(SLOT="bogus"), dict(SLOT="2026-12-16T22:30:00.000Z"),
                        dict(SLOT="2026-12-17T08:30:00.000Z"), dict(SLOT=ENV["SLOT"] + "\n::error::")):
            with self.subTest(changes=changes), self.assertRaises(SystemExit):
                run_step(**changes)


if __name__ == "__main__":
    unittest.main()
