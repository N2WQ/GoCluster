"""Constrain the one syntax exception needed by pinned actionlint 1.7.12."""

import json
from pathlib import Path
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github/workflows/release.yml"
MESSAGE = 'unexpected key "queue" for "concurrency" section. expected one of "cancel-in-progress", "group"'


def check_queue(text):
    # Read through stdin so the path-specific ignore cannot hide another
    # queue key (including job-level, quoted, duplicate or inline keys).
    result = subprocess.run(
        ["actionlint", "-format", "{{json .}}", "-shellcheck=", "-pyflakes=", "-"],
        input=text, capture_output=True, encoding="utf-8", cwd=ROOT, timeout=20)
    errors = json.loads(result.stdout)
    lines = text.splitlines()
    if result.returncode != 1 or len(errors) != 1 or errors[0]["message"] != MESSAGE:
        raise ValueError(f"Expected only the pinned queue diagnostic, got {errors}")
    index = errors[0]["line"] - 1
    if (errors[0]["column"] != 3 or lines[index-1:index+1] !=
            ["  cancel-in-progress: false", "  queue: max"]
            or not lines.index("concurrency:") < index < lines.index("jobs:")):
        raise ValueError("Expected one top-level release queue with no cancellation")


class ReleaseQueue(unittest.TestCase):
    def test_workflow(self):
        check_queue(WORKFLOW.read_text(encoding="utf-8"))

    def test_invalid_queue_settings(self):
        text = WORKFLOW.read_text(encoding="utf-8")
        for old, new in (
            ("queue: max", "queue: single"),
            ("queue: max", "queue: max\n  queue: max"),
            ("cancel-in-progress: false", "cancel-in-progress: true"),
            ("  recovery:", "  recovery:\n    concurrency: {group: other, 'queue': max}"),
            ("queue: max", "queue: max\n  unrelated: true"),
        ):
            with self.subTest(new=new), self.assertRaises(ValueError):
                check_queue(text.replace(old, new))


if __name__ == "__main__":
    unittest.main()
