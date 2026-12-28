"""Exercise the actual Git DAG and the Go parser in disposable repositories."""

import contextlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import release_coverage as coverage


def git(*args, success=True):
    cmd = ["git", "-c", "core.hooksPath=disabled-hooks", "-c", "commit.gpgSign=false", *args]
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=30)
    if (result.returncode == 0) != success:
        raise AssertionError((args, result.stdout, result.stderr))
    return result.stdout.strip()


def write(name, text):
    path = Path(name)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf8")


def commit(files, *ids):
    for path, text in files.items():
        write(path, text)
    git("add", "-A")
    trailers = "\n".join("Release-Impact: " + key for key in ids)
    git("commit", "-q", "-m", "test(release): exercise change coverage\n\n" + trailers)
    return git("rev-parse", "HEAD")


def note(key, fields=""):
    return {
        coverage.ENTRY + key + ".yaml": (
            f"id: {key}\ntitle: Change login\naudience: [server]\nsummary: Answer the peer.\n"
            "reason: Avoid a stalled connection.\noperator_action: none\n" + fields
        )
    }


class CoverageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # Use the real parser once built. The fixture repositories themselves
        # contain only the inputs relevant to each release comparison.
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        helper = str(Path(tmp.name) / "impact.exe")
        subprocess.run(["go", "build", "-o", helper, "./cmd/release_impact"], check=True,
                       cwd=Path(__file__).resolve().parents[1], env=dict(os.environ, CGO_ENABLED="0"), timeout=180)
        original = subprocess.run

        def local(command, *args, **kwargs):
            if command == ["go", "run", "./cmd/release_impact"]:
                command = [helper]
            return original(command, *args, **kwargs)

        cls.enterClassContext(patch.object(subprocess, "run", local))

    def setUp(self):
        self.enterContext(contextlib.chdir(self.enterContext(tempfile.TemporaryDirectory())))
        git("init", "-q", "-b", "main")
        git("config", "user.name", "Release tests")
        git("config", "user.email", "release@example.invalid")
        self.base = commit({"peer/login.go": "base\n"})

    def outcomes(self, *args):
        entries, _ = coverage.cover(self.base, *(args or ("HEAD",)))
        return [item["id"] for item in entries]

    def test_routine_work(self):
        for text in ("First", "Second"):
            commit({"cloudflare/gocluster-site/site/index.html": text}, "site-copy")
        commit({"peer/login_test.go": "test", "AGENTS.md": "shared instructions"}, "tests", "agent-docs")
        commit({"docs/code-maps/sample.md": "generated"})
        self.assertCountEqual(self.outcomes(), ["site-copy", "tests", "agent-docs"])
        write("peer/login.go", "unexpected production change")
        with self.assertRaisesRegex(ValueError, "login.go"):
            self.outcomes("worktree", ["site-copy", "tests", "agent-docs"])

    def test_commit_correction_and_omission(self):
        sha = commit({"peer/login.go": "first"})
        with self.assertRaisesRegex(ValueError, sha):
            self.outcomes()
        commit({**note("login"), coverage.MAP + sha + ".json": json.dumps(["login"])}, "login")
        self.assertEqual(self.outcomes(), ["login"])
        missing = commit({"peer/login.go": "second"})
        with self.assertRaisesRegex(ValueError, missing):
            self.outcomes()

    def test_supersession_and_freeze(self):
        commit({**note("login"), "peer/login.go": "first"})
        tip = commit({**note("later", "supersedes: [login]\n"), "peer/login.go": "second"})
        self.assertEqual(self.outcomes(), ["later"])
        self.base = tip
        commit(note("later", "impact: Rewritten.\n"))
        with self.assertRaisesRegex(ValueError, "published"):
            self.outcomes()

    def test_bad_trailer_correction(self):
        sha = commit({"peer/login.go": "fix"}, "typo_id")
        commit({**note("login"), coverage.MAP + sha + ".json": json.dumps(["login"])})
        self.assertEqual(self.outcomes(), ["login"])

    def test_required_action_cannot_vanish(self):
        old = dict(audience=["server"], references=["ADR-0431"], operator_action="required")
        new = dict(old, supersedes=["old"])
        for change in (dict(audience=["internal"]), dict(references=[]), dict(operator_action="none")):
            with self.assertRaisesRegex(ValueError, "lost"):
                coverage.superseded({"old", "new"}, {"old": old, "new": new | change})

    def test_exact_revert(self):
        original = commit({**note("login"), "peer/login.go": "new"})
        git("revert", "--no-edit", original)
        self.assertEqual(self.outcomes(), [])
        commit({"peer/login.go": "new again"})
        with self.assertRaisesRegex(ValueError, "missing Release-Impact"):
            self.outcomes()

    def test_stale(self):
        self.base = commit({**note("old"), "peer/login.go": "first"})
        commit({"peer/login.go": "second"}, "old")
        with self.assertRaisesRegex(ValueError, "stale|published|unknown"):
            self.outcomes()

    def test_merge_resolution(self):
        git("switch", "-qc", "topic")
        commit({**note("login"), "peer/login.go": "topic\n"})
        git("switch", "-q", "main")
        commit({**note("second"), "peer/login.go": "main\n"})
        git("merge", "--no-edit", "topic", success=False)
        resolution = commit({"peer/login.go": "new resolution\n"})
        with self.assertRaisesRegex(ValueError, resolution):
            self.outcomes()

    def test_one_adr_with_monitoring_tsr(self):
        adr = "docs/decisions/ADR-0431-dxspider-password.md"
        tsr = "docs/troubleshooting/TSR-0158-dxspider-login.md"
        body = next(iter(note("peer-prompts", "references: [TSR-0158]\n").values()))
        commit({
            "peer/login.go": "fix password prompt",
            adr: "- Status: Accepted\n\n## Release impact\n\n```yaml\n" + body + "```\n",
            tsr: "Status: Monitoring\n\n## RCA Summary\nPrivate incident evidence.\n",
        })
        commit({"peer/login_test.go": "same outcome"}, "peer-prompts")
        entries, refs = coverage.cover(self.base, "HEAD")
        self.assertEqual(len(entries), 1)
        self.assertCountEqual(entries[0]["references"], ["ADR-0431", "TSR-0158"])
        self.assertEqual(refs["ADR-0431"], adr)
        self.assertNotIn("Private", json.dumps(entries))
        write(adr, Path(adr).read_text(encoding="utf8").replace("Accepted", "Proposed"))
        with self.assertRaisesRegex(ValueError, "unaccepted"):
            self.outcomes("worktree", ["peer-prompts"])

    def test_site_copy_covers_llms_and_page_edits(self):
        site = "cloudflare/gocluster-site/site/"
        write(site + "llms.txt", "New wording")
        self.assertEqual(self.outcomes("worktree", ["site-copy"]), ["site-copy"])
        commit({site + name: "Updated guidance" for name in (
            "llms.txt", "features/index.html", "node-operators/index.html", "sondaml/index.html", "sitemap.xml",
        )}, "site-copy")
        self.assertEqual(self.outcomes(), ["site-copy"])

    def test_llms_requires_website_coverage(self):
        path = "cloudflare/gocluster-site/site/llms.txt"
        write(path, "New wording")
        with self.assertRaisesRegex(ValueError, "missing Release-Impact"):
            self.outcomes("worktree")
        with self.assertRaises(ValueError) as error:
            self.outcomes("worktree", ["tests"])
        self.assertEqual(str(error.exception), f"worktree: outcome does not cover {path}")
        commit({coverage.ENTRY + "site-guide.yaml": (
            "id: site-guide\ntitle: Site guide\naudience: [website]\nsummary: Explain path ratings.\n"
            "reason: Clarify the bands in use.\noperator_action: none\n"
        )})
        self.assertEqual(self.outcomes(), ["site-guide"])

    def test_site_copy_rejects_unrelated_files_alongside_llms(self):
        site = "cloudflare/gocluster-site/site/"
        write(site + "llms.txt", "New wording")
        for path in (site + "robots.txt", site + "other.txt", site + "nested/llms.txt",
                     site + "app.js", "cloudflare/gocluster-pilot/site/index.html"):
            with self.subTest(path=path):
                write(path, "unrelated change")
                with self.assertRaises(ValueError) as error:
                    self.outcomes("worktree", ["site-copy"])
                self.assertEqual(str(error.exception), f"worktree: outcome does not cover {path}")
            Path(path).unlink()

    def test_yaml_requires_all_keys(self):
        fields = ("configuration:\n  - file: app.yaml\n    setting: logging.flood_events\n"
                  "    change: added\n    shipped: 'true'\n    omitted: 'false'\n    activation: restart\n")
        config = "logging:\n  flood_events:\n    enabled: true\n    retention_days: 7\n"
        path = "data/config/app.yaml"
        commit({**note("diagnostics", fields), path: config})
        self.assertEqual(self.outcomes(), ["diagnostics"])
        commit({path: config + "other: false\n"}, "diagnostics")
        with self.assertRaisesRegex(ValueError, "other"):
            self.outcomes()


if __name__ == "__main__":
    unittest.main()
