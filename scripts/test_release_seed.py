"""Audit the original retrospective window offline, even after GitHub removes tags."""

from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]
SEED = ROOT / "docs/release/seed"
# Snapshot of public release IDs/times joined with peeled remote tag identities,
# verified 2026-12-18. Pin only this window so later bridge additions can follow.
INDEX = "ae74b0164eb645155254637d1229bdc97e2e14bf90f1bbaec332b72d871dbcc0"
COVERAGE = "46eab24fae0520f644d8c90f556ae454303486a810818c2756175fbb78ebfeac"
DOCUMENTS = "76aeedf9a4cfd536bd371a47ed2143e67a581b3353e7df81cc3fff61cd1cb679"


def git(*args):
    return subprocess.check_output(
        ["git", *args], cwd=ROOT, timeout=60, text=True, encoding="utf-8"
    ).splitlines()


def digest(obj):
    return sha256((json.dumps(obj, indent=2) + "\n").encode()).hexdigest()


class ReleaseSeed(unittest.TestCase):
    def test_published_window(self):
        rows = json.loads((SEED / "index.json").read_bytes())[:12]
        self.assertEqual(digest(rows), INDEX)
        evidence = json.loads((SEED / "coverage.json").read_bytes())
        self.assertEqual(digest({r["tag"]: evidence[r["tag"]] for r in rows}), COVERAGE)
        latest = datetime.fromisoformat("2026-12-18T09:04:54+00:00")
        when = latest - timedelta(days=30)
        prior = None
        seen = set()
        changed = 0
        docs = {}
        for row in rows:
            tag, sha, base = row["tag"], row["sha"], row["base"]
            with self.subTest(tag=tag):
                if prior:
                    self.assertEqual((row["base_tag"], base), (prior["tag"], prior["sha"]))
                prior = row
                published = datetime.fromisoformat(row["published_at"].replace("Z", "+00:00"))
                self.assertLess(when, published)
                when = published
                git("merge-base", "--is-ancestor", base, sha)
                commits = set(git("rev-list", base + ".." + sha))
                self.assertFalse(commits & seen)
                seen.update(commits)
                audit = evidence[tag]
                self.assertCountEqual(audit["commits"], commits)
                groups = audit["classification"]
                self.assertCountEqual([s for ids in groups.values() for s in ids], commits)
                self.assertCountEqual(groups.get("Integration", []),
                                      git("rev-list", "--merges", base + ".." + sha))
                paths = git("diff", "--no-renames", "--name-only", base, sha, "--",
                            "data/config/*.yaml", "data/config/*.yml")
                self.assertCountEqual(audit["yaml"], paths)
                changed += len(paths)
                for name in ("CHANGELOG.md", "UPGRADE.md", "CONFIG-DIFF.md"):
                    docs[tag, name] = (SEED / tag / name).read_text(encoding="utf-8")
                appendix = docs[tag, "CONFIG-DIFF.md"]
                self.assertCountEqual(re.findall(r"^## (.+)$", appendix, re.M), paths)
                candidates = set(git("ls-tree", "-r", "--name-only", sha, "docs"))
                for name in ("CHANGELOG.md", "UPGRADE.md"):
                    report = docs[tag, name]
                    self.assertLessEqual(len(report.encode()), 125000)
                    self.assertIn("Retrospective", report)
                    self.assertIn("## Technical references", report)
                    self.assertIn(f"https://github.com/N2WQ/GoCluster/compare/{base}...{sha}", report)
                    for url in re.findall(r"\]\(([^)]+)\)", report):
                        if "/compare/" not in url:
                            prefix = f"https://github.com/N2WQ/GoCluster/blob/{sha}/"
                            self.assertTrue(url.startswith(prefix), url)
                            self.assertIn(url[len(prefix):], candidates)
                upgrade = docs[tag, "UPGRADE.md"]
                self.assertNotRegex(upgrade, r"## (Web console|Website|Internal engineering)")
                for group in ("Website", "Web console"):
                    if group in groups:
                        self.assertIn("## " + group, docs[tag, "CHANGELOG.md"])
                        self.assertIn("Deployment to ui.n2wq.com", docs[tag, "CHANGELOG.md"])
        self.assertEqual((len(seen), changed, when), (295, 36, latest))
        for name in ("CHANGELOG.md", "UPGRADE.md"):
            newest = docs["261218r314b", name]
            for phrase in ("Omission disables the log", "cw_agreement_enabled: false", "TSR-0160"):
                self.assertIn(phrase, newest)
        # Read text using universal newlines, matching history publication on Windows.
        actual = sha256()
        for key in sorted(docs):
            actual.update(docs[key].encode() + b"\0")
        self.assertEqual(actual.hexdigest(), DOCUMENTS)


if __name__ == "__main__":
    unittest.main()

