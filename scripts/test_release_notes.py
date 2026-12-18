"""Independent reader and qualification cases. Uses no credentials or release API."""
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from qualification import documents
import release_coverage as coverage
import release_notes as notes

IDENTITY = dict(sha="a"*40, base="b"*40, tag="261218raaaa", base_tag="261216rbbbb",
                built="2026-12-18T12:00:00Z")
FULL = "CHANGELOG.md"
GUIDE = "UPGRADE.md"


def sample():
    return [
        dict(id="console", title="Keep band selection", audience=["console"],
             summary="Compare bands in Spots.", reason="Avoid losing the current selection.", operator_action="none"),
        dict(id="site", title="Home page", audience=["website"], summary="See live signals.",
             reason="Preview activity.", operator_action="none"),
        dict(id="login", title="Peer login", audience=["server"], summary="Handle password prompts.",
             reason="Avoid negotiation stalls.", operator_action="recommended", recommendation="Check the link.",
             references=["ADR-0431", "TSR-0158"]),
        dict(id="logs", title="Diagnostic logs", audience=["configuration"], summary="Keep flood logs.",
             reason="Identify overactive sources.", operator_action="optional", recommendation="Protect log access.",
             configuration=[dict(file="app.yaml", setting="logging.flood_events", change="added",
                                 shipped="enabled", omitted="disabled", activation="restart")]),
        dict(id="checks", title="Test maintenance", audience=["internal"], summary="Check Telnet.",
             reason="Prevent regressions.", operator_action="none"),
    ]


class Documents(unittest.TestCase):
    def setUp(self):
        self.inputs = (sample(), {"ADR-0431": "docs/decisions/ADR-0431-dxspider-password.md",
                                  "TSR-0158": "docs/troubleshooting/TSR-0158-dxspider-login.md"}, False)
        self.docs = {name: notes.render(name, IDENTITY, *self.inputs).decode() for name in (FULL, GUIDE)}

    def test_readers(self):
        for name, text in self.docs.items():
            with self.subTest(name=name):
                for wanted in ("Check the link.", "Shipped enabled. If omitted, disabled.", "Peer login",
                               "## Technical references", "/blob/" + "a"*40 + "/docs/troubleshooting/TSR-0158"):
                    self.assertIn(wanted, text)
                self.assertLess(text.index("Check the link."), text.index("## Server"))
                for phrase in ("Deployment to ui.n2wq.com", "## Web console", "Home page", "Check Telnet."):
                    self.assertEqual(phrase in text, name == FULL)
        site = notes.render(GUIDE, IDENTITY, [sample()[1]], {}).decode()
        self.assertIn("No required node changes", site)
        self.assertNotIn("live signals", site)

    def test_packager_asset_order(self):
        supplied = IDENTITY | {"assets": list(reversed(notes.receipt.FILES))}
        for name, text in self.docs.items():
            self.assertEqual(notes.render(name, supplied, *self.inputs), text.encode())

    def test_identity(self):
        for name, text in self.docs.items():
            raw = text.encode()
            limit = raw + b"x" * (125000 - len(raw) - 1) + b"\n"
            documents.validate(name, limit, IDENTITY)
            for fault in (b"", limit + b"\n", raw + b"\xff\n", raw.replace(b"\n", b"\r\n"),
                          raw.replace(b"- Built:", b"Built:"), raw.replace(b"261216rbbbb", b"wrong"),
                          raw.replace(b"- Candidate commit:", b"Incorrect:"), raw.replace(b"- Asset:", b"File:"),
                          self.docs[GUIDE if name == FULL else FULL].encode()):
                with self.assertRaises(ValueError):
                    documents.validate(name, fault, IDENTITY)

    def test_common_omission(self):
        with patch.object(notes, "inputs", return_value=self.inputs):
            notes.verify(self.docs, IDENTITY)
            for name in self.docs:
                wrong = self.docs | {name: self.docs[name].replace("Handle password prompts.", "")}
                with self.assertRaisesRegex(ValueError, "login summary"):
                    notes.verify(wrong, IDENTITY)

    def test_targets(self):
        spec = importlib.util.spec_from_file_location("inspector", Path(__file__).with_name("test-release-package.py"))
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        argv = ["check", "--static-only", "--dir", ".", "--commit", "a"*40, "--short", "a"*12,
                "--tag", IDENTITY["tag"], "--base", "b"*40, "--base-tag", IDENTITY["base_tag"],
                "--built", IDENTITY["built"]]
        for name in self.docs:
            for index in range(4):
                reports = [(self.docs, {}) for _ in range(4)]
                reports[index] = (self.docs | {name: self.docs[name].replace("stalls", "delays")}, {})
                with (patch.object(sys, "argv", argv), patch.object(runner, "source_inventory"),
                      patch.object(runner, "inspect_archive", side_effect=reports),
                      self.assertRaisesRegex(ValueError, "common files differ")):
                    runner.main()

    def test_tsr_evidence_is_separate(self):
        checker = Path(__file__).with_name("check-troubleshooting-records.ps1").resolve()
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["git", "init", "-q", tmp], check=True, timeout=20)
            root = Path(tmp, "docs")
            (root / "troubleshooting").mkdir(parents=True)
            (root / "decisions").mkdir()
            path = "docs/troubleshooting/TSR-0001-sample.md"
            (root / "troubleshooting-log.md").write_text(
                "| TSR-0001 | Sample | Monitoring | 2026-12-18 | Test | none | " + chr(96) + path + chr(96) + " |\n")
            fence = chr(96)*3
            Path(tmp, path).write_text("Status: Monitoring\n\n## Release impact\n\n" + fence + "yaml\n"
                                       "## RCA Summary\n- Root cause: pretend\n## Fix or mitigation\n" + fence + "\n")
            result = subprocess.run(["pwsh", "-NoProfile", "-File", str(checker)], cwd=tmp, text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
            self.assertNotEqual(result.returncode, 0)
            for reason in ("RCA Summary", "missing root-cause", "missing fix/remediation"):
                self.assertIn(reason, result.stdout)

    def test_bridge(self):
        # Check the reviewed inputs directly even on an uncommitted checkout.
        changes = coverage.paths("diff", "--name-only", "-z", coverage.ANCHOR, coverage.ADOPTION)
        self.assertFalse(any(p.startswith("data/config/") for p in changes))
        for sha in coverage.BRIDGE:
            self.assertTrue(Path(coverage.MAP, sha + ".json").is_file())
        self.assertEqual(len(coverage.BRIDGE), 8)


if __name__ == "__main__":
    unittest.main()
