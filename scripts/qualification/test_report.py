"""Check distinct failures at the native-test and workflow aggregation boundaries."""

import contextlib
import hashlib
import io
import os
import sys
import json
from unittest.mock import patch
from pathlib import Path
import tempfile
import unittest

import fixtures
import qualify
import report


class EvidenceTests(unittest.TestCase):
    def test_missing_or_skipped(self):
        result = unittest.TestResult()
        with self.assertRaises(RuntimeError):
            fixtures.require_pass(result, 1)
        unittest.FunctionTestCase(lambda: self.skipTest("missing")).run(result)
        self.assertTrue(result.skipped)
        with self.assertRaises(RuntimeError):
            fixtures.require_pass(result, 1)

    def test_exact_case_required(self):
        def events(actions):
            return [json.dumps(dict(Package="dxcluster/peer", Action=action, Test=name))
                    for action, name in actions]

        start, end = ("start", None), ("pass", None)
        ran, passed = ("run", "TestRow"), ("pass", "TestRow")
        qualify.verify_events(events([start, ran, passed, end]), "dxcluster/peer", "TestRow")
        for seq in ([start, end], [start, ran, ("skip", "TestRow"), end],
                    [start, passed, end], [start, ran, passed], [start, ran, passed, passed, end]):
            with self.assertRaises(RuntimeError):
                qualify.verify_events(events(seq), "dxcluster/peer", "TestRow")

    def build(self):
        return dict(sha="a"*40, run_id="241", run_attempt="2", short="a"*12, base="b"*40,
                    base_tag="261213rbbbb", tag="261214raaaa", built="2026-12-14T01:02:03Z",
                    archives={t: f"{i:064x}" for i, t in enumerate(report.IMAGES, 1)},
                    binaries={t: str(i)*64 for i, t in enumerate(report.IMAGES, 1)})

    def test_identity(self):
        run = self.build()
        event = {k: run[k] for k in ("sha", "run_id", "run_attempt")}
        with tempfile.TemporaryDirectory() as temp, patch.object(report, "identity", return_value=event):
            path = Path(temp) / "build.json"
            path.write_text(json.dumps(run))
            self.assertEqual(report.load_identity(path), run)
            for bad in (dict(run_attempt="1"), dict(sha="c"*40), dict(tag="261214raaaa-nightly"),
                        dict(base=run["sha"]), dict(binaries={}), dict(archives=dict.fromkeys(report.IMAGES, "f"*64))):
                path.write_text(json.dumps(run | bad))
                with self.assertRaises(ValueError):
                    report.load_identity(path)

    def test_bundle(self):
        run = self.build()
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            lines = []
            for target in report.IMAGES:
                ext = "zip" if target.startswith("windows") else "tar.gz"
                path = folder / f"gocluster-{target}.{ext}"
                path.write_bytes(target.encode())
                digest = hashlib.sha256(path.read_bytes()).hexdigest()
                run["archives"][target] = digest
                lines.append(f"{digest}  {path.name}\n")
            sums = folder / "SHA256SUMS"
            lines.insert(0, f"# N2WQ/GoCluster scheduled-v1 {run['sha']} {run['tag']}\n")
            expected = (lines[0] + "".join(sorted(lines[1:], key=lambda line: line[66:]))).encode()
            report.check_bundle(folder, run, seal=True)
            self.assertEqual(sums.read_bytes(), expected)
            report.check_bundle(folder, run)
            path.write_bytes(b"swapped")
            with self.assertRaisesRegex(ValueError, "changed archive"):
                report.check_bundle(folder, run)
            sums.write_bytes(expected.replace(digest.encode(), hashlib.sha256(b"swapped").hexdigest().encode()))
            with self.assertRaisesRegex(ValueError, "incorrect checksums"):
                report.check_bundle(folder, run)

    def test_full_attempt(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            run = self.build()
            for i, (target, image) in enumerate(report.IMAGES.items(), 1):
                directory = root / f"qualification-2-{target}"
                directory.mkdir()
                path = directory / "qualification.json"
                system, native = target.split("-")
                row = dict(sha=run["sha"], run_id="241", run_attempt="2", base=run["base"], tag=run["tag"],
                           system=system, native=native, image=image, target=target,
                           image_version="20261201.1", go=report.go_version(), seconds=30,
                           checks=list(report.CHECKS), status="pass", binary_sha256=str(i) * 64,
                           archive_sha256=f"{i:064x}")
                path.write_text(json.dumps(row))
            summary, ok = report.collect(root, run, "success")
            self.assertTrue(ok, summary)
            gates = dict.fromkeys(("CI_RESULT", "RACE_RESULT", "BUILD_RESULT",
                                   "NATIVE_RESULT", "RECHECK_RESULT"), "success")
            with tempfile.TemporaryDirectory() as temp:
                # Exercise the final exit status as well as the row validator.
                env = dict(RUNNER_TEMP=temp, BUILD_RECORD=json.dumps(run), START_ATTEMPT="2",
                           GITHUB_STEP_SUMMARY=str(Path(temp) / "summary"), GITHUB_RUN_ATTEMPT="2",
                           GITHUB_SHA=run["sha"], GITHUB_RUN_ID=run["run_id"], **gates)
                with (patch.dict(os.environ, env), patch.object(sys, "argv", ["report.py"]),
                      patch.object(report, "collect", return_value=(summary, ok)),
                      contextlib.redirect_stdout(io.StringIO())):
                    self.assertEqual(report.main(), 0)
                    for key in (*gates, "START_ATTEMPT"):
                        with patch.dict(os.environ, {key: "1" if key == "START_ATTEMPT" else "failure"}):
                            self.assertEqual(report.main(), 1, key)
            for result in ("failure", "cancelled", "skipped"):
                self.assertFalse(report.collect(root, run, result)[1])
            for change in (dict(sha="b" * 40), dict(run_id="242"), dict(run_attempt="1"),
                           dict(checks=row["checks"][:-1]), dict(target="windows-amd64"),
                           dict(native="amd64"), dict(image="ubuntu-24.04"), dict(status="fail"),
                           dict(binary_sha256="1" * 64), dict(archive_sha256="f"*64),
                           dict(base="e"*40), dict(tag="261214rffff"), dict(archive_sha256="")):
                path.write_text(json.dumps(row | change))
                self.assertFalse(report.collect(root, run, "success")[1], change)
            path.write_text(json.dumps(row))
            extra = path.with_name("duplicate.json")
            extra.write_text(json.dumps(row))
            self.assertFalse(report.collect(root, run, "success")[1])
            extra.unlink()
            path.unlink()
            self.assertFalse(report.collect(root, run, "success")[1])


if __name__ == "__main__":
    unittest.main()
