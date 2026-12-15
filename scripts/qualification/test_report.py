"""Check distinct failures at the native-test and workflow aggregation boundaries."""

import json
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

    def test_full_attempt(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            run = dict(sha="a" * 40, run_id="241", run_attempt="2")
            for i, (target, image) in enumerate(report.IMAGES.items(), 1):
                directory = root / f"qualification-2-{target}"
                directory.mkdir()
                path = directory / "qualification.json"
                system, native = target.split("-")
                row = dict(run, system=system, native=native, image=image, target=target,
                           image_version="20261201.1", go=report.go_version(), seconds=30,
                           checks=list(report.CHECKS), status="pass", binary_sha256=str(i) * 64,
                           archive_sha256=f"{i:064x}")
                path.write_text(json.dumps(row))
            summary, ok = report.collect(root, run, "success")
            self.assertTrue(ok, summary)
            for result in ("failure", "cancelled", "skipped"):
                self.assertFalse(report.collect(root, run, result)[1])
            for change in (dict(sha="b" * 40), dict(run_id="242"), dict(run_attempt="1"),
                           dict(checks=row["checks"][:-1]), dict(target="windows-amd64"),
                           dict(native="amd64"), dict(image="ubuntu-24.04"), dict(status="fail"),
                           dict(binary_sha256="1" * 64), dict(archive_sha256="")):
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
