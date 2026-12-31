"""Verify hook bundle upgrades without touching the checkout's hooks."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
import install_commit_titles as installer
from test_commit_titles import STOCK


class HookRefresh(unittest.TestCase):
    def setUp(self):
        private = tempfile.TemporaryDirectory(prefix="hook refresh ")
        self.addCleanup(private.cleanup)
        self.root = Path(private.name)
        self.hooks = self.root / "hooks"
        self.state = self.hooks / installer.STATE
        self.state.mkdir(parents=True)
        # Build the previous installer's layout without invoking the new installer.
        (self.state / "commit_titles.py").write_bytes(b"# original checker\n")
        (self.state / "commit-history.txt").write_bytes(installer.BASE.read_bytes())
        saved = self.state / "original-pre-push"
        saved.write_bytes(STOCK)
        saved.chmod(0o755)
        for name, mode in (("commit-msg", "message"), ("pre-push", "push-lfs")):
            launcher = self.hooks / name
            launcher.write_bytes(installer.wrapper(mode))
            launcher.chmod(0o755)
        files = [*self.state.iterdir(), self.hooks / "commit-msg", self.hooks / "pre-push"]
        (self.state / "manifest.json").write_text(json.dumps(installer.fingerprints(files)))
        history = patch.object(installer, "require_history")
        history.start()
        self.addCleanup(history.stop)

    def snapshot(self):
        return {p.relative_to(self.hooks): (p.read_bytes(), p.stat().st_mode)
                for p in self.hooks.rglob("*") if p.is_file()}

    def test_upgrade_status_and_lfs_restoration(self):
        with self.assertRaisesRegex(ValueError, "legacy installation"):
            installer.status(self.hooks)
        old = self.snapshot()
        installer.refresh(self.hooks)
        new = self.snapshot()
        for key in (Path("commit-msg"), Path("pre-push"), Path(installer.STATE, "original-pre-push")):
            self.assertEqual(old[key], new[key])
        for name in ("push_maps.py", "command_fixture_process.py", "codemap.go"):
            self.assertEqual((self.state / name).read_bytes(), installer.SOURCES[name].read_bytes())
        generator = self.root / "main.go"
        lf = (self.state / "codemap.go").read_bytes().replace(b"\r\n", b"\n")
        with patch.dict(installer.SOURCES, {"codemap.go": generator}):
            for ending in (b"\n", b"\r\n"):
                generator.write_bytes(lf.replace(b"\n", ending))
                installer.status(self.hooks)
            generator.write_bytes(lf + b"// changed\n")
            with self.assertRaisesRegex(ValueError, "differs for codemap.go"):
                installer.status(self.hooks)
            installer.refresh(self.hooks)
            installer.status(self.hooks)
        installer.remove(self.hooks)
        self.assertEqual(self.snapshot(), {Path("pre-push"): old[Path(installer.STATE, "original-pre-push")]})

    def test_failed_publication_restores_verified_legacy_bundle(self):
        before = self.snapshot()
        with patch.object(installer, "status", side_effect=OSError("verification failed")):
            with self.assertRaisesRegex(OSError, "verification failed"):
                installer.refresh(self.hooks)
        self.assertEqual(before, self.snapshot())
        installer.inspect_install(self.hooks)
        self.assertFalse((self.hooks / installer.PREVIOUS).exists())

    def test_map_bundle_rollback_upgrade_and_lfs_removal(self):
        for name in ("push_maps.py", "command_fixture_process.py", "codemap.go"):
            (self.state / name).write_bytes(installer.SOURCES[name].read_bytes())
        manifest = self.state / "manifest.json"
        files = [p for p in self.state.iterdir() if p != manifest]
        files.extend(self.hooks / name for name in ("commit-msg", "pre-push"))
        manifest.write_text(json.dumps(installer.fingerprints(files)))
        with self.assertRaisesRegex(ValueError, "enable release coverage"):
            installer.status(self.hooks)
        before = self.snapshot()
        with patch.object(installer, "status", side_effect=OSError("verification failed")):
            with self.assertRaisesRegex(OSError, "verification failed"):
                installer.refresh(self.hooks)
        self.assertEqual(self.snapshot(), before)
        installer.refresh(self.hooks)
        installer.status(self.hooks)
        for name in ("push_release.py", "release_coverage.py", "impact-main.go",
                     "impact-entry.go", "release.mod", "release.sum"):
            self.assertEqual((self.state / name).read_bytes(), installer.SOURCES[name].read_bytes())
        installer.remove(self.hooks)
        self.assertEqual(self.snapshot(), {Path("pre-push"): before[Path(installer.STATE, "original-pre-push")]})

    def test_modified_installation_is_preserved(self):
        installer.refresh(self.hooks)
        (self.state / "codemap.go").write_bytes(b"unverified\n")
        before = self.snapshot()
        for action in (installer.refresh, installer.status, installer.remove):
            with self.assertRaisesRegex(ValueError, "modified installation"):
                action(self.hooks)
            self.assertEqual(before, self.snapshot())

    def test_interrupted_refresh_keeps_recovery_copy(self):
        backup = self.hooks / installer.PREVIOUS
        backup.mkdir()
        (backup / "original-pre-push").write_bytes(STOCK)
        before = self.snapshot()
        with self.assertRaisesRegex(ValueError, "interrupted refresh"):
            installer.refresh(self.hooks)
        self.assertEqual(before, self.snapshot())


if __name__ == "__main__":
    unittest.main(verbosity=2)
