"""Real, local-only main updates. Run with the repository Go toolchain."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest
from unittest.mock import patch

import push_maps
import release_coverage
from test_commit_titles import Repository, STOCK
from test_release_coverage import note


class MapPush(Repository):
    def setUp(self):
        super().setUp()
        self.env.update(GOWORK="off", GOENV="off", GOTOOLCHAIN="local")
        # Give the synthetic history its own adoption boundary without any
        # bypass in the installed hook. Go and the release parser are real.
        self.copy_install_sources(self.repo)
        policy = self.repo / "scripts/release_coverage.py"
        anchor = self.git("rev-parse", "HEAD").decode()
        policy.write_text(policy.read_text().replace(release_coverage.ANCHOR, anchor))
        self.tool = self.repo / "cmd/codemap/main.go"
        self.tool.write_bytes(push_maps.GENERATOR.read_bytes().replace(b"\r\n", b"\n"))
        self.maps = self.repo / "docs/code-maps"
        self.maps.mkdir(parents=True)
        self.manifest = self.maps / "manifest.json"
        self.output = self.maps / "sample.md"
        self.spec = dict(id="sample", title="Sample", packages=["./example"],
                         output="docs/code-maps/sample.md")
        self.manifest.write_text(json.dumps(dict(version=1, maps=[self.spec])))
        (self.repo / "docs/decision-log.md").write_text("# Decisions\n")
        (self.repo / "go.mod").write_bytes(b"module example.org/test\n\ngo 1.23\n\nrequire gopkg.in/yaml.v3 v3.0.1\n")
        (self.repo / "example").mkdir()
        (self.repo / "example/file.go").write_text("package example\n")
        self.call("go", "run", "./cmd/codemap", "generate", "-all")
        with patch.dict(self.env, GIT_COMMITTER_DATE="2001-01-01T00:00:00Z"):
            self.good = self.save("test: current maps")
        self.git("tag", "261201r" + self.good[-4:], self.good)

    def save(self, message):
        self.git("add", "-A")
        self.git("commit", "-m", message)
        return self.git("rev-parse", "HEAD").decode()

    def add_note(self, key):
        for path, text in note(key).items():
            target = self.repo / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(text.encode())

    def test_release_omission_already_on_remote_requires_committed_mapping(self):
        self.manage("install")
        (self.repo / "data.txt").write_bytes(b"new data\n")
        missing = self.save("data: refresh")
        self.git("push", "origin", "main")  # Creation has no advertised old tip.
        self.add_note("unrelated")
        later = self.save("docs: cover another change")
        self.add_note("refresh")
        correction = self.repo / release_coverage.MAP / (missing + ".json")
        correction.parent.mkdir(parents=True)
        correction.write_bytes(b'["refresh"]\n')
        self.git("add", "docs")
        reason = missing + ": missing Release-Impact trailer or entry"
        self.git("push", "origin", "main", "HEAD:refs/heads/other", fail=reason)
        self.assertEqual(self.git("ls-remote", "origin"), (missing + "\trefs/heads/main").encode())
        fixed = self.save("docs: cover the earlier data refresh")
        # HEAD now passes, and even has a newer local tag. An explicit push
        # of the earlier tree must still choose its own reachable baseline.
        newer = "261202r" + fixed[-4:]
        with patch.dict(self.env, GIT_COMMITTER_DATE="2001-01-02T00:00:00Z"):
            self.git("tag", "-a", "-m", "newer release", newer, fixed)
        self.assertEqual(self.git("tag", "--merged", "HEAD", "--sort=-creatordate").splitlines()[0], newer.encode())
        self.git("replace", later, self.good)
        # Replacement also changes Git's own ancestry check. Force in this
        # disposable repository so the original object reaches pre-push.
        self.git("push", "--force", "origin", later + ":refs/heads/main", fail=reason)
        self.git("replace", "-d", later)
        self.git("tag", "-d", newer)
        linked = self.root / "uncovered"
        self.git("worktree", "add", "--detach", linked, later)
        (linked / "scripts/release_coverage.py").write_bytes(b"raise SystemExit(1)\n")
        (linked / "cmd/release_impact/main.go").write_bytes(b"broken\n")
        self.env.update(GOFLAGS="-bad-flag", GOWORK="invalid")
        self.git("push", "origin", fixed + ":refs/heads/main", cwd=linked)
        self.assertEqual(self.git("ls-remote", "origin", "main").split()[0], fixed.encode())
        self.git("push", "--force", "origin", later + ":refs/heads/main", fail=reason)
        self.assertEqual(self.git("ls-remote", "origin", "main").split()[0], fixed.encode())

    def test_invalid_trailer_and_stale_parser(self):
        self.git("push", "origin", "main")
        self.manage("install")
        (self.repo / "data.txt").write_bytes(b"new data\n")
        bad = self.save("data: refresh\n\nRelease-Impact: unknown")
        # Prove this override hides the trailer in the ordinary checkout.
        # The hook must still see and reject the unknown ID.
        self.git("config", "trailer.separators", "!")
        self.assertEqual(self.git("show", "-s", "--format=%(trailers:key=Release-Impact,valueonly)", bad), b"")
        self.git("push", "origin", "main", fail=bad + ": unknown or stale impact")
        self.git("switch", "--detach", self.good)
        self.add_note("parser")
        (self.repo / "cmd/release_impact/main.go").write_bytes(b"invalid Go source\n")
        self.save("test: change the parser")
        self.git("push", "origin", "HEAD:refs/heads/main", fail="main.go differs from the installed copy")
        self.assertEqual(self.git("ls-remote", "origin", "main").split()[0], self.good.encode())

    def test_release_input_and_offline_dependency_fail_closed(self):
        self.manage("install")
        check = self.hooks / "gocluster-titles/push_release.py"
        large = self.repo / "docs/release/entries/large.yaml"
        large.parent.mkdir(parents=True)
        large.write_bytes(b"x" * (524288 + 1))
        tip = self.save("docs: oversized release entry")
        self.call(sys.executable, "-I", "-B", check, tip, fail="oversized input docs/release/entries/large.yaml")
        # A missing module must not fall back to the normal checkout or go
        # online. Install the private fixture with an unavailable version.
        mod = self.repo / "go.mod"
        mod.write_bytes(mod.read_bytes().replace(b"v3.0.1", b"v3.999.999"))
        self.manage("refresh")
        self.call(sys.executable, "-I", "-B", check, self.good, fail="offline Go module cache")

    def test_force_update_uses_remote_base_and_outgoing_attributes(self):
        sample = self.repo / "example/input.txt"
        sample.write_bytes(b"old value \n")
        self.add_note("samples")
        common = self.save("test: historic sample")
        sample.write_bytes(b"clean\n")
        remote = self.save("fix: clean sample\n\nRelease-Impact: samples")
        self.git("push", "origin", "main")
        self.manage("install")
        linked = self.root / "old checkout"
        self.git("worktree", "add", "--detach", linked, common)
        self.git("commit", "--allow-empty", "-m", "test: diverge", cwd=linked)
        bad = self.git("rev-parse", "HEAD", cwd=linked).decode()
        # The merge base already has the space. Only the advertised tip lacks it.
        (linked / ".gitattributes").write_bytes(b"*.txt -whitespace\n")
        self.git("add", ".gitattributes", cwd=linked)
        self.git("push", "--force", "origin", bad + ":refs/heads/main",
                 cwd=linked, fail="input.txt:1: trailing whitespace")
        self.assertEqual(self.git("ls-remote", "origin", "main").split()[0], remote.encode())
        # Conversely, the outgoing tree may have a real nested exception.
        (linked / "example/.gitattributes").write_bytes(b"*.txt -whitespace\n")
        self.git("add", "example/.gitattributes", cwd=linked)
        self.git("commit", "-m", "test: allow spaces in samples\n\nRelease-Impact: samples", "--only",
                 "example/.gitattributes", cwd=linked)
        good = self.git("rev-parse", "HEAD", cwd=linked).decode()
        (self.repo / ".git/info").mkdir(exist_ok=True)
        (self.repo / ".git/info/attributes").write_bytes(b"*.txt whitespace\n")
        self.git("push", "--force", "origin", good + ":refs/heads/main")
        self.assertEqual(self.git("ls-remote", "origin", "main").split()[0], good.encode())

    def test_tip_is_independent_of_checkout_and_index(self):
        self.manage("install")
        linked = self.root / "linked"
        self.git("worktree", "add", "--detach", linked, self.good)
        # Commit LF on Windows too so the range reaches the stale-map check.
        (self.repo / "example/new_test.go").write_bytes(b"package example\n")
        stale = self.save("test: omitted map\n\nRelease-Impact: tests")
        self.call("go", "run", "./cmd/codemap", "generate", "-all")
        self.git("add", "docs")
        self.git("push", "origin", "HEAD:refs/heads/main", fail="STALE docs/code-maps/sample.md")
        self.git("push", "origin", "HEAD:refs/heads/topic", "HEAD:refs/tags/old")
        self.git("push", "origin", ":refs/tags/old")
        self.output.write_text("dirty\n")
        self.git("push", "origin", self.good + ":refs/heads/main")
        self.assertEqual(self.output.read_text(), "dirty\n")
        self.assertEqual(self.git("diff", "--cached", "--name-only"), b"docs/code-maps/sample.md")
        self.git("push", "--force", "origin", stale + ":refs/heads/main", "HEAD:refs/heads/other",
                 cwd=linked, fail="STALE docs/code-maps/sample.md")
        self.assertEqual(self.git("ls-remote", "origin", "refs/heads/main").split()[0], self.good.encode())
        self.assertEqual(self.git("ls-remote", "origin", "refs/heads/other"), b"")
        self.git("restore", "docs")
        self.git("commit", "-m", "docs: restore generated map")
        self.git("commit", "--allow-empty", "-m", "test: side", cwd=linked)
        self.git("merge", "-m", "merge: include side", self.git("rev-parse", "HEAD", cwd=linked).decode())
        self.git("push", "origin", "main")
        self.git("push", "--force", "origin", self.good + ":refs/heads/main")
        self.git("push", "origin", ":refs/heads/main")

    def test_inputs_fail_closed(self):
        self.manage("install")
        for name, value, reason in (
                ("docs/code-maps/manifest.json", '{"version":1,"maps":[]}', "empty code map"),
                ("docs/code-maps/manifest.json", json.dumps(dict(version=1, maps=[
                    dict(self.spec, packages=["-exec=bad"])])), "invalid mapped package"),
                ("docs/code-maps/manifest.json", json.dumps(dict(version=1, maps=[
                    dict(self.spec, output="docs/code-maps/../../other.md")])), "unsafe snapshot path"),
                ("docs/decision-log.md", "|ADR-1234|a|b|c|d|e|f|`../outside`|\n", "unsafe snapshot path"),
                ("docs/decision-log.md", "|ADR-1234|a|b|c|d|e|f|`docs/missing.md`|\n", "missing decision"),
                ("go.mod", "module example.org/test\nreplace example.org/mod => ../outside\n",
                 "invalid local module replacement"),
                ("cmd/codemap/main.go", "package main\nfunc main() {}\n", "generator differs"),
                ("cmd/codemap/extra.go", "package main\n", "generator differs"),
                ("docs/code-maps/sample.md", None, "sample.md")):
            with self.subTest(name=name, reason=reason):
                path = self.repo / name
                if value is None:
                    path.unlink()
                else:
                    path.write_text(value)
                self.save("test: invalid input")
                self.git("push", "origin", "main", fail=reason)
                self.git("reset", "--hard", self.good)
        self.git("mv", "docs/code-maps/sample.md", "docs/code-maps/interim.md")
        self.git("mv", "docs/code-maps/interim.md", "docs/code-maps/Sample.md")
        self.git("commit", "-m", "test: change case only")
        self.git("push", "origin", "main", fail="missing committed map: docs/code-maps/sample.md")
        self.git("reset", "--hard", self.good)
        files = set(self.git("ls-files").decode().splitlines())
        with patch.object(push_maps.shutil, "which", return_value=None), \
                patch.object(push_maps, "snapshot", return_value=(files, {"example"})):
            with self.assertRaisesRegex(ValueError, "toolchain missing"):
                push_maps.worker(self.repo, self.good)
            files.remove("go.mod")
            with self.assertRaisesRegex(ValueError, "missing committed input: go.mod"):
                push_maps.worker(self.repo, self.good)

    def test_lfs_only_after_main_validation(self):
        hook = self.hooks / "pre-push"
        hook.write_bytes(STOCK)
        hook.chmod(0o755)
        self.manage("install")
        fake = self.root / "git-lfs"
        fake.write_bytes(b'#!/bin/sh\nprintf "%s\\n" "$@" >> record\ncat >> record\nexit 17\n')
        fake.chmod(0o755)
        (self.repo / "bad.txt").write_bytes(b"first\r" + b"a" * 65536 + b" \n")
        bad = self.save("test: incorrect whitespace")
        (self.repo / "bad.txt").unlink()
        uncovered = self.save("test: remove sample without covering its history")
        self.output.unlink()
        stale = self.save("test: remove output")
        self.env["GIT_EXEC_PATH"] = str(self.root)
        record = self.repo / "record"
        for tip, before, reason in ((bad, self.good, b"bad.txt:1: trailing whitespace"),
                                    (self.good, "f" * 40, b"main whitespace check failed"),
                                    (stale, self.good, b"sample.md"),
                                    (uncovered, self.good, bad.encode() + b": missing Release-Impact"),
                                    (self.good, bad, None)):
            payload = (f"main {tip} refs/heads/main {before}\n"
                       f"(delete) {'0'*40} refs/heads/old {stale}\n").encode()
            (self.repo / "refs.txt").write_bytes(payload)
            args = ["git", "hook", "run", "pre-push", "--to-stdin=refs.txt", "--", "origin", "url path"]
            if os.name != "nt":
                args = [hook, "origin", "url path"]
            result = subprocess.run(args, cwd=self.repo, env=self.env, input=payload, capture_output=True)
            if reason:
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stderr)
                self.assertNotIn(b"a" * 256, result.stderr)
                self.assertFalse(record.exists())
            else:
                self.assertEqual(result.returncode, 17, result.stderr)
                self.assertEqual(record.read_bytes(), b"pre-push\norigin\nurl path\n" + payload)

    def test_timeout_retires_descendant(self):
        started, late = self.root / "started", self.root / "late"
        child = (f"import pathlib,time; pathlib.Path({str(started)!r}).touch(); "
                 f"time.sleep(3); pathlib.Path({str(late)!r}).touch()")
        parent = f"import subprocess,sys,time; subprocess.Popen([sys.executable,'-c',{child!r}]); time.sleep(10)"
        with self.assertRaises(subprocess.TimeoutExpired):
            push_maps.supervise([sys.executable, "-c", parent], 2)
        self.assertTrue(started.exists())
        time.sleep(3.1)
        self.assertFalse(late.exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
