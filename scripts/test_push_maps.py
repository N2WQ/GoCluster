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
from test_commit_titles import Repository, STOCK


class MapPush(Repository):
    def setUp(self):
        super().setUp()
        self.env.update(GOWORK="off", GOENV="off", GOTOOLCHAIN="local")
        self.tool = self.repo / "cmd/codemap/main.go"
        self.tool.parent.mkdir(parents=True)
        self.tool.write_bytes(push_maps.GENERATOR.read_bytes().replace(b"\r\n", b"\n"))
        self.maps = self.repo / "docs/code-maps"
        self.maps.mkdir(parents=True)
        self.manifest = self.maps / "manifest.json"
        self.output = self.maps / "sample.md"
        self.spec = dict(id="sample", title="Sample", packages=["./example"],
                         output="docs/code-maps/sample.md")
        self.manifest.write_text(json.dumps(dict(version=1, maps=[self.spec])))
        (self.repo / "docs/decision-log.md").write_text("# Decisions\n")
        (self.repo / "go.mod").write_text("module example.org/test\n\ngo 1.22\n")
        (self.repo / "example").mkdir()
        (self.repo / "example/file.go").write_text("package example\n")
        self.call("go", "run", "./cmd/codemap", "generate", "-all")
        self.good = self.save("test: current maps")

    def save(self, message):
        self.git("add", "-A")
        self.git("commit", "-m", message)
        return self.git("rev-parse", "HEAD").decode()

    def test_force_update_uses_remote_base_and_outgoing_attributes(self):
        sample = self.repo / "example/input.txt"
        sample.write_bytes(b"old value \n")
        common = self.save("test: historic sample")
        sample.write_bytes(b"clean\n")
        remote = self.save("fix: clean sample")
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
        self.git("commit", "-m", "test: allow spaces in samples", "--only",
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
        stale = self.save("test: omitted map")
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
        self.output.unlink()
        stale = self.save("test: remove output")
        self.env["GIT_EXEC_PATH"] = str(self.root)
        record = self.repo / "record"
        for tip, before, reason in ((bad, self.good, b"bad.txt:1: trailing whitespace"),
                                    (self.good, "f" * 40, b"main whitespace check failed"),
                                    (stale, self.good, b"sample.md"),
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
