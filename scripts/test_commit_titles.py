"""Behavior tests with private repositories, worktrees and a local bare remote."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
import commit_titles as policy
import install_commit_titles as installer
from install_commit_titles import CHECKER, LFS_HASH

STOCK = br'''#!/bin/sh
command -v git-lfs >/dev/null 2>&1 || { printf >&2 "\n%s\n\n" "This repository is configured for Git LFS but 'git-lfs' was not found on your path. If you no longer wish to use Git LFS, remove this hook by deleting the 'pre-push' file in the hooks directory (set by 'core.hookspath'; usually '.git/hooks')."; exit 2; }
git lfs pre-push "$@"
'''


class Repository(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="titles test ")
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.repo = self.root / "local"
        self.repo.mkdir()
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
                        GIT_AUTHOR_NAME="Fixture", GIT_AUTHOR_EMAIL="test@example.org",
                        GIT_COMMITTER_NAME="Fixture", GIT_COMMITTER_EMAIL="test@example.org")
        self.git("init", "-q", "-b", "main")
        self.git("commit", "--allow-empty", "-m", "chore: start")
        self.origin = self.root / "remote.git"
        # These minimal history fixtures run before Go is installed in CI.
        # test_push_maps.py owns actual main publication with a Go module.
        self.git("init", "--bare", "-q", "-b", "topic", self.origin)
        self.git("remote", "add", "origin", self.origin)
        self.hooks = self.repo / ".git/hooks"
        self.hooks.mkdir(exist_ok=True)
        self.cli = CHECKER
        self.installer = CHECKER.with_name("install_commit_titles.py")

    def call(self, *args, fail=None, cwd=None, data=b""):
        p = subprocess.run(args, cwd=cwd or self.repo, env=self.env, input=data,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if fail is None:
            self.assertEqual(p.returncode, 0, (args, p.stderr))
        else:
            self.assertNotEqual(p.returncode, 0, args)
            self.assertIn(fail.encode(), p.stderr)
        return p.stdout.strip()

    def git(self, *args, **kwargs):
        return self.call("git", *args, **kwargs)

    def manage(self, action, **kwargs):
        return self.call(sys.executable, "-B", self.installer, action, **kwargs)

    def check(self, *args, **kwargs):
        return self.call(sys.executable, "-B", self.cli, *args, **kwargs)


class Titles(Repository):
    def test_main_range_rejected_before_maps(self):
        # Start with an existing remote branch, as in a normal push to main.
        self.git("push", "origin", "main")
        base = self.git("rev-parse", "HEAD")
        self.manage("install")
        script = self.repo / "new.py"
        script.write_bytes(b"if True: \n    pass\n\n")
        self.git("add", "new.py")
        self.git("commit", "-m", "test: add script")
        self.git("commit", "--allow-empty", "-m", "test: clean last commit")
        tip = self.git("rev-parse", "HEAD")
        script.write_bytes(b"pass\n")
        self.git("add", "new.py")
        args = ["push", "origin", "main", "HEAD:refs/heads/other"]
        self.git(*args, fail="new.py:1: trailing whitespace")
        # The default user attributes file is independent of global gitconfig.
        user = self.root / "xdg"
        (user / "git").mkdir(parents=True)
        (user / "git/attributes").write_bytes(b"*.py -whitespace\n")
        self.env["XDG_CONFIG_HOME"] = str(user)
        self.assertEqual(self.git("check-attr", "whitespace", "new.py"), b"new.py: whitespace: unset")
        self.git("diff", "--check", base.decode(), tip.decode(), "--")
        self.git(*args, fail="new.py:1: trailing whitespace")
        # Local overrides and even a replacement object cannot hide the addition.
        (self.repo / ".git/info").mkdir(exist_ok=True)
        (self.repo / ".git/info/attributes").write_bytes(b"*.py -whitespace\n")
        self.git("replace", "HEAD", base.decode())
        self.git("-c", "core.whitespace=-trailing-space", *args, "--force",
                 fail="new.py:3: new blank line at EOF")
        self.assertEqual(self.git("ls-remote", "origin"), base + b"\trefs/heads/main")
        self.assertEqual(self.git("rev-parse", "HEAD"), tip)
        self.assertEqual(self.git("show", ":new.py"), b"pass")
        self.git("replace", "-d", "HEAD")
        self.git("commit", "-m", "fix: repair before publication")
        # This minimal repo has no map inputs. A repaired range must reach maps.
        self.git(*args, fail="Code maps:")

    def test_syntax(self):
        for title in ("fix: restore", "feat(prop_loro)!: adapt", "data(ised): refresh"):
            self.assertTrue(policy.valid(title.encode()))
        for title in ("", "Fix: bad", "fix(): bad", "fix: ", "fix:  ", "fix:no", "fix: ok\nbad"):
            self.assertFalse(policy.valid(title.encode()))
        self.check("title", "fix: restore")
        self.check("title", "plain text", fail="expected")
        self.check("history", "nonexistent", fail="revision")
        grafts = self.repo / ".git/info/grafts"
        grafts.parent.mkdir(exist_ok=True)
        grafts.write_bytes(self.git("rev-parse", "HEAD") + b"\n")
        self.check("history", fail="grafted")

    def test_hooks(self):
        linked = self.root / "old linked tree"
        self.git("worktree", "add", "-q", "-b", "side", linked)
        self.git("config", "extensions.worktreeConfig", "true")
        self.git("config", "--worktree", "core.hooksPath", "custom", cwd=linked)
        self.manage("install", fail="override")
        self.git("config", "--worktree", "--unset", "core.hooksPath", cwd=linked)
        self.manage("install")
        self.manage("status", cwd=linked)
        self.git("commit", "--allow-empty", "-m", "Bad", cwd=linked, fail="expected")
        self.git("commit", "--allow-empty", "-m", "fix: side", cwd=linked)
        self.git("commit", "--allow-empty", "-m", "fix(ui): main")
        self.git("merge", "--no-edit", "side", fail="expected")
        self.git("commit", "-m", "merge(main): integrate side")
        self.git("push", "origin", "main:topic")
        self.git("push", "origin", "main", fail="Code maps:")
        self.git("commit", "--no-verify", "--allow-empty", "-m", "fix: \nfalse green")
        self.git("tag", "-am", "tag", "release")
        self.git("tag", "light")
        for ref in ("main", "release", "light"):
            self.git("push", "origin", ref, fail="expected")
        self.git("commit", "--amend", "-m", "fix: corrected", "--allow-empty")
        self.git("push", "origin", "main:topic")
        self.git("reset", "--hard", "light")
        self.git("push", "--force", "origin", "main", fail="expected")
        self.git("switch", "-c", "other", "HEAD^")
        self.git("merge", "--no-ff", "-m", "merge: include main", "main")
        self.check("history", fail="expected")
        self.git("push", "origin", "other", fail="expected")
        self.manage("remove")
        self.git("commit", "--allow-empty", "-m", "uninstalled")
        self.git("clone", "--depth=1", self.origin.as_uri(), self.root / "short")
        self.check("history", cwd=self.root / "short", fail="full history")

    def test_legacy(self):
        base = self.git("rev-parse", "HEAD")
        self.git("switch", "-c", "legacy")
        (self.repo / "file").write_bytes(b"old\0blob")
        self.git("add", "file")
        self.git("commit", "-m", "Old subject")
        source = self.git("rev-parse", "HEAD")
        blob = self.git("rev-parse", "HEAD:file")
        # Independent expected raw transition for one binary file addition.
        raw = b":000000 100644 " + b"0" * 40 + b" " + blob + b" A\0file\0"
        proof = hashlib.sha256(source + b"\0Old subject\0" + raw).hexdigest().encode()
        fixture = source + b" " + proof + b"\n"
        scripts = self.root / "scripts"
        scripts.mkdir()
        self.cli = scripts / CHECKER.name
        self.cli.write_text(CHECKER.read_text().replace(policy.BASE_HASH, hashlib.sha256(fixture).hexdigest()))
        self.installer = scripts / self.installer.name
        shutil.copyfile(CHECKER.with_name(self.installer.name), self.installer)
        for name in ("push_maps.py", "command_fixture_process.py"):
            shutil.copyfile(CHECKER.with_name(name), scripts / name)
        generator = self.root / "cmd/codemap/main.go"
        generator.parent.mkdir(parents=True)
        shutil.copyfile(installer.SOURCES["codemap.go"], generator)
        snapshot = scripts / policy.BASE.name
        snapshot.write_bytes(fixture)
        self.check("history")
        self.git("switch", "main")
        self.manage("install")
        self.git("commit", "--allow-empty", "-m", "fix: diverge")
        self.git("cherry-pick", "-x", source.decode())
        self.check("history")
        self.git("push", "origin", "main:topic")
        clean = self.root / "clean"
        self.git("clone", "--single-branch", "--no-local", self.origin, clean)
        self.git("cat-file", "-t", source.decode(), cwd=clean, fail="fatal")
        self.check("history", cwd=clean)
        self.git("revert", "--no-commit", "HEAD")
        self.git("commit", "-m", 'Revert "Old subject"', fail="expected")
        self.git("commit", "-m", "revert: undo old change")
        self.git("cherry-pick", "--no-commit", source.decode())
        trailer = "(cherry picked from commit " + source.decode() + ")"
        message = "Old subject\n\n" + trailer
        forged = self.git("commit-tree", "legacy^{tree}", "-p", base.decode(),
                          "-p", "legacy", "-m", message)
        self.check("history", forged.decode(), fail="expected")
        for bad in ("Old subject", message + "\n" + trailer, message.replace("Old", "Changed"),
                    message.replace(source.decode(), base.decode())):
            self.git("commit", "-m", bad, fail="expected")
        (self.repo / "file").write_bytes(b"changed\0blob")
        self.git("add", "file")
        self.git("commit", "-m", message, fail="expected")
        self.git("commit", "--no-verify", "-m", message)
        self.check("history", fail="expected")
        self.git("replace", "HEAD", "HEAD^")
        self.check("history", fail="expected")
        snapshot.write_bytes(b"")
        self.check("history", fail="baseline")

    def test_rollback(self):
        push = self.hooks / "pre-push"
        push.write_bytes(STOCK)
        push.chmod(0o751)
        mode = push.stat().st_mode
        with patch.object(installer, "require_history"), patch.object(
                installer, "inspect_install", side_effect=OSError("publication failed")):
            with self.assertRaisesRegex(OSError, "publication failed"):
                installer.install(self.hooks)
        self.assertEqual(push.read_bytes(), STOCK)
        self.assertEqual(push.stat().st_mode, mode)
        self.assertFalse((self.hooks / "commit-msg").exists())
        self.assertFalse((self.hooks / installer.STATE).exists())
        self.manage("install")
        (self.hooks / "commit-msg").write_bytes(b"new owner")
        self.manage("remove", fail="modified")
        self.assertEqual((self.hooks / "commit-msg").read_bytes(), b"new owner")

    def test_lfs(self):
        push = self.hooks / "pre-push"
        push.write_bytes(b"custom")
        self.manage("install", fail="unrecognized")
        self.assertEqual(push.read_bytes(), b"custom")
        push.write_bytes(STOCK)
        push.chmod(0o755)
        self.assertEqual(hashlib.sha256(STOCK).hexdigest(), LFS_HASH)
        self.git("config", "core.hooksPath", "custom")
        self.manage("install", fail="override")
        self.git("config", "--unset", "core.hooksPath")
        self.manage("install")
        if os.name != "nt":
            saved = self.hooks / installer.STATE / "original-pre-push"
            saved.chmod(0o644)
            self.manage("remove", fail="modified")
            self.assertTrue(os.access(push, os.X_OK))
            saved.chmod(0o755)
        fake = self.root / "git-lfs"
        fake.write_bytes(b'#!/bin/sh\nprintf "%s\\n" "$@" >> record\ncat >> record\nexit 17\n')
        fake.chmod(0o755)
        self.env["GIT_EXEC_PATH"] = str(self.root)
        oid = self.git("rev-parse", "HEAD")
        zero = b"0" * 40
        data = (b"refs/heads/main " + oid + b" refs/heads/topic " + zero +
                b"\n(delete) " + zero + b" refs/heads/old " + oid + b"\n")
        args = ["git", "hook", "run", "pre-push", "--to-stdin=refs.txt", "--", "origin", "url path"]
        if os.name != "nt":
            args = [push, "origin", "url path"]
        (self.repo / "refs.txt").write_bytes(data)
        result = subprocess.run(args, cwd=self.repo, env=self.env, input=data, capture_output=True)
        self.assertEqual(result.returncode, 17, result.stderr)
        record = self.repo / "record"
        self.assertEqual(record.read_bytes(), b"pre-push\norigin\nurl path\n" + data)
        record.unlink()
        (self.repo / "refs.txt").write_bytes(data + b"bad record\n")
        self.call(*args, data=data + b"bad record\n", fail="unpack")
        self.assertFalse(record.exists())
        self.manage("remove")
        self.assertEqual(push.read_bytes(), STOCK)
        self.assertTrue(os.access(push, os.X_OK))
        self.manage("install")
        self.manage("status")
        self.manage("remove")


if __name__ == "__main__":
    unittest.main(verbosity=2)
