"""Disposable Git object databases, fake GitHub and immutable archive transport."""

from contextlib import contextmanager
from base64 import b64decode
from datetime import UTC, datetime
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import archive_history as archive
import archive_store
import history
import release
import repository
import test_history
import test_release


def pack(docs):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as z:
        for name, text in docs.items():
            z.writestr("ready_to_run/" + name, text)
    return data.getvalue()


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.db = self.enterContext(archive_store.store())
        self.first = test_history.release(1)
        self.seed = archive.identity(self.first, self.first["target_commitish"])
        self.seed.update(base=history.BOUNDARY_SHA, base_tag=history.BOUNDARY_TAG)
        self.files = {}
        archive_store.add_record(self.files, self.seed, dict.fromkeys(archive.DOCUMENTS, b"prior"))
        self.parent = self.db.build(None, self.seed, self.files)
        self.api = test_history.Inventory([test_history.boundary(), self.first])
        self.tip = self.parent
        self.pushes = []
        self.enterContext(patch.object(archive_store, "seed", return_value=(self.files, [self.seed])))
        self.enterContext(patch.object(archive, "remote", side_effect=lambda api: self.tip))
        self.enterContext(patch.object(archive, "store", self.store))
        self.enterContext(patch.object(self.db, "push", side_effect=self.push))

    @contextmanager
    def store(self):
        # Retain temporary object storage across simulated jobs, discard the index.
        (self.db.root / "index").unlink(missing_ok=True)
        yield self.db

    def push(self, api, old, new):
        self.assertEqual(old, self.tip)
        self.pushes.append(new)
        self.tip = new

    def published(self):
        row = test_history.release(2)
        sha = row["target_commitish"]
        self.body = (f"## Upgrade from {self.seed['tag']} to {row['tag_name']}\n"
                     f"- Candidate commit: {sha}\n- Baseline commit: {self.seed['sha']}\n"
                     f"- History parent: {self.parent}\n")
        self.docs = {"CHANGELOG.md": self.body.encode(), "UPGRADE.md": (self.body + "backup").encode(),
                     "CONFIG-DIFF.md": b"configuration"}
        self.blob = pack(self.docs)
        digests = {}
        for asset in row["assets"]:
            if asset["name"] == archive.ZIP:
                asset.update(size=len(self.blob), digest="sha256:" + hashlib.sha256(self.blob).hexdigest())
            if asset["name"] != "SHA256SUMS":
                digests[asset["name"]] = asset["digest"][7:]
        checks = history.receipt.checksums(sha, row["tag_name"], digests)
        row["assets"][-1].update(size=len(checks), digest="sha256:" + hashlib.sha256(checks).hexdigest())
        self.api = test_history.Inventory([test_history.boundary(), self.first, row])
        self.enterContext(patch.object(archive, "download", side_effect=lambda tag, size, f: f.write(self.blob)))
        return history.scan(self.api)

    def test_seed_and_chain(self):
        self.assertEqual(archive.predict(self.api, self.seed["sha"]), self.parent)
        self.tip = "a" * 40
        with self.assertRaisesRegex(RuntimeError, "diverged"):
            archive.guard_prune(self.api, history.scan(self.api))
        self.tip = self.parent
        self.files["README.md"] = b"renamed"
        with self.assertRaisesRegex(RuntimeError, "diverged"):
            archive.guard_prune(self.api, history.scan(self.api))
        self.assertEqual(self.pushes, [])

    def test_prediction_and_repair(self):
        snapshot = self.published()
        predicted = archive.predict(self.api, snapshot.sha)
        self.assertNotEqual(predicted, self.parent)
        self.assertEqual(self.pushes, [])
        count = history.prune(self.api, snapshot.sha, datetime(2027, 1, 4, tzinfo=UTC))
        self.assertEqual(count, 0)
        self.assertEqual(self.pushes, [predicted])
        archive.guard_prune(self.api, snapshot)
        self.assertEqual(self.pushes, [predicted])
        record = json.loads(self.db.read(self.tip, "latest.json"))
        for name, data in self.docs.items():
            self.assertEqual(self.db.read(self.tip, archive.folder(record) + "/" + name), data)

    def test_guard_publication(self):
        snapshot = self.published()
        build = dict(base=snapshot.sha)
        archive.before_publish(self.api, build, "- History parent: " + "0" * 40, dry_run=True)
        with self.assertRaisesRegex(RuntimeError, "stale"):
            archive.before_publish(self.api, build, self.body, dry_run=False)
        self.assertEqual(self.pushes, [])
        predicted = archive.predict(self.api, snapshot.sha)
        guard = archive.before_publish(self.api, build, "- History parent: " + predicted, dry_run=False)
        self.assertEqual(self.pushes, [predicted])
        guard()
        self.tip = self.parent
        with self.assertRaisesRegex(RuntimeError, "moved"):
            guard()

    def test_publish_after_repair(self):
        class NextPublisher(test_release.Publisher):
            def create(self, fields):
                super().create(fields)
                self.draft["id"] = 482628971
                return self.draft.copy()

            def publish(self, number):
                super().publish(number)
                self.draft["published_at"] = "2027-01-04T08:59:00Z"

        previous = self.published()
        api = NextPublisher()
        test_history.Inventory.__init__(api, self.api.rows)
        # Each invocation receives a new bare repo. Neither checkout contains
        # the predicted object, so the second append must reuse the first store.
        self.enterContext(patch.object(archive, "store", archive_store.store))
        self.enterContext(patch.object(archive_store.Store, "push", side_effect=self.push))
        predicted = archive.predict(api, previous.sha)
        build = dict(sha="c"*40, tag="270104rcccc", built="2027-01-04T08:40:00Z",
                     base=previous.sha, base_tag=previous.latest["tag_name"], archives={})
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        common = (f"## Upgrade from {build['base_tag']} to {build['tag']}\n"
                  f"- Candidate commit: {build['sha']}\n- Baseline commit: {build['base']}\n"
                  f"- History parent: {predicted}\n- Built: {build['built']}\n"
                  + "".join(f"- Asset: {name}\n" for name in history.receipt.FILES))
        docs = {"CHANGELOG.md": "# GoCluster 270104rcccc — Changelog\n" + common,
                "UPGRADE.md": "# GoCluster 270104rcccc — Upgrade guide\n" + common,
                "CONFIG-DIFF.md": "comparison"}
        for name in history.receipt.FILES:
            data = pack(docs) if name == archive.ZIP else name.encode()
            (folder / name).write_bytes(data)
            build["archives"][name.split(".", 1)[0].removeprefix("gocluster-")] = hashlib.sha256(data).hexdigest()
        release.report.check_bundle(folder, build, seal=True)
        with patch("release.datetime") as clock:
            clock.now.return_value = datetime(2027, 1, 4, 9, tzinfo=UTC)
            release.publish(api, folder, build, str(previous.latest["id"]), dry_run=False)
        self.assertEqual(self.pushes, [predicted, self.tip])
        self.assertNotEqual(predicted, self.tip)
        self.assertEqual(api.writes.count("publish"), 1)

        # An edited seed must still fail the ancestor proof after multiple releases.
        with archive_store.store() as db:
            parent, _ = archive.expected(db, previous, None)
            self.assertEqual(parent, predicted)
            self.assertEqual(archive.expected(db, history.scan(api), folder)[0], self.tip)
            self.files["README.md"] = b"changed"
            with self.assertRaises(subprocess.CalledProcessError) as failure:
                archive.expected(db, history.scan(api), folder)
            self.assertEqual(failure.exception.returncode, 1)

    def test_guard_retention(self):
        snapshot = self.published()
        delete = self.api.delete

        def race(path):
            delete(path)
            self.tip = self.parent

        self.api.delete = race
        with self.assertRaisesRegex(history.InvalidHistory, "cleanup interrupted"):
            history.prune(self.api, snapshot.sha, datetime(2027, 2, 1, tzinfo=UTC))
        self.assertEqual(self.api.deletes, ["releases/" + str(self.seed["id"])])

    def test_digest_and_members(self):
        snapshot = self.published()
        self.blob = bytes(len(self.blob))
        with self.assertRaisesRegex(RuntimeError, "digest"):
            archive.guard_prune(self.api, snapshot)
        self.assertEqual(self.pushes, [])
        del self.docs["CHANGELOG.md"]
        partial = pack(self.docs)
        with self.assertRaisesRegex(RuntimeError, "report"):
            archive.read_docs(io.BytesIO(partial), len(partial), "sha256:" + hashlib.sha256(partial).hexdigest())

    def test_conflicted_write(self):
        snapshot = self.published()

        def fail_after(api, old, new):
            self.push(api, old, new)
            raise ConnectionError()

        self.db.push.side_effect = fail_after
        with self.assertRaisesRegex(RuntimeError, "Uncertain append"):
            archive.guard_prune(self.api, snapshot)
        archive.guard_prune(self.api, snapshot)
        self.assertEqual(self.pushes, [self.tip])

    def test_protected_push(self):
        # Redirect only the final transport to a real disposable bare remote.
        # Exercise the actual advertised-parent hook with dummy credentials.
        with (archive_store.store() as db, archive_store.store() as remote,
              patch("archive_store.production", return_value=True),
              patch.dict(os.environ, GH_TOKEN="release")):
            parent = db.build(None, self.seed, self.files)
            child = db.build(parent, self.seed, {"README.md": b"updated"})
            ref = archive_store.REF
            git = db.git

            def local(*args, env=None):
                if "push" not in args:
                    return git(*args)
                self.assertEqual(args[-3:], ("--no-force", "https://github.com/N2WQ/GoCluster.git",
                                            child + ":" + ref))
                self.assertEqual(env["GIT_CONFIG_KEY_0"], "http.extraHeader")
                auth = env["GIT_CONFIG_VALUE_0"].removeprefix("Authorization: Basic ")
                self.assertEqual(b64decode(auth, validate=True), b"x-access-token:archive")
                return git(*args[:-2], str(remote.root), args[-1], env=env)

            api = repository.GitHub(writer=True, history_token="archive")
            with patch.object(db, "git", side_effect=local):
                for token in (None, "release"):
                    with self.assertRaisesRegex(RuntimeError, "dedicated archive credential"):
                        db.push(repository.GitHub(writer=True, history_token=token), parent, child)
                with self.assertRaises(subprocess.CalledProcessError):
                    db.push(api, parent, child)  # The writer must never create the branch.
                git("push", str(remote.root), parent + ":" + ref)
                db.push(api, parent, child)
                self.assertEqual(remote.git("rev-parse", ref).decode().strip(), child)
                with self.assertRaises(subprocess.CalledProcessError):
                    db.push(api, parent, child)  # A stale replay is not a confirmed append.
