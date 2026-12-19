"""Exercise the live decision path against an in-memory repository, never GitHub."""

from copy import deepcopy
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
import warnings
from unittest.mock import patch
import zipfile

import history
import release
import repository
from test_history import Inventory, release as prior


class Publisher(Inventory):
    def __init__(self, fault=""):
        super().__init__()
        self.fault = fault
        self.writes = []

    def create(self, fields):
        self.writes.append("draft")
        if fields["draft"] is not True or fields["prerelease"] is not False:
            raise AssertionError("unverified release would be public")
        self.draft = dict(fields, id=482628969, author=dict(id=41898282, login="github-actions[bot]"),
                          assets=[], immutable=False, published_at=None)
        self.rows.insert(0, self.draft)
        if self.fault == "wrong commit":
            self.draft["target_commitish"] = "main"
        return deepcopy(self.draft)

    def upload(self, number, path):
        assert number == self.draft["id"]
        self.writes.append(path.name)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        item = dict(name=path.name, size=path.stat().st_size, digest="sha256:" + digest,
                    id=len(self.writes), state="uploaded")
        self.draft["assets"].append(item)
        if len(self.writes) == 5 and self.fault == "interrupted":
            raise TimeoutError("fourth upload")
        if path.name == "SHA256SUMS":
            if self.fault == "corrupt":
                self.draft["assets"][0]["digest"] = "sha256:" + "f" * 64
            if self.fault == "baseline":
                self.tags["261215r44b5"] = "c" * 40
            if self.fault == "collision":
                self.tags[self.draft["tag_name"]] = "a" * 40
            if self.fault == "asset missing":
                self.draft["assets"].pop(0)
        return deepcopy(item)

    def publish(self, number):
        assert number == self.draft["id"]
        self.writes.append("publish")
        self.draft.update(draft=False, immutable=self.fault != "mutable",
                          published_at="2026-12-16T08:59:00Z")
        self.tags[self.draft["tag_name"]] = self.draft["target_commitish"]
        if self.fault != "stale latest":
            self.latest = number
        if self.fault == "unknown outcome":
            raise TimeoutError("lost publish response")


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.clock = self.enterContext(patch("release.datetime"))
        self.clock.now.return_value = datetime(2026, 12, 16, 9, tzinfo=UTC)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.build = dict(sha="a"*40, base="771d1b5740f7c5ccb05765bfe58b2a612a3044b5",
                          base_tag="261215r44b5", tag="261216raaaa", built="2026-12-16T08:40:00Z",
                          archives={})
        self.names = ["gocluster-windows-amd64.zip", "gocluster-windows-arm64.zip",
                      "gocluster-linux-amd64.tar.gz", "gocluster-linux-arm64.tar.gz"]
        self.guard = self.enterContext(patch("archive_history.before_publish"))
        self.record = self.enterContext(patch("archive_history.record"))
        markers = ("## Upgrade from 261215r44b5 to 261216raaaa\n"
                   "- Candidate commit: " + "a"*40 + "\n- Baseline commit: " + self.build["base"]
                   + "\n- Built: 2026-12-16T08:40:00Z\n" + "".join("- Asset: " + n + "\n" for n in self.names))
        self.changes = ("# GoCluster 261216raaaa — Changelog\n\nWeb console changes.\n" + markers
                        + "- History parent: " + "e"*40 + "\n").encode()
        self.upgrade = ("# GoCluster 261216raaaa — Upgrade guide\n\nBack up settings.\n" + markers).encode()
        self.seal(self.changes)

    def seal(self, *reports):
        (self.folder / "SHA256SUMS").unlink(missing_ok=True)
        for name in self.names:
            path = self.folder / name
            if name == self.names[0]:
                with zipfile.ZipFile(path, "w") as archive:
                    archive.writestr("ready_to_run/UPGRADE.md", self.upgrade)
                    with warnings.catch_warnings():
                        warnings.filterwarnings("ignore", message="Duplicate name")
                        for data in reports:
                            archive.writestr("ready_to_run/CHANGELOG.md", data)
            else:
                path.write_bytes(name.encode())
            target = name.removeprefix("gocluster-").split(".")[0]
            self.build["archives"][target] = hashlib.sha256(path.read_bytes()).hexdigest()
        release.report.check_bundle(self.folder, self.build, seal=True)

    def invoke(self, api, dry_run=False):
        release.publish(api, self.folder, self.build, "482628968", dry_run=dry_run)

    def test_publish(self):
        api = Publisher()
        self.invoke(api, dry_run=True)
        self.assertEqual(api.writes, [])
        self.record.assert_not_called()
        self.invoke(api)
        self.record.assert_called_once()
        self.assertEqual(api.draft["body"], self.changes.decode())
        self.assertEqual(api.writes, ["draft", *self.names, "SHA256SUMS", "publish"])
        self.assertEqual(api.tags["261216raaaa"], "a"*40)
        self.assertEqual(api.get("releases/latest")["id"], 482628969)
        self.assertEqual(release.select(api, "a"*40)["changed"], "false")
        self.assertEqual(api.deletes, [])

    def test_exact_changelog(self):
        # Recompute the receipt each time. A stale digest would fail before notes_from.
        exact = self.changes + b"x" * (125000 - len(self.changes) - 1) + b"\n"
        self.seal(exact)
        api = Publisher()
        self.invoke(api)
        self.assertEqual(api.draft["body"].encode(), exact)
        faults = [(), (self.upgrade,), (self.changes, self.changes), (b"",),
                  (exact + b"\n",), (self.changes + b"\xff\n",)]
        for token in [b"a"*40, self.build["base"].encode(), b"261215r44b5", b"2026-12-16T08:40:00Z",
                      *(n.encode() for n in self.names)]:
            faults.append((self.changes.replace(token, b"wrong") + b"mentioned in prose " + token + b"\n",))
        for index, reports in enumerate(faults):
            with self.subTest(index=index):
                api = Publisher()
                self.seal(*reports)
                with self.assertRaises(ValueError):
                    self.invoke(api)
                self.assertEqual(api.writes, [])

    def test_history_gates(self):
        for first in (True, False):
            api = Publisher()
            self.guard.return_value.side_effect = ([] if first else [None]) + [RuntimeError("stale")]
            with self.assertRaisesRegex(RuntimeError, "Cleanup withheld"):
                self.invoke(api)
            self.assertEqual(api.writes, [] if first else ["draft", *self.names, "SHA256SUMS"])
        self.record.assert_not_called()
        api = Publisher()
        self.guard.return_value.side_effect = None
        self.record.side_effect = RuntimeError("interrupted archive")
        with self.assertRaisesRegex(RuntimeError, "Cleanup withheld"):
            self.invoke(api)
        self.assertEqual(api.writes.count("publish"), 1)
        self.assertEqual(api.deletes, [])

    def test_publication_day(self):
        api = Publisher()
        self.invoke(api)
        # Previous day's tag, actually published just after midnight.
        api.draft["published_at"] = "2026-12-17T00:00:01Z"
        day = datetime(2026, 12, 17, tzinfo=UTC).date()
        with patch("release.subprocess.run") as ancestry:
            for sha in (self.build["sha"], "b"*40):
                self.assertEqual(release.select(api, sha, scheduled_day=day)["changed"], "closed")
            ancestry.assert_not_called()
        self.assertEqual(api.deletes, [])
        with self.assertRaisesRegex(RuntimeError, "future"):
            release.select(api, "b"*40, scheduled_day=self.clock.now.return_value.date())
        # Exercise the publisher independently of the upstream gate.
        self.clock.now.return_value = datetime(2026, 12, 15, 23, tzinfo=UTC)
        api = Publisher()
        with self.assertRaisesRegex(RuntimeError, "already published"):
            self.invoke(api)
        self.assertEqual(api.writes, [])

    def test_capacity(self):
        api = Publisher()
        with patch.object(history, "MAX_MANAGED", 0):
            with self.assertRaisesRegex(RuntimeError, "inventory capacity"):
                self.invoke(api)
        old = [dict(api.rows[0], id=i, tag_name=f"old-{i}", published_at="2025-01-01T00:00:00Z")
               for i in range(1, 100)]
        api.rows.extend(old)
        with patch.object(history, "MAX_ROWS", 100):
            with self.assertRaisesRegex(RuntimeError, "inventory capacity"):
                self.invoke(api)
        self.assertEqual(api.writes, [])

    def test_selection(self):
        with patch("release.subprocess.run") as command:
            self.assertEqual(release.select(Inventory(), self.build["base"])["changed"], "false")
            command.assert_not_called()
            result = release.select(Inventory(), "a"*40)
            self.assertEqual(result["changed"], "true")
            command.assert_called_once_with(["git", "merge-base", "--is-ancestor", self.build["base"],
                                             "a"*40], check=True, timeout=60)
        api = Inventory([prior(), *Inventory().rows])
        with self.assertRaisesRegex(RuntimeError, "already been published"):
            release.select(api, self.build["base"])

    def test_collision_and_substitution(self):
        api = Publisher()
        api.tags[self.build["tag"]] = self.build["sha"]
        with self.assertRaisesRegex(RuntimeError, "already exists"):
            self.invoke(api)
        api.tags.pop(self.build["tag"])
        (self.folder / self.names[1]).write_bytes(b"substitution")
        with self.assertRaisesRegex(ValueError, "changed archive"):
            self.invoke(api)
        self.assertEqual(api.writes, [])

    def test_unverified_draft(self):
        for fault in ("interrupted", "wrong commit", "corrupt", "asset missing", "baseline", "collision"):
            with self.subTest(fault=fault):
                api = Publisher(fault)
                with self.assertRaisesRegex(RuntimeError, "Inspect release"):
                    self.invoke(api)
                self.assertNotIn("publish", api.writes)
                self.assertEqual(api.deletes, [])
                self.assertEqual(api.latest, 482628968)
                with self.assertRaises(history.InvalidHistory):
                    release.select(api, self.build["sha"])

    def test_ambiguous_publication(self):
        for fault in ("mutable", "stale latest", "unknown outcome"):
            with self.subTest(fault=fault):
                api = Publisher(fault)
                with self.assertRaisesRegex(RuntimeError, "Cleanup withheld"):
                    self.invoke(api)
                self.assertEqual(api.writes.count("publish"), 1)
                self.assertEqual(api.deletes, [])
                if fault == "unknown outcome":
                    self.assertEqual(release.select(api, self.build["sha"])["changed"], "false")
                else:
                    with self.assertRaises(history.InvalidHistory):
                        release.select(api, self.build["sha"])

    def test_trigger_boundary(self):
        env = dict(GITHUB_ACTIONS="true", RUNNER_ENVIRONMENT="github-hosted",
                   GITHUB_REPOSITORY="N2WQ/GoCluster", GITHUB_RUN_ATTEMPT="1")
        for event in ("push", "schedule", "workflow_dispatch"):
            for branch in ("qualify-stage4", "main", "other"):
                # The producer itself can be running as the authorized App.
                # Do not leak its identity into this unauthenticated fixture.
                with patch.dict(os.environ, env | dict(GITHUB_EVENT_NAME=event,
                                                       GITHUB_REF="refs/heads/" + branch), clear=True):
                    if (event, branch) == ("schedule", "main"):
                        self.assertTrue(repository.production())
                        with patch.dict(os.environ, GITHUB_RUN_ATTEMPT="2"):
                            with self.assertRaises(RuntimeError):
                                repository.production()
                    elif (event, branch) == ("push", "qualify-stage4"):
                        self.assertFalse(repository.production())
                        with self.assertRaisesRegex(RuntimeError, "write denied"):
                            repository.GitHub(writer=True).publish(123)
                    else:
                        with self.assertRaises(RuntimeError):
                            repository.production()

    def test_rest_boundary(self):
        # Test wire methods, upload host and publication flags independently
        # of the in-memory publisher. Never make a real request.
        with (patch("repository.http.client.HTTPSConnection") as connection,
              patch("repository.production", return_value=True),
              patch.dict(os.environ, GH_TOKEN="fixture")):
            api = repository.GitHub(writer=True, history_token="archive")
            response = connection.return_value.getresponse.return_value
            response.status = 200
            response.read.return_value = b"{}"
            api.publish(11)
            request = connection.return_value.request
            self.assertEqual(request.call_args.args[3]["Authorization"], "Bearer fixture")
            self.assertEqual(request.call_args.args[:2], ("PATCH", "/repos/N2WQ/GoCluster/releases/11"))
            self.assertEqual(json.loads(request.call_args.args[2]),
                             {"draft": False, "prerelease": False, "make_latest": "true"})
            response.status = 201
            api.upload(11, self.folder / "SHA256SUMS")
            self.assertEqual(connection.call_args.args[0], "uploads.github.com")
            self.assertEqual(request.call_args.args[:2],
                             ("POST", "/repos/N2WQ/GoCluster/releases/11/assets?name=SHA256SUMS"))
            response.status = 302
            with self.assertRaisesRegex(RuntimeError, "returned 302"):
                api.delete("releases/11")
            self.assertEqual(request.call_count, 3)
            with self.assertRaisesRegex(RuntimeError, "write denied"):
                repository.GitHub().delete("releases/11")
