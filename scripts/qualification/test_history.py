"""Release history and retirement tests. No network or repository mutations."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
import hashlib
import re
import unittest
from unittest.mock import patch

import history
import receipt


def boundary():
    return dict(id=482628968, tag_name="261215r44b5", draft=False, prerelease=False,
                target_commitish="main", published_at="2026-12-15T03:23:20Z", immutable=False,
                author=dict(login="N2WQ"), assets=[])


def release(number=1, *, sha=None, published=None):
    sha = sha or f"{number:040x}"
    published = published or datetime(2027, 1, 1, tzinfo=UTC) + timedelta(days=number)
    tag = published.strftime("%y%m%d") + "r" + sha[-4:]
    files = {name: name.encode() for name in receipt.FILES}
    lines = [f"# N2WQ/GoCluster scheduled-v1 {sha} {tag}\n"]
    for name, data in sorted(files.items()):
        lines.append(f"{hashlib.sha256(data).hexdigest()}  {name}\n")
    files["SHA256SUMS"] = "".join(lines).encode()
    assets = [dict(id=number * 10 + index, name=name, size=len(data), state="uploaded",
                   digest="sha256:" + hashlib.sha256(data).hexdigest())
              for index, (name, data) in enumerate(files.items(), 1)]
    return dict(id=482628968 + number, tag_name=tag, draft=False, prerelease=False,
                target_commitish=sha, published_at=published.strftime("%Y-%m-%dT%H:%M:%SZ"),
                immutable=True, author=dict(login="github-actions[bot]", id=41898282), assets=assets)


class Inventory:
    """Only model the endpoints needed to verify the real scan and deletion order."""

    def __init__(self, rows=None):
        self.rows = [boundary()] if rows is None else rows
        self.tags = {r["tag_name"]: r["target_commitish"] for r in self.rows}
        self.tags["261215r44b5"] = "771d1b5740f7c5ccb05765bfe58b2a612a3044b5"
        self.latest = max(r["id"] for r in self.rows if not r["draft"] and not r["prerelease"])
        self.deletes = []

    def get(self, path):
        page = re.fullmatch(r"releases\?per_page=100&page=(\d+)", path)
        if page:
            last = int(page[1]) * 100
            return deepcopy(self.rows[last - 100:last])
        if path.startswith("releases/"):
            key = self.latest if path == "releases/latest" else int(path.split("/")[-1])
            return deepcopy(next(r for r in self.rows if r["id"] == key))
        raise AssertionError(path)

    def tag(self, name):
        return self.tags.get(name)

    def delete(self, path):
        self.deletes.append(path)
        if path.startswith("releases/"):
            self.rows.remove(self.get(path))
        elif path.startswith("git/refs/tags/"):
            del self.tags[path.split("/")[-1]]
        else:
            raise AssertionError(path)


class HistoryTests(unittest.TestCase):
    def setUp(self):
        # ArchiveTests exercises this independent gate including between deletes.
        self.enterContext(patch("archive_history.guard_prune"))

    now = datetime(2027, 2, 1, 12, tzinfo=UTC)

    @staticmethod
    def candidate(api):
        return api.tags[api.get("releases/latest")["tag_name"]]

    def test_multi_page_boundary_and_exact_cutoff(self):
        # At 100 rows the reader must request the next page. The manual
        # anchor and older releases must survive regardless of their age.
        old = [boundary() | dict(id=i, tag_name=f"old-{i}", published_at="2025-01-01T00:00:00Z")
               for i in range(1, 98)]
        cutoff = self.now - timedelta(days=14)
        expired = release(1, published=cutoff - timedelta(seconds=1))
        exact = release(2, published=cutoff)
        fresh = release(3, published=cutoff + timedelta(seconds=1))
        api = Inventory([fresh, expired, exact, *old, boundary()])
        with patch.object(history, "MAX_MANAGED", 3):
            self.assertEqual(history.prune(api, self.candidate(api), self.now), 1)
        self.assertEqual(api.deletes, [f"releases/{expired['id']}", "git/refs/tags/" + expired["tag_name"]])
        self.assertEqual(api.rows, [fresh, exact, *old, boundary()])
        self.assertEqual(history.prune(api, self.candidate(api), self.now), 0)

    def test_latest_survives_long_idle_period(self):
        newest = release(3)
        newest["body"] = "editable text"
        api = Inventory([release(1), newest, release(2), boundary()])
        first = self.candidate(api)
        self.assertEqual(history.prune(api, first, self.now), 2)
        self.assertEqual(api.rows, [newest, boundary()])
        self.assertEqual(history.scan(api).sha, first)

    def test_disallow_rollback_duplicate_or_partial_history(self):
        first, second = release(1), release(2)
        for reason, rows in {
            "missing": [first], "duplicate-id": [boundary(), first, first],
            "duplicate-tag": [boundary(), first, second | {"tag_name": first["tag_name"]}],
            "duplicate-sha": [boundary(), first, release(2, sha=first["target_commitish"])],
            "sentinel": [boundary() | {"tag_name": "other"}],
            "same-time": [boundary(), first, second | {"published_at": first["published_at"]}],
            "draft": [boundary(), first | {"draft": True}],
        }.items():
            with self.subTest(reason=reason), self.assertRaises(history.InvalidHistory):
                history.scan(Inventory(rows))
        api = Inventory([boundary(), first, second])
        api.latest = first["id"]
        with self.assertRaisesRegex(history.InvalidHistory, "newest"):
            history.prune(api, self.candidate(api), self.now)
        self.assertEqual(api.deletes, [])

    def test_draft_exception_requires_exact_pending_id(self):
        draft = release() | {"draft": True, "published_at": None, "immutable": False}
        api = Inventory([boundary(), draft])
        snap = history.scan(api, ignore_draft=draft["id"])
        self.assertEqual(snap.releases, [boundary()])
        with self.assertRaises(history.InvalidHistory):
            history.scan(api, ignore_draft=draft["id"] + 1)
        api.rows.pop()
        with self.assertRaises(history.InvalidHistory):
            history.scan(api, ignore_draft=draft["id"])

    def test_require_immutable_proof_even_for_an_older_release(self):
        for reason, change in {
            "manual": lambda r: r["author"].update(id=8),
            "mutable": lambda r: r.update(immutable=False),
            "moved": lambda r: r.update(target_commitish="a"*36 + "0001"),
            "prerelease": lambda r: r.update(prerelease=True),
            "invalid date": lambda r: r.update(published_at="2026-12-55T03:00:00Z"),
            "missing": lambda r: r["assets"].pop(),
            "wrong digest": lambda r: r["assets"][0].update(digest="sha256:" + "0"*64),
            "bad receipt size": lambda r: r["assets"][-1].update(size=1),
            "last dropped": lambda r: r["assets"][-1].update(state="new"),
            "alias": lambda r: r["assets"][-1].update(id=r["assets"][0]["id"]),
            "malformed": lambda r: r["assets"][0].update(id=True),
        }.items():
            row = release(1)
            change(row)
            api = Inventory([boundary(), row, release(2)])
            with self.subTest(reason=reason), self.assertRaises(history.InvalidHistory):
                history.prune(api, self.candidate(api), self.now)
            self.assertEqual(api.deletes, [])

    def test_explicit_rollback_and_tag_movement(self):
        api = Inventory([boundary(), release(1), release(2)])
        with self.assertRaises(history.InvalidHistory):
            history.prune(api, "c"*40, self.now)
        for row in api.rows:
            saved = api.tags[row["tag_name"]]
            api.tags[row["tag_name"]] = "a"*40
            with self.assertRaises(history.InvalidHistory):
                history.scan(api)
            api.tags[row["tag_name"]] = saved
        self.assertEqual(api.deletes, [])

    def test_stale_inventory_stops_before_first_delete(self):
        old = release(1)
        api = Inventory([boundary(), old, release(2)])
        get = api.get

        def race(path):
            result = get(path)
            if path == "releases/latest":
                old["assets"][0]["id"] = 31337
            return result

        expected = self.candidate(api)
        api.get = race
        with self.assertRaisesRegex(history.InvalidHistory, "inventory changed"):
            history.prune(api, expected, self.now)
        self.assertEqual(api.deletes, [])

    def test_interrupted_release_deletion_retains_the_orphan(self):
        for reason in ("transport", "latest", "retag", "partial"):
            old = release(1)
            tag = old["tag_name"]
            api = Inventory([boundary(), old, release(2)])
            delete = api.delete

            def race(path):
                if reason == "partial":
                    api.deletes.append(path)  # Stale release still visible despite acknowledged deletion.
                    return
                delete(path)
                if reason == "transport":
                    raise TimeoutError
                if reason == "retag":
                    api.tags[tag] = "f"*40
                if reason == "latest":
                    api.latest = boundary()["id"]

            api.delete = race
            with self.subTest(reason=reason), self.assertRaisesRegex(history.InvalidHistory, tag):
                history.prune(api, self.candidate(api), self.now)
            self.assertEqual(api.deletes, [f"releases/{old['id']}"])
            self.assertIn(tag, api.tags)
            if reason == "transport":
                self.assertEqual(history.prune(api, self.candidate(api), self.now), 0)
                self.assertIn(tag, api.tags)

    def test_unconfirmed_ref_delete_never_retried(self):
        old = release()
        api = Inventory([boundary(), old, release(2)])
        delete = api.delete

        def stale_ref(path):
            if path.startswith("git/refs/"):
                api.deletes.append(path)
                return
            delete(path)

        api.delete = stale_ref
        with self.assertRaisesRegex(history.InvalidHistory, old["tag_name"]):
            history.prune(api, self.candidate(api), self.now)
        self.assertEqual(len(api.deletes), 2)
        self.assertIn(old["tag_name"], api.tags)
        self.assertEqual(history.prune(api, self.candidate(api), self.now), 0)
        self.assertEqual(len(api.deletes), 2)

    def test_backlog_and_malformed_pagination_are_bounded(self):
        api = Inventory([boundary()] + [release(i) for i in range(1, 17)])
        with self.assertRaisesRegex(history.InvalidHistory, "backlog"):
            history.prune(api, self.candidate(api), self.now)
        self.assertEqual(len(api.deletes), 28)
        self.assertEqual(history.prune(api, self.candidate(api), self.now), 1)

        history_rows = [boundary() | dict(id=i, tag_name=f"old-{i}") for i in range(1, 1001)]
        with self.assertRaisesRegex(history.InvalidHistory, "inventory exceeds"):
            history.scan(Inventory([boundary(), *history_rows]))
        with self.assertRaisesRegex(history.InvalidHistory, "too many scheduled"):
            history.scan(Inventory([boundary()] + [release(i) for i in range(1, 102)]))

        for invalid in (None, {}, [boundary()] * 101):
            api.get = lambda path: invalid
            with self.assertRaises(history.InvalidHistory):
                history.scan(api)


if __name__ == "__main__":
    unittest.main()
