"""Fail closed on ambiguous published history and retire only proven scheduled releases."""

from dataclasses import dataclass
from datetime import datetime, timedelta
import hashlib
import re

import receipt

# The final manual release remains a permanent anchor. An additional manual
# release before activation requires an explicit review of this boundary.
BOUNDARY_ID = 482628968
BOUNDARY_TAG = "261215r44b5"
BOUNDARY_SHA = "771d1b5740f7c5ccb05765bfe58b2a612a3044b5"
MAX_ROWS = 1000
MAX_MANAGED = 100
MAX_DELETIONS = 14


class InvalidHistory(RuntimeError):
    pass


@dataclass(frozen=True)
class _Evidence:
    tag: str
    published: datetime
    prerelease: bool
    assets: tuple


@dataclass
class Snapshot:
    latest: dict
    sha: str
    releases: list
    commits: dict
    proof: dict[int, _Evidence]


def _require(ok, message):
    if not ok:
        raise InvalidHistory(message)


def _published(row):
    value = row.get("published_at")
    _require(isinstance(value, str) and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value),
             "missing or invalid publication time")
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        raise InvalidHistory("invalid publication time") from exc


def _ownership(row):
    tag = row["tag_name"]
    sha = row.get("target_commitish")
    author = row.get("author")
    _require(isinstance(author, dict) and type(author.get("id")) is int and author["id"] == 41898282
             and author.get("login") == "github-actions[bot]" and row.get("immutable") is True
             and not row["prerelease"], f"unverified release {row['id']}")
    _require(isinstance(sha, str) and re.fullmatch("[a-f0-9]{40}", sha)
             and re.fullmatch("[0-9]{6}r" + sha[-4:], tag), "unexpected release target")
    assets = row.get("assets")
    _require(isinstance(assets, list) and len(assets) == 5, "invalid asset count")
    ids, digests = set(), {}
    proof = []
    for asset in assets:
        _require(isinstance(asset, dict), "invalid release asset")
        key, size, name, digest = (asset.get(k) for k in ("id", "size", "name", "digest"))
        _require(type(key) is int and key > 0 and key not in ids
                 and type(size) is int and size > 0 and asset.get("state") == "uploaded"
                 and name in (*receipt.FILES, "SHA256SUMS") and name not in digests
                 and isinstance(digest, str) and re.fullmatch("sha256:[0-9a-f]{64}", digest),
                 "unexpected, duplicate or incomplete release asset")
        ids.add(key)
        digests[name] = digest[7:]
        proof.append((name, key, size, digest))
    # Titles, notes and the Latest flag can change even on immutable
    # releases. Reconstruct the immutable checksum file from GitHub's
    # asset digests instead of trusting an editable ownership marker.
    actual = digests.pop("SHA256SUMS")
    expected = receipt.checksums(sha, tag, digests)
    _require(hashlib.sha256(expected).hexdigest() == actual
             and any(a["name"] == "SHA256SUMS" and a["size"] == len(expected) for a in assets),
             "invalid scheduled release receipt")
    return sha, tuple(sorted(proof))


def _pages(api):
    for page in range(1, MAX_ROWS // 100 + 2):
        rows = api.get(f"releases?per_page=100&page={page}")
        _require(isinstance(rows, list) and len(rows) <= 100, "invalid releases page")
        _require(not rows or page <= MAX_ROWS // 100, "release inventory exceeds bound")
        yield from rows
        if len(rows) < 100:
            return


def _inventory(api, ignore_draft):
    rows, tags, proof, commits = {}, set(), {}, {}
    ignored = False
    for row in _pages(api):
        _require(isinstance(row, dict), "invalid release")
        key, tag = row.get("id"), row.get("tag_name")
        _require(type(key) is int and key > 0 and key not in rows
                 and isinstance(tag, str) and tag and tag not in tags
                 and type(row.get("draft")) is bool and type(row.get("prerelease")) is bool,
                 "invalid or duplicate release")
        rows[key] = row
        tags.add(tag)
        if row["draft"]:
            _require(key == ignore_draft and key > BOUNDARY_ID, f"unresolved draft release {key}")
            ignored = True
            continue
        published = _published(row)
        evidence = ()
        if key == BOUNDARY_ID:
            _require(tag == BOUNDARY_TAG and not row["prerelease"], "manual boundary changed")
            commits[tag] = BOUNDARY_SHA
        elif key > BOUNDARY_ID:
            sha, evidence = _ownership(row)
            commits[tag] = sha
        proof[key] = _Evidence(tag, published, row["prerelease"], evidence)
    if ignore_draft is not None:
        _require(ignored, "pending draft is missing or already published")
        del rows[ignore_draft]
    _require(BOUNDARY_ID in rows, "missing manual release boundary")
    _require(len(commits) <= MAX_MANAGED + 1, "too many scheduled releases")
    _require(len(set(commits.values())) == len(commits), "duplicate release commit")
    _require(all(proof[key].published > proof[BOUNDARY_ID].published for key in rows if key > BOUNDARY_ID),
             "publication predates the manual release boundary")
    return rows, commits, proof


def _latest(api, rows):
    latest = api.get("releases/latest")
    _require(isinstance(latest, dict) and type(latest.get("id")) is int, "invalid Latest response")
    key = latest["id"]
    _require(key in rows and key >= BOUNDARY_ID and latest.get("draft") is False
             and latest.get("prerelease") is False and latest.get("tag_name") == rows[key]["tag_name"]
             and latest.get("published_at") == rows[key]["published_at"], "inconsistent Latest release")
    if key > BOUNDARY_ID:
        _require(_ownership(latest) == _ownership(rows[key]), "Latest assets changed")
    newest = _published(latest)
    _require(all(_published(other) < newest for k, other in rows.items()
                 if k != key and not other["prerelease"]), "Latest no longer uniquely newest")
    tag = latest["tag_name"]
    sha = BOUNDARY_SHA if key == BOUNDARY_ID else latest["target_commitish"]
    _require(api.tag(tag) == sha, "Latest tag moved or missing")
    return latest, sha


def scan(api, *, ignore_draft=None):
    rows, commits, proof = _inventory(api, ignore_draft)
    for tag, sha in commits.items():
        _require(api.tag(tag) == sha, f"tag {tag} moved or missing")
    latest, sha = _latest(api, rows)
    return Snapshot(latest, sha, list(rows.values()), commits, proof)


def _recheck(api, snapshot, tag, sha):
    # Re-list after each write, using the stable IDs, publication times and
    # asset proofs from the original scan. Ignore mutable download counters.
    rows, _, proof = _inventory(api, None)
    _require(proof == snapshot.proof, "release inventory changed during cleanup")
    latest, current = _latest(api, rows)
    _require(latest["id"] == snapshot.latest["id"] and current == snapshot.sha,
             "Latest changed during cleanup")
    _require(api.tag(tag) == sha, f"cleanup tag {tag} moved or missing")


def prune(api, expected_sha, now):
    import archive_history

    _require(isinstance(now, datetime) and now.utcoffset() == timedelta(0), "expected a UTC clock")
    snapshot = scan(api)
    _require(snapshot.sha == expected_sha, "Latest differs from expected commit")
    # Even an idle day without expired assets must repair an interrupted append.
    verify_archive = archive_history.guard_prune(api, snapshot)
    cutoff = now - timedelta(days=14)
    candidates = sorted((item.published, key, item.tag) for key, item in snapshot.proof.items()
                        if key > BOUNDARY_ID and key != snapshot.latest["id"] and item.published < cutoff)
    for _, key, tag in candidates[:MAX_DELETIONS]:
        sha = snapshot.commits[tag]
        _recheck(api, snapshot, tag, sha)
        verify_archive(key)
        # Preserve the recovery identifiers in the log even if the job is
        # killed between requests. Never infer orphan ownership from a name.
        print(f"Retiring release {key}, tag {tag}, commit {sha}", flush=True)
        try:
            api.delete(f"releases/{key}")
            del snapshot.proof[key]
            _recheck(api, snapshot, tag, sha)
            verify_archive(key)
            api.delete(f"git/refs/tags/{tag}")
            _require(api.tag(tag) is None, "tag still present")
        except Exception as exc:
            raise InvalidHistory(f"cleanup interrupted for release {key}, tag {tag}, commit {sha}. "
                                 "Inspect release and tag state before recovery.") from exc
    _require(len(candidates) <= MAX_DELETIONS, "retention backlog remains after bounded cleanup")
    return len(candidates)
