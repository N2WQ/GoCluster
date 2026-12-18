"""Bind each public release to the previous history tip. Reconcile only one missing tail."""

from contextlib import nullcontext
import hashlib
import http.client
import json
import re
import tempfile
import time
from urllib.parse import urlsplit
import zipfile

import archive_store
from archive_store import BRANCH, DOCUMENTS, check, folder, store, valid_sha
import history
from repository import REPO

ZIP = "gocluster-windows-amd64.zip"


def remote(api):
    branch = api.get("branches/" + BRANCH)
    sha = branch["commit"]["sha"]
    check(branch["name"] == BRANCH and branch["protected"] is True and valid_sha(sha),
          "missing or invalid protected archive")
    return sha


def fixed(api, expected):
    check(remote(api) == expected, "archive moved; inspect before recovery")


def download(tag, size, output):
    # No API client or credentials. Follow only GitHub's public signed asset redirect.
    deadline = time.monotonic() + 180
    url = f"https://github.com/{REPO}/releases/download/{tag}/{ZIP}"
    for host in ("github.com", "release-assets.githubusercontent.com"):
        parts = urlsplit(url)
        check(parts.scheme == "https" and parts.netloc == host and not parts.fragment,
              "unexpected public asset host")
        connection = http.client.HTTPSConnection(host, timeout=30)
        try:
            connection.request("GET", parts.path + ("?" + parts.query if parts.query else ""),
                               headers={"User-Agent": "GoCluster-history"})
            response = connection.getresponse()
            if response.status == 302 and host == "github.com":
                url = response.getheader("Location")
                continue
            check(response.status == 200 and int(response.getheader("Content-Length", -1)) == size,
                  "public package unavailable")
            while output.tell() < size:
                check(time.monotonic() < deadline, "public asset timeout")
                data = response.read(min(1 << 20, size - output.tell()))
                check(data, "incomplete asset")
                output.write(data)
            return
        finally:
            connection.close()
    raise RuntimeError("Unexpected public asset redirect")


def read_docs(stream, size, digest):
    check(stream.seek(0, 2) == size, "wrong package size")
    stream.seek(0)
    check("sha256:" + hashlib.file_digest(stream, "sha256").hexdigest() == digest,
          "wrong immutable asset digest")
    docs = {}
    with zipfile.ZipFile(stream) as archive:
        for name, bound in DOCUMENTS.items():
            path = "ready_to_run/" + name
            entries = [entry for entry in archive.infolist() if entry.filename == path]
            check(len(entries) == 1 and entries[0].orig_filename == path
                  and 0 < entries[0].file_size <= bound, "missing, duplicate or oversized report")
            docs[name] = archive.read(entries[0])
            docs[name].decode("utf8")
    return docs


def reports(snapshot, local):
    latest = snapshot.latest
    asset, = (item for item in latest["assets"] if item["name"] == ZIP)
    size = asset["size"]
    check(0 < size <= 576 << 20, "oversized archive")
    if local is not None:
        with (local / ZIP).open("rb") as stream:
            return read_docs(stream, size, asset["digest"])
    with tempfile.TemporaryFile() as stream:
        download(latest["tag_name"], size, stream)
        return read_docs(stream, size, asset["digest"])


def marker(body, label):
    values = re.findall(rf"^- {label}: (.*)$", body, re.MULTILINE)
    check(len(values) == 1 and valid_sha(values[0]), "invalid " + label)
    return values[0]


def identity(latest, sha):
    return dict(id=latest["id"], tag=latest["tag_name"], sha=sha, published_at=latest["published_at"])


def expected(db, snapshot, local):
    content, rows = archive_store.seed()
    seed = db.build(None, rows[-1], content)
    latest = identity(snapshot.latest, snapshot.sha)
    if latest["id"] == rows[-1]["id"]:
        check(rows[-1] | latest == rows[-1], "activation baseline changed")
        return seed, None
    check(latest["published_at"] > rows[-1]["published_at"], "stale Latest")
    docs = reports(snapshot, local)
    body = docs["CHANGELOG.md"].decode()
    parent = marker(body, "History parent")
    check(marker(body, "Candidate commit") == snapshot.sha, "wrong report commit")
    db.git("merge-base", "--is-ancestor", seed, parent)
    base = json.loads(db.read(parent, "latest.json"))
    heading = f"## Upgrade from {base['tag']} to {latest['tag']}"
    for name in ("CHANGELOG.md", "UPGRADE.md"):
        text = docs[name].decode()
        check(marker(text, "Candidate commit") == snapshot.sha
              and marker(text, "Baseline commit") == base["sha"]
              and text.splitlines().count(heading) == 1, "archive baseline mismatch")
    row = latest | dict(base=base["sha"], base_tag=base["tag"],
                        archive_sha256=next(a["digest"] for a in snapshot.latest["assets"] if a["name"] == ZIP))
    return db.append(parent, row, docs), parent


def reconcile(api, snapshot, *, apply, local=None, required=None, workspace=None):
    current = remote(api)
    with (store() if workspace is None else nullcontext(workspace)) as db:
        target, parent = expected(db, snapshot, local)
        check(required is None or required == target, "stale package history parent")
        check(current == target or current == parent, "archive diverged; do not recreate or reset")
        # Every live managed release must have an exact archived identity. In
        # particular an intervening pre-activation release cannot be ignored.
        for row in snapshot.releases:
            if row["id"] <= history.BOUNDARY_ID:
                continue
            wanted = identity(row, snapshot.commits[row["tag_name"]])
            actual = json.loads(db.read(target, folder(wanted) + "/identity.json"))
            check(actual | wanted == actual, "unarchived release")
            if "archive_sha256" in actual:
                check(any(a["name"] == ZIP and a["digest"] == actual["archive_sha256"]
                          for a in row["assets"]), "archived asset changed")
        fixed(api, current)
        if current != target and apply:
            check(history.scan(api).proof == snapshot.proof, "inventory changed before append")
            fixed(api, current)
            try:
                db.push(api, current, target)
            except Exception as error:
                observed = remote(api)
                raise RuntimeError(f"Uncertain append {current} -> {target}, observed {observed}; "
                                   "inspect before recovery") from error
            fixed(api, target)
    return target


def predict(api, base):
    snapshot = history.scan(api)
    check(snapshot.sha == base, "baseline moved")
    return reconcile(api, snapshot, apply=False)


def before_publish(api, build, body, *, dry_run, workspace=None):
    parent = marker(body, "History parent")
    if dry_run:
        check(parent == "0" * 40, "expected read-only rehearsal")
        return None
    snapshot = history.scan(api)
    check(snapshot.sha == build["base"] and parent != "0" * 40, "invalid live parent")
    reconcile(api, snapshot, apply=True, required=parent, workspace=workspace)
    fixed(api, parent)
    return lambda: fixed(api, parent)


def record(api, latest, folder, workspace):
    reconcile(api, latest, apply=True, local=folder, workspace=workspace)


def guard_prune(api, snapshot):
    target = reconcile(api, snapshot, apply=True)
    verified = frozenset(snapshot.proof)

    def guard(key):
        check(key in verified and key > history.BOUNDARY_ID, "unverified deletion")
        fixed(api, target)

    return guard
