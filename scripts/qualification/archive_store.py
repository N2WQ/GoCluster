"""Build deterministic history objects outside the product checkout. No seed push."""

from base64 import b64encode
from contextlib import contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from repository import REPO, production

BRANCH = "release-history"
REF = "refs/heads/" + BRANCH
SEED = Path(__file__).resolve().parents[2] / "docs/release/seed"
DOCUMENTS = {"CHANGELOG.md": 125000, "UPGRADE.md": 125000, "CONFIG-DIFF.md": 4 << 20}


def check(condition, reason):
    if not condition:
        raise RuntimeError("Release history: " + reason)


def valid_sha(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{40}", value)


def month(row):
    return row["published_at"][:7].replace("-", "/")


def folder(row):
    return f"{month(row)}/{row['tag']}"


def encoded(row):
    return (json.dumps(row, sort_keys=True, indent=2) + "\n").encode()


def add_record(files, row, docs):
    check(set(docs) == DOCUMENTS.keys(), "incomplete reports")
    path = folder(row)
    for name, data in docs.items():
        check(0 < len(data) <= DOCUMENTS[name] and data.decode("utf8").strip(), "invalid report")
        files[path + "/" + name] = data
    files[path + "/identity.json"] = files["latest.json"] = encoded(row)
    tag = row["tag"]
    key = month(row) + "/README.md"
    if key not in files:
        root = files.get("README.md", b"# GoCluster releases\n\n")
        files["README.md"] = root + f"- [{month(row)}]({month(row)}/README.md)\n".encode()
        files[key] = f"# GoCluster releases in {month(row)}\n\n".encode()
    files[key] += (f"- {row['published_at']} [{tag}]({tag}/CHANGELOG.md) "
                   f"[Upgrade]({tag}/UPGRADE.md) [YAML]({tag}/CONFIG-DIFF.md)\n").encode()


def seed():
    rows = json.loads((SEED / "index.json").read_text(encoding="utf8"))
    check(12 <= len(rows) <= 100 and rows[0]["base_tag"] == "261016r429e"
          and rows[11]["tag"] == "261218r314b", "unexpected seed range")
    files = {}
    prior = None
    for row in rows:
        tag = row["tag"]
        check(re.fullmatch("[0-9]{6}r[a-f0-9]{4}", tag)
              and valid_sha(row["sha"]) and valid_sha(row["base"])
              and type(row["id"]) is int and row["id"] > 0
              and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", row["published_at"])
              and (prior is None or (row["base"] == prior["sha"] and row["base_tag"] == prior["tag"]
                                     and row["published_at"] > prior["published_at"])),
              "seed chain mismatch")
        docs = {name: (SEED / tag / name).read_text(encoding="utf8").encode() for name in DOCUMENTS}
        add_record(files, row, docs)
        prior = row
    return files, rows


class Store:
    def __init__(self, root):
        self.root = root
        self.env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "TMP", "TEMP") if k in os.environ}
        self.env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0")
        objects = subprocess.check_output(["git", "rev-parse", "--git-path", "objects"],
                                          text=True, timeout=15).strip()
        self.git("init", "--bare", "--quiet", "--object-format=sha1", ".")
        self.env["GIT_ALTERNATE_OBJECT_DIRECTORIES"] = str(Path(objects).resolve())

    def git(self, *args, data=None, env=None):
        return subprocess.run(["git", *args], input=data, cwd=self.root,
                              env=env or self.env, stdout=subprocess.PIPE, timeout=90, check=True).stdout

    def read(self, sha, path):
        spec = sha + ":" + path
        size = int(self.git("cat-file", "-s", spec))
        check(size <= 125000, "unexpected archive metadata size")
        return self.git("cat-file", "blob", spec)

    def build(self, parent, row, files):
        # Explicit object bytes make the predicted repair identical on another runner/day.
        # A single publication may first repair a missing predecessor, then
        # recompute the seed and append a second record in this object store.
        self.git("read-tree", parent or "--empty")
        updates = []
        for name, data in files.items():
            sha = self.git("hash-object", "-w", "--stdin", data=data).strip().decode()
            updates.append(f"100644 blob {sha}\t{name}\n")
        self.git("update-index", "--index-info", data="".join(updates).encode())
        tree = self.git("write-tree").strip().decode()
        epoch = int(datetime.fromisoformat(row["published_at"]).timestamp())
        identity = f"GoCluster <41898282+github-actions[bot]@users.noreply.github.com> {epoch} +0000"
        link = f"parent {parent}\n" if parent else ""
        payload = (f"tree {tree}\n{link}author {identity}\ncommitter {identity}\n\n"
                   f"docs(release): archive {row['tag']}\n")
        return self.git("hash-object", "-t", "commit", "-w", "--stdin", data=payload.encode()).strip().decode()

    def append(self, parent, row, docs):
        prior = json.loads(self.read(parent, "latest.json"))
        check(row["base"] == prior["sha"] and row["base_tag"] == prior["tag"]
              and row["published_at"] > prior["published_at"], "discontinuous release")
        files = {"README.md": self.read(parent, "README.md")}
        if month(row) == month(prior):
            key = month(row) + "/README.md"
            files[key] = self.read(parent, key)
        add_record(files, row, docs)
        return self.build(parent, row, files)

    def push(self, api, parent, successor):
        check(api.writer and production() and valid_sha(parent) and valid_sha(successor)
              and self.git("rev-parse", successor + "^").strip().decode() == parent,
              "unauthorized history append")
        # Git supplies the advertised remote SHA to pre-push. Reject missing refs,
        # stale parents and extra updates even if Git would consider them fast forwards.
        hooks = self.root / "guards"
        hooks.mkdir(exist_ok=True)
        hook = hooks / "pre-push"
        hook.write_text("#!/bin/sh\nread -r src new dest old && "
                        f'test "$new $dest $old" = "{successor} {REF} {parent}" && ! read -r extra\n',
                        encoding="ascii", newline="\n")
        hook.chmod(0o700)
        check(api.history_token and api.history_token != os.environ.get("GH_TOKEN"),
              "missing dedicated archive credential")
        token = b64encode(("x-access-token:" + api.history_token).encode()).decode()
        env = self.env | {"GIT_CONFIG_COUNT": "1", "GIT_CONFIG_KEY_0": "http.extraHeader",
                          "GIT_CONFIG_VALUE_0": "Authorization: Basic " + token}
        self.git("-c", "core.hooksPath=guards", "-c", "http.followRedirects=false", "push",
                 "--no-force", f"https://github.com/{REPO}.git", successor + ":" + REF, env=env)


@contextmanager
def store():
    with TemporaryDirectory() as temp:
        yield Store(Path(temp))


if __name__ == "__main__":
    import sys
    with store() as db:
        content, records = seed()
        tip = db.build(None, records[-1], content)
        print("Seed", tip)
        if len(sys.argv) == 2:
            # Export only the orphan seed, never update a checkout or remote ref.
            destination = Path(sys.argv[1]).resolve()
            db.git("update-ref", REF, tip)
            with destination.open("xb") as output:
                output.write(db.git("bundle", "create", "-", REF))
