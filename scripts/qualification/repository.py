"""Bounded GitHub REST operations for one repository. Never follow redirects."""

import http.client
import json
import os
from pathlib import Path
import re
from urllib.parse import quote

REPO = "N2WQ/GoCluster"
# The repository variable can disable dispatch. Changing it must never grant
# a different account permission or erase the original App from run history.
SCHEDULER_ID = 369972313
SCHEDULER_LOGIN = "gocluster-release-scheduler[bot]"


def production():
    """A branch rehearsal may use read access only, even on a rerun."""
    if (os.environ.get("GITHUB_REPOSITORY") != REPO
            or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
            or os.environ.get("GITHUB_ACTIONS") != "true"):
        raise RuntimeError("expected a trusted hosted job")
    pair = os.environ["GITHUB_EVENT_NAME"], os.environ["GITHUB_REF"]
    if pair == ("push", "refs/heads/qualify-stage4"):
        return False
    if os.environ["GITHUB_RUN_ATTEMPT"] == "1":
        if pair == ("schedule", "refs/heads/main"):
            return True
        if (pair == ("workflow_dispatch", "refs/heads/main")
                and os.environ.get("SCHEDULER_BOT_ID") == str(SCHEDULER_ID)
                and os.environ.get("GITHUB_ACTOR_ID") == str(SCHEDULER_ID)
                and os.environ.get("GITHUB_ACTOR") == SCHEDULER_LOGIN
                and os.environ.get("GITHUB_TRIGGERING_ACTOR") == SCHEDULER_LOGIN):
            return True
    raise RuntimeError("unexpected release event, identity or rerun")


class GitHub:
    def __init__(self, *, writer=False, history_token=None):
        self.writer = writer
        # Only the archive Git transport uses this credential. REST writes
        # must retain the github-actions[bot] identity checked by history.
        self.history_token = history_token

    def _request(self, method, path, code, data=None, *, missing=False):
        if method != "GET" and (not self.writer or not production()):
            raise RuntimeError("write denied outside automatic main publication")
        upload = isinstance(data, Path)
        host = "uploads.github.com" if upload else "api.github.com"
        conn = http.client.HTTPSConnection(host, timeout=90)
        headers = {"Authorization": "Bearer " + os.environ["GH_TOKEN"],
                   "Accept": "application/vnd.github+json", "User-Agent": "GoCluster-release",
                   "X-GitHub-Api-Version": "2026-03-10"}
        url = f"/repos/{REPO}/{path}"
        try:
            if upload:
                headers["Content-Type"] = "application/octet-stream"
                headers["Content-Length"] = str(data.stat().st_size)
                with data.open("rb") as stream:
                    conn.request(method, url, stream, headers)
            else:
                headers["Content-Type"] = "application/json"
                body = None if data is None else json.dumps(data).encode("utf-8")
                conn.request(method, url, body, headers)
            response = conn.getresponse()
            if missing and response.status == 404:
                return None
            if response.status != code:
                raise RuntimeError(f"GitHub {method} {path} returned {response.status}")
            if code == 204:
                return None
            raw = response.read((16 << 20) + 1)
            if len(raw) > 16 << 20:
                raise RuntimeError("oversized GitHub API response")
            return json.loads(raw)
        finally:
            conn.close()

    def get(self, path):
        return self._request("GET", path, 200)

    def delete(self, path):
        self._request("DELETE", path, 204)

    def create(self, fields):
        return self._request("POST", "releases", 201, fields)

    def upload(self, number, path):
        return self._request("POST", f"releases/{number}/assets?name={quote(path.name)}", 201, path)

    def publish(self, number):
        return self._request("PATCH", f"releases/{number}", 200,
                             {"draft": False, "prerelease": False, "make_latest": "true"})

    def tag(self, name):
        ref = self._request("GET", "git/ref/tags/" + quote(name, safe=""), 200, missing=True)
        if ref is None:
            return None
        if ref["ref"] != "refs/tags/" + name:
            raise ValueError("wrong release ref")
        obj = ref["object"]
        if obj["type"] == "tag" and re.fullmatch("[a-f0-9]{40}", obj["sha"]):
            tag = self.get("git/tags/" + obj["sha"])
            if tag["tag"] != name or tag["sha"] != obj["sha"]:
                raise ValueError("wrong annotated tag")
            obj = tag["object"]
        if obj["type"] != "commit" or not re.fullmatch("[a-f0-9]{40}", obj["sha"]):
            raise ValueError("expected release commit")
        return obj["sha"]


if __name__ == "__main__":
    production()
