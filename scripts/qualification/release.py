"""Select, inspect and (only on the admitted main attempt) publish a set."""

from datetime import UTC, datetime
import hashlib
import os
from pathlib import Path
import re
import subprocess
import sys
import zipfile

import archive_history
from documents import validate
import history
import receipt
import recovery
import report
from repository import GitHub, production


def already_published(snapshot, day):
    # Use the verified GitHub publication time, not the build date in the tag.
    published = snapshot.proof[snapshot.latest["id"]].published.date()
    if published > day:
        raise RuntimeError("Latest publication time is in the future")
    return published == day


def select(api, sha, *, scheduled_day=None):
    snapshot = history.scan(api)
    latest = snapshot.latest
    if scheduled_day is not None and already_published(snapshot, scheduled_day):
        # Distinct from an unchanged commit, which still requires retention.
        return dict(changed="closed", base=snapshot.sha, base_tag=latest["tag_name"],
                    base_id=str(latest["id"]))
    # Equality is a valid no-op. Strict ancestry is for actual upgrades only.
    if sha != snapshot.sha:
        if sha in snapshot.commits.values():
            raise RuntimeError("candidate has already been published under another tag")
        subprocess.run(["git", "merge-base", "--is-ancestor", snapshot.sha, sha],
                       check=True, timeout=60)
    return dict(base=snapshot.sha, base_tag=latest["tag_name"], base_id=str(latest["id"]),
                changed="true" if snapshot.sha != sha else "false")


def check_history(api, build, base_id, draft=None, *, dry_run=False):
    snapshot = history.scan(api, ignore_draft=draft)
    if (str(snapshot.latest["id"]) != base_id or snapshot.sha != build["base"]
            or snapshot.latest["tag_name"] != build["base_tag"]):
        raise RuntimeError("release baseline moved")
    if not dry_run and already_published(snapshot, datetime.now(UTC).date()):
        raise RuntimeError("Latest was already published today")
    # The historical anchor occupies one commit slot. The pending draft
    # is excluded from the second scan, so reserve its slot both times.
    if len(snapshot.commits) - 1 >= history.MAX_MANAGED or len(snapshot.releases) >= history.MAX_ROWS:
        raise RuntimeError("no inventory capacity for another release")
    if build["sha"] in snapshot.commits.values():
        raise RuntimeError("duplicate candidate")
    tag = build["tag"]
    if any(row["tag_name"] == tag for row in snapshot.releases) or api.tag(tag) is not None:
        raise RuntimeError(f"release or tag already exists: {tag}")


def notes_from(folder, build):
    # Read only the checked text member. Never extract or execute product
    # files with the publisher token. Stage 3 compared all four reports.
    with zipfile.ZipFile(folder / "gocluster-windows-amd64.zip") as archive:
        path = "ready_to_run/CHANGELOG.md"
        entries = [e for e in archive.infolist() if e.filename == path]
        if (len(entries) != 1 or entries[0].orig_filename != path
                or not 0 < entries[0].file_size <= 125000):
            raise ValueError("invalid or missing release changelog")
        return validate("CHANGELOG.md", archive.read(entries[0]), build)


def check_release(row, number, fields, draft):
    if (type(number) is not int or number <= 0 or row["id"] != number
            or row["author"]["id"] != 41898282 or row["author"]["login"] != "github-actions[bot]"
            or row["draft"] is not draft or row["prerelease"] is not False
            or any(row[key] != fields[key] for key in ("target_commitish", "tag_name", "name", "body"))):
        raise RuntimeError("unexpected release identity or contents")
    if not draft and row["immutable"] is not True:
        raise RuntimeError("published release is mutable, halt further releases and check settings")


def check_assets(row, expected):
    actual = {a["name"]: (a["id"], a["size"], a["digest"], a["state"]) for a in row["assets"]}
    if len(row["assets"]) != len(expected) or actual != expected:
        raise RuntimeError("release assets differ from the verified uploads")


def publish(api, folder, build, base_id, *, dry_run):
    report.check_bundle(folder, build)
    body = notes_from(folder, build)
    tag = build["tag"]
    fields = dict(tag_name=tag, target_commitish=build["sha"], name=tag, body=body,
                  draft=True, prerelease=False)
    check_history(api, build, base_id, dry_run=dry_run)
    if dry_run:
        archive_history.before_publish(api, build, body, dry_run=True)
        print(f"Read-only rehearsal passed for {tag} at {build['sha']}. No remote changes.")
        return

    # A repaired parent exists only in the temporary store and on the remote.
    # Keep it alive until both appends finish. The checkout predates the repair.
    with archive_history.store() as workspace:
        guard = archive_history.before_publish(api, build, body, dry_run=False, workspace=workspace)
        _publish_verified(api, folder, build, base_id, fields, guard, workspace)


def _publish_verified(api, folder, build, base_id, fields, guard, workspace):
    tag = build["tag"]
    number = None
    try:
        guard()
        draft = api.create(fields)
        number = draft["id"]
        check_release(draft, number, fields, True)
        check_assets(draft, {})
        assets = {}
        hashes = {f"gocluster-{target}." + ("zip" if target.startswith("windows") else "tar.gz"): digest
                  for target, digest in build["archives"].items()}
        hashes["SHA256SUMS"] = hashlib.sha256(receipt.checksums(build["sha"], tag, hashes)).hexdigest()
        for name, digest in hashes.items():
            path = folder / name
            asset = api.upload(number, path)
            asset_id = asset["id"]
            if type(asset_id) is not int or asset_id <= 0 or any(a[0] == asset_id for a in assets.values()):
                raise RuntimeError("invalid upload identity")
            assets[name] = (asset_id, path.stat().st_size, "sha256:" + digest, "uploaded")
            check_assets({"assets": [asset]}, {name: assets[name]})

        check_history(api, build, base_id, draft=number)
        current = api.get(f"releases/{number}")
        check_release(current, number, fields, True)
        check_assets(current, assets)
        guard()
        api.publish(number)
        published = api.get(f"releases/{number}")
        check_release(published, number, fields, False)
        check_assets(published, assets)
        latest = history.scan(api)
        if latest.latest["id"] != number or latest.sha != build["sha"]:
            raise RuntimeError("publication is not the expected latest release")
        archive_history.record(api, latest, folder, workspace)
        print(f"Verified immutable release {number} {tag} at {build['sha']}")
    except Exception as exc:
        # Never retry a write with an uncertain result or destroy an orphan.
        raise RuntimeError(f"Inspect release {number or 'unknown ID'} and tag {tag} before recovery. "
                           "Publication may have taken effect. Cleanup withheld.") from exc


def main(phase):
    live = production()
    # Take the App token out of child process environments before running Git.
    # An unchanged archive can otherwise reach publication or deletion without
    # discovering a missing writer until after an irreversible REST operation.
    token = os.environ.pop("HISTORY_TOKEN", "")
    if live and phase in ("publish", "prune"):
        if (not token.strip() or not os.environ.get("GH_TOKEN") or token == os.environ["GH_TOKEN"]
                or os.environ.get("HISTORY_INSTALLATION") != "194929888"
                or os.environ.get("HISTORY_APP") != "gocluster-release-history"):
            raise RuntimeError("expected the dedicated GoCluster history writer")
    elif token:
        raise RuntimeError("unexpected history writer outside publication or retention")
    sha = os.environ["GITHUB_SHA"]
    if (not re.fullmatch("[a-f0-9]{40}", sha) or
            subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, timeout=15).strip() != sha):
        raise RuntimeError("checkout differs from event")
    if phase == "select":
        day = None
        if live:
            now = datetime.now(UTC)
            day = now.date()
            if os.environ["ADMISSION_DAY"] != day.isoformat() or now.time() < recovery.OPEN:
                raise RuntimeError("scheduled comparison expired before selection")
        data = select(GitHub(), sha, scheduled_day=day)
        if data["changed"] == "true":
            # The qualification branch has no production history prerequisite.
            # A zero predecessor cannot authorize a live release.
            data["history_parent"] = archive_history.predict(GitHub(), data["base"]) if live else "0" * 40
        if data["changed"] == "closed":
            print("Latest was published today. Skipping both qualification and cleanup.")
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
            for key, value in data.items():
                print(f"{key}={value}", file=out)
        print(f"Candidate {sha}, latest {data['base_tag']}, changed={data['changed']}")
        return
    if os.environ["START_ATTEMPT"] != os.environ["GITHUB_RUN_ATTEMPT"]:
        raise RuntimeError("partial reruns cannot authorize release actions")
    if phase == "prune":
        if not live:
            raise RuntimeError("retention requires an authorized automatic release")
        history.prune(GitHub(writer=True, history_token=token), sha, datetime.now(UTC))
        return
    if phase != ("publish" if live else "rehearse"):
        raise RuntimeError("unexpected publication mode")
    temp = Path(os.environ["RUNNER_TEMP"])
    path = temp / "build.json"
    path.write_text(os.environ["BUILD_RECORD"], encoding="utf-8")
    build = report.load_identity(path)
    if build["base"] != os.environ["BASE_SHA"] or build["base_tag"] != os.environ["BASE_TAG"]:
        raise RuntimeError("build does not match initial selection")
    subprocess.run(["git", "merge-base", "--is-ancestor", build["base"], sha], check=True, timeout=60)
    publish(GitHub(writer=live, history_token=token), temp / "packages", build,
            os.environ["BASE_ID"], dry_run=not live)


if __name__ == "__main__":
    main(sys.argv[1])
