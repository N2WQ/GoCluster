"""Accept exactly four native results from one complete Actions attempt."""

import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import sys

import receipt

# Independent of matrix expansion. Removing or renaming a job cannot shrink
# the required target set. The image version is evidence, not a fixed pin.
IMAGES = {
    "windows-amd64": "windows-latest",
    "windows-arm64": "windows-11-arm",
    "linux-amd64": "ubuntu-24.04",
    "linux-arm64": "ubuntu-24.04-arm",
}
CHECKS = ("host", "fixtures", "installation", "h3", "sqlite",
          "isolation", "version", "models", "telnet", "shutdown", "cleanup")


def identity():
    return {k: os.environ["GITHUB_" + k.upper()] for k in ("sha", "run_id", "run_attempt")}


def load_identity(path):
    if path.stat().st_size > 4096:
        raise ValueError("oversized producer record")
    data = json.loads(path.read_bytes())
    run = identity()
    if any(data[key] != value for key, value in run.items()):
        raise ValueError("wrong commit, run or attempt")
    if (not re.fullmatch("[a-f0-9]{40}", data["sha"])
            or not re.fullmatch("[a-f0-9]{12,40}", data["short"])
            or not data["sha"].startswith(data["short"])
            or not re.fullmatch("[a-f0-9]{40}", data["base"]) or data["base"] == data["sha"]
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", data["base_tag"])
            or ".." in data["base_tag"]):
        raise ValueError("invalid candidate or baseline")
    when = datetime.datetime.strptime(data["built"], "%Y-%m-%dT%H:%M:%SZ")
    if data["tag"] != when.strftime("%y%m%d") + "r" + data["sha"][-4:]:
        raise ValueError("incorrect UTC tag")
    for field in ("archives", "binaries"):
        digests = data[field]
        if (set(digests) != set(IMAGES) or len(set(digests.values())) != 4
                or any(not re.fullmatch("[a-f0-9]{64}", h) for h in digests.values())):
            raise ValueError(f"invalid {field}")
    return data


def check_bundle(folder, build, *, seal=False):
    expected = {}
    for target, digest in build["archives"].items():
        ext = "zip" if target.startswith("windows") else "tar.gz"
        expected[f"gocluster-{target}.{ext}"] = digest
    manifest = receipt.checksums(build["sha"], build["tag"], expected)
    if seal:
        with (folder / "SHA256SUMS").open("xb") as out:
            out.write(manifest)
    if {p.name for p in folder.iterdir()} != set(expected) | {"SHA256SUMS"}:
        raise ValueError("incorrect archive set")
    for path in folder.iterdir():
        if path.is_symlink() or not path.is_file() or path.stat().st_size > (
                4096 if path.name == "SHA256SUMS" else 576 << 20):
            raise ValueError("unsafe bundle entry")
    if (folder / "SHA256SUMS").read_bytes() != manifest:
        raise ValueError("incorrect checksums")
    for name, digest in expected.items():
        with (folder / name).open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError(f"changed archive {name}")


def go_version():
    return "go" + re.search(r"(?m)^go (\S+)$", Path("go.mod").read_text("utf-8"))[1]


def verify(row, target, run):
    system, arch = target.split("-")
    expected = {k: run[k] for k in ("sha", "run_id", "run_attempt", "base", "tag")}
    expected.update(binary_sha256=run["binaries"][target], archive_sha256=run["archives"][target],
                    target=target, image=IMAGES[target], native=arch,
                    system=system, go=go_version(), status="pass", checks=list(CHECKS))
    for key, value in expected.items():
        if row.get(key) != value:
            raise ValueError(f"invalid {key}")
    if not re.fullmatch(r"[\w.+-]{1,96}", row["image_version"]):
        raise ValueError("missing or malformed image version")
    if type(row["seconds"]) is not int or not 0 <= row["seconds"] <= 2700:
        raise ValueError("invalid duration")


def collect(root, run, result):
    failures = []
    if result != "success":
        failures.append("Native matrix did not succeed")
    prefix = "qualification-" + run["run_attempt"] + "-"
    folders = {prefix + name for name in IMAGES}
    if not root.is_dir() or {p.name for p in root.iterdir()} != folders:
        failures.append("Expected exactly four current-attempt artifact directories")
    hashes = set()
    lines = [f"### Release qualification for {run['sha']} (attempt {run['run_attempt']})",
             f"Baseline {run['base_tag']} ({run['base']}), intended tag {run['tag']}.", ""]
    for target in IMAGES:
        directory = root / (prefix + target)
        path = directory / "qualification.json"
        try:
            if (directory.is_symlink() or path.is_symlink() or not path.is_file()
                    or path.stat().st_size > 8192 or list(directory.iterdir()) != [path]):
                raise ValueError("missing or unexpected evidence")
            row = json.loads(path.read_bytes())
            if not isinstance(row, dict):
                raise ValueError("invalid record")
            if row.get("status") == "fail" and row.get("failed_step") in CHECKS:
                raise ValueError("failed at " + row["failed_step"] + " (see native job)")
            verify(row, target, run)
            if row["binary_sha256"] in hashes:
                raise ValueError("duplicate executable")
            hashes.add(row["binary_sha256"])
            lines.append(f"- {target} passed on {row['image']} {row['image_version']} "
                         f"with {row['go']} in {row['seconds']}s. Binary SHA-256 "
                         f"`{row['binary_sha256']}`, archive SHA-256 `{row['archive_sha256']}`.")
        except (OSError, KeyError, ValueError, TypeError) as error:
            failures.append(f"{target} — {error}")
    lines += [f"- FAIL — {reason}" for reason in failures]
    lines += ["", "Required checks include " + ", ".join(CHECKS) + ".",
              "H3 and SQLite run in native package tests, separately from the isolated node."]
    return "\n".join(lines), not failures


def main():
    temp = Path(os.environ["RUNNER_TEMP"])
    path = temp / "build.json"
    if sys.argv[1:] in (["check"], ["seal"]):
        path.write_text(os.environ["BUILD_RECORD"], encoding="utf-8")
        check_bundle(temp / "packages", load_identity(path), seal=sys.argv[1] == "seal")
        return 0

    gates = ("CI_RESULT", "RACE_RESULT", "BUILD_RESULT", "NATIVE_RESULT", "RECHECK_RESULT")
    failed = [key for key in gates if os.environ.get(key) != "success"]
    if os.environ.get("START_ATTEMPT") != os.environ["GITHUB_RUN_ATTEMPT"]:
        failed.append("partial rerun")
    try:
        path.write_text(os.environ["BUILD_RECORD"], encoding="utf-8")
        summary, ok = collect(temp / "results", load_identity(path), os.environ["NATIVE_RESULT"])
    except (OSError, KeyError, ValueError, TypeError) as error:
        summary, ok = f"Missing or invalid build evidence: {error}", False
    if failed:
        summary += "\nFailed or incomplete gates: " + ", ".join(failed)
    ok = ok and not failed
    summary += "\n\n**Qualification passed**" if ok else "\n\n**Qualification failed**"
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
        print(summary, file=stream)
    print(summary)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
