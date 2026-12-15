"""Accept exactly four native results from one complete Actions attempt."""

import json
import os
from pathlib import Path
import re
import sys

# Independent of matrix expansion. Removing or renaming a job cannot shrink
# the required target set. The image version is evidence, not a fixed pin.
IMAGES = {
    "windows-amd64": "windows-latest",
    "windows-arm64": "windows-11-arm",
    "linux-amd64": "ubuntu-24.04",
    "linux-arm64": "ubuntu-24.04-arm",
}
CHECKS = ("host", "fixtures", "build", "installation", "h3", "sqlite",
          "isolation", "models", "telnet", "shutdown", "cleanup")


def identity():
    return {k: os.environ["GITHUB_" + k.upper()] for k in ("sha", "run_id", "run_attempt")}


def go_version():
    return "go" + re.search(r"(?m)^go (\S+)$", Path("go.mod").read_text("utf-8"))[1]


def verify(row, target, run):
    system, arch = target.split("-")
    expected = dict(run, target=target, image=IMAGES[target], native=arch,
                    system=system, go=go_version(), status="pass", checks=list(CHECKS))
    for key, value in expected.items():
        if row.get(key) != value:
            raise ValueError(f"invalid {key}")
    for key in ("binary_sha256", "archive_sha256"):
        if not re.fullmatch("[a-f0-9]{64}", row[key]):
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
    lines = [f"### Native qualification for {run['sha']} (attempt {run['run_attempt']})", ""]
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


if __name__ == "__main__":
    summary, ok = collect(Path(os.environ["RUNNER_TEMP"]) / "results", identity(),
                          os.environ["MATRIX_RESULT"])
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as stream:
        print(summary, file=stream)
    print(summary)
    sys.exit(0 if ok else 1)
