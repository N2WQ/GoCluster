"""One hosted leg. Run from the repository root on a disposable runner only."""

import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time
import uuid

import payload
import report

HERE = Path(__file__).resolve().parent
CASES = {"dxcluster/pathreliability": "TestS6H3IndependentMappingBoundaries",
         "dxcluster/peer": "TestTopologyLegacyRowSurvivesReopen"}


def output(*args):
    return subprocess.check_output(args, text=True, timeout=30).strip()


def clean(sha):
    if output("git", "rev-parse", "HEAD") != sha or output("git", "status", "--porcelain"):
        raise RuntimeError("expected the clean event commit")


def host(target):
    if os.name == "nt":
        cpu = output("pwsh", "-NoProfile", "-Command",
                     "$r = [Runtime.InteropServices.RuntimeInformation]; "
                     "if ($r::ProcessArchitecture -ne $r::OSArchitecture) { exit 1 }; "
                     "$r::OSArchitecture").lower()
    else:
        cpu = platform.machine().lower()
    native = {"x64": "amd64", "x86_64": "amd64", "aarch64": "arm64", "arm64": "arm64"}[cpu]
    system = platform.system().lower()
    image = os.environ["QUALIFICATION_IMAGE"]
    if (image != report.IMAGES[target] or target != f"{system}-{native}"
            or os.environ["RUNNER_ARCH"].lower() != {"amd64": "x64", "arm64": "arm64"}[native]):
        raise RuntimeError("runner does not match requested platform")
    env = json.loads(output("go", "env", "-json", "GOOS", "GOARCH", "GOHOSTOS",
                            "GOHOSTARCH", "CGO_ENABLED", "GOVERSION"))
    if env != dict(GOOS=system, GOARCH=native, GOHOSTOS=system, GOHOSTARCH=native,
                   CGO_ENABLED="0", GOVERSION=report.go_version()):
        raise RuntimeError(f"unexpected Go environment {env}")
    return dict(system=system, native=native, image=image, image_version=os.environ["ImageVersion"],
                go=env["GOVERSION"])


def verify_events(events, package, case):
    # A package PASS alone also occurs when -run matches nothing.
    sequence = []
    for line in events:
        event = json.loads(line)
        if event.get("Package") != package or event.get("Action") in ("skip", "fail"):
            raise RuntimeError("unexpected test event")
        if event["Action"] != "output":
            sequence.append((event.get("Test"), event["Action"]))
    if sequence != [(None, "start"), (case, "run"), (case, "pass"), (None, "pass")]:
        raise RuntimeError(f"expected one uncached {package}::{case} pass")


def native_test(package, case):
    if os.name == "nt":
        # Do not bypass the native runner or replace its saved image paths.
        command = (f"$opts = @{{ Packages = @('{package}'); Run = '^{case}$'; "
                   f"RequireCases = @('{package}::{case}'); Timeout = '180s' }}; "
                   "./scripts/test-windows.ps1 @opts -PrepareOnly; "
                   "./scripts/test-windows.ps1 @opts")
        subprocess.run(["pwsh", "-NoProfile", "-Command", "$ErrorActionPreference='Stop'; " + command],
                       check=True, timeout=600)
    else:
        result = subprocess.run(["go", "test", "-count=1", "-json", "-timeout=180s",
                                 "-run", "^" + case + "$", package], stdout=subprocess.PIPE,
                                timeout=600)
        if result.returncode:
            print(result.stdout[-4096:].decode(errors="replace"))
            result.check_returncode()
        verify_events(result.stdout.splitlines(), package, case)


def build_helpers(folder):
    # The only product executable tested here must come from the producer's
    # archive. The two native tools only prepare and check the smoke config.
    tools = []
    for name in ("release_smoke_config", "release_assets"):
        dest = folder / (name + (".exe" if os.name == "nt" else ""))
        subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-buildvcs=true",
                        "-o", dest, "./cmd/" + name], check=True, timeout=600)
        tools.append(dest)
    return tools


def qualify(row, temp, bundle, build):
    checks = row["checks"]
    clean(row["sha"])
    row.update(host(row["target"]))
    checks.append("host")
    subprocess.run([sys.executable, "-B", HERE / "fixtures.py"],
                   timeout=120, check=True)
    checks.append("fixtures")
    with tempfile.TemporaryDirectory(dir=temp) as folder:
        config, assets = build_helpers(Path(folder))
        clean(row["sha"])
        root = Path(folder) / ("gocluster-release-smoke-" + uuid.uuid4().hex)
        root.mkdir()
        target = row["target"]
        hashes = payload.prepare(root, bundle, target, build)
        if hashes != dict(binary_sha256=build["binaries"][target], archive_sha256=build["archives"][target]):
            raise RuntimeError("installation does not match the expected archive and executable")
        row.update(hashes)
        checks.append("installation")
        for label, (pkg, case) in zip(("h3", "sqlite"), CASES.items(), strict=True):
            native_test(pkg, case)
            checks.append(label)
        try:
            subprocess.run([sys.executable, "-B", HERE / "smoke.py", root / "package", config, assets,
                            build["tag"], build["short"], build["built"], row["go"]],
                           check=True, timeout=270)
        finally:
            # Preserve the last completed stage even if the probe aborts.
            progress = root / "checks"
            if progress.is_file() and progress.stat().st_size < 128:
                for check in progress.read_text("ascii").splitlines():
                    if check == "cleanup" or check != report.CHECKS[len(checks)]:
                        raise RuntimeError("unexpected smoke result")
                    checks.append(check)
        if checks != list(report.CHECKS[:-1]):
            raise RuntimeError("incomplete smoke evidence")
    clean(row["sha"])
    checks.append("cleanup")


def main(target, bundle, identity_path):
    temp = Path(os.environ["RUNNER_TEMP"])
    if (os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted"
            or os.environ.get("GITHUB_REPOSITORY", "").lower() != "n2wq/gocluster"
            or os.environ.get("GITHUB_REF") != "refs/heads/qualify-stage3"
            or os.environ.get("GITHUB_EVENT_NAME") != "push" or not temp.is_absolute()):
        raise RuntimeError("qualification requires a dedicated hosted branch push")
    row = dict(report.identity(), target=target, status="fail", checks=[])
    start = time.monotonic()
    try:
        build = report.load_identity(identity_path)
        row.update(base=build["base"], tag=build["tag"])
        qualify(row, temp, bundle, build)
        row["status"] = "pass"
    finally:
        row["seconds"] = int(time.monotonic() - start)
        if row["status"] != "pass":
            row["failed_step"] = report.CHECKS[len(row["checks"])]
        with (temp / "qualification.json").open("x", encoding="utf-8") as out:
            json.dump(row, out)
        print(json.dumps(row))


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]))
