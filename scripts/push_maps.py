"""Check one committed tree without using a checkout, index or Git filters."""
import json
import os
from pathlib import Path, PureWindowsPath
import re
import shutil
import signal
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
GENERATOR = HERE / "codemap.go" if HERE.name == "gocluster-titles" else HERE.parent / "cmd/codemap/main.go"
TIMEOUT = 180
MAX_BYTES = 256 << 20
MAX_FILES = 20000
GIT = ["git", "--no-replace-objects"]


def reserved(part):
    if hasattr(os.path, "isreserved"):
        return os.path.isreserved(part)
    return os.name == "nt" and PureWindowsPath(part).is_reserved()


def relative(name):
    # A Git path need not be a safe native path. Never follow links or allow
    # Windows drive, device, stream, parent or separator aliases.
    if not name or "\\" in name or ":" in name or any(
            not part or part.endswith((" ", ".")) or part.lower() == ".git" or
            reserved(part) for part in name.split("/")):
        raise ValueError(f"unsafe snapshot path: {name!r}")
    return name


def snapshot(tip, root):
    # Raw objects preserve committed bytes even with export-ignore, LFS, sparse
    # checkouts, CRLF conversion or a different active branch.
    with subprocess.Popen([*GIT, "ls-tree", "-rlz", "--full-tree", tip],
                          stdout=subprocess.PIPE) as tree:
        listing = tree.stdout.read((8 << 20) + 1)
        if len(listing) > 8 << 20:
            tree.kill()
            raise ValueError("code map tree listing too large")
        if tree.wait() or not listing.endswith(b"\0"):
            raise ValueError("cannot inventory committed files")
    entries = []
    directories = set()
    total = 0
    with tempfile.TemporaryFile() as requests:
        for row in listing[:-1].split(b"\0"):
            header, name = row.split(b"\t", 1)
            mode, kind, oid, size = header.split()
            if mode not in (b"100644", b"100755") or kind != b"blob":
                raise ValueError(f"unsupported non-file entry: {name!r}")
            total += int(size)
            if total > MAX_BYTES or len(entries) >= MAX_FILES:
                raise ValueError("code map snapshot exceeds file or byte limit")
            name = relative(name.decode())
            # Create each exact directory spelling once. A second spelling
            # resolving to the same Windows directory must fail, not merge.
            parts = name.split("/")
            for depth in range(1, len(parts)):
                directory = "/".join(parts[:depth])
                if directory not in directories:
                    (root / directory).mkdir()
                    directories.add(directory)
            entries.append((name, oid, int(size)))
            requests.write(oid + b"\n")
        requests.seek(0)
        with subprocess.Popen([*GIT, "cat-file", "--batch"], stdin=requests,
                              stdout=subprocess.PIPE) as blobs:
            try:
                for name, oid, size in entries:
                    if blobs.stdout.readline(128) != oid + b" blob " + str(size).encode() + b"\n":
                        raise ValueError(f"unexpected Git blob for {name}")
                    path = root / name
                    with path.open("xb") as out:
                        while size:
                            chunk = blobs.stdout.read(min(size, 1 << 20))
                            if not chunk:
                                raise ValueError(f"incomplete Git blob for {name}")
                            out.write(chunk)
                            size -= len(chunk)
                    if blobs.stdout.read(1) != b"\n":
                        raise ValueError(f"invalid Git blob boundary for {name}")
            except BaseException:
                blobs.kill()
                raise
            if blobs.wait():
                raise ValueError("could not read committed objects")
    return {name for name, _, _ in entries}, directories


def validate_inputs(root, files, directories):
    # Do not let Go or findRepoRoot climb into a module above the snapshot.
    for required in ("go.mod", "docs/code-maps/manifest.json", "docs/decision-log.md",
                     "cmd/codemap/main.go"):
        if required not in files:
            raise ValueError(f"missing committed input: {required}")
    tool = root / "cmd/codemap"
    if (sorted(p.name for p in tool.glob("*.go") if not p.name.endswith("_test.go")) != ["main.go"]
            or (tool / "main.go").read_bytes().replace(b"\r\n", b"\n") !=
            GENERATOR.read_bytes().replace(b"\r\n", b"\n")):
        raise ValueError("generator differs from trusted copy; review and refresh hooks")
    manifest = json.loads((root / "docs/code-maps/manifest.json").read_bytes())
    if set(manifest) != {"version", "maps"} or not manifest["maps"]:
        raise ValueError("missing or empty code map manifest")
    for spec in manifest["maps"]:
        if set(spec) != {"id", "title", "packages", "output"}:
            raise ValueError("invalid code map fields")
        if relative(spec["output"]) not in files:
            raise ValueError(f"missing committed map: {spec['output']}")
        for package in spec["packages"]:
            if not re.fullmatch(r"\./[\w/-]+", package) or relative(package[2:]) not in directories:
                raise ValueError(f"invalid mapped package: {package}")
    # Match the decision-log columns consumed by cmd/codemap.loadADRs.
    for line in (root / "docs/decision-log.md").read_text(encoding="utf-8").split("\n"):
        line = line.strip()
        if not line.startswith("|") or not line.endswith("|"):
            continue
        cells = [cell.strip() for cell in line[1:-1].split("|")]
        if len(cells) >= 8 and cells[0].startswith("ADR-") and cells[7].count("`") >= 2:
            name = cells[7].split("`")[1].strip()
            if name and "<" not in name and relative(name) not in files:
                raise ValueError(f"missing decision record: {name}")


def worker(root, tip):
    files, directories = snapshot(tip, root)
    validate_inputs(root, files, directories)
    go = shutil.which("go")
    if not go or not Path(go).is_absolute():
        raise ValueError("Go toolchain missing from PATH")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GO", "GIT_", "CGO_"))}
    env.update(GOWORK="off", GOENV="off", GOTOOLCHAIN="local", CGO_ENABLED="0",
               GOFLAGS="-mod=readonly -buildvcs=false", GOPROXY="off", GOSUMDB="off")
    # Ask Go to parse replacements, including quoted paths and grouped directives.
    module = json.loads(subprocess.check_output([go, "mod", "edit", "-json"], cwd=root, env=env))
    for replacement in module.get("Replace") or []:
        target = replacement["New"]
        if not target.get("Version"):
            path = target["Path"]
            if not path.startswith("./") or relative(path[2:]) + "/go.mod" not in files:
                raise ValueError(f"invalid local module replacement: {path}")
    subprocess.run([go, "run", str(GENERATOR), "check", "-all"], cwd=root, env=env, check=True)


def supervise(command, timeout):
    # The outer process owns the directory until the worker and its children
    # retire. On Windows the wrapper joins the job before launching the worker.
    if os.name == "nt":
        sys.path.insert(0, str(HERE))
        from command_fixture_process import ToolJob
        job = ToolJob()
        try:
            subprocess.run([sys.executable, "-I", "-B", str(HERE / "command_fixture_process.py"), *command],
                           env={**os.environ, "GOCLUSTER_TEST_TOOL_JOB": job.name},
                           timeout=timeout, check=True)
        finally:
            try:
                job.join(terminate=True)
            finally:
                job.close()
    else:
        with subprocess.Popen(command, start_new_session=True) as process:
            try:
                status = process.wait(timeout)
                if status:
                    raise subprocess.CalledProcessError(status, command)
            finally:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


def check(revision):
    tip = subprocess.check_output([*GIT, "rev-parse", "--verify", "--end-of-options",
                                   revision + "^{commit}"], timeout=15).decode().strip()
    print(f"Checking code maps at {tip}", file=sys.stderr)
    with tempfile.TemporaryDirectory(prefix="gcm-") as directory:
        supervise([sys.executable, "-I", "-B", str(Path(__file__).resolve()),
                   "--worker", directory, tip], TIMEOUT)


if __name__ == "__main__":
    try:
        if len(sys.argv) == 4 and sys.argv[1] == "--worker":
            worker(Path(sys.argv[2]), sys.argv[3])
        else:
            revision, = sys.argv[1:]
            check(revision)
    except (OSError, ValueError, TypeError, subprocess.SubprocessError) as exc:
        if len(sys.argv) == 4:
            sys.exit(f"Code maps: {exc}")
        if not isinstance(exc, subprocess.CalledProcessError):
            print(f"Code maps: {exc}", file=sys.stderr)
        sys.exit("Code maps: verification failed. Check tools and inputs. For stale maps run "
                 "go run ./cmd/codemap generate -all and include the outputs in the commit.")
