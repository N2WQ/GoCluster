"""Check the unreleased history of a committed main tip using the installed policy."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import push_maps
import release_coverage as coverage

TIMEOUT = 180
INPUTS = {
    "impact-main.go": "cmd/release_impact/main.go",
    "impact-entry.go": "cmd/release_impact/entry.go",
    "release.mod": "go.mod",
    "release.sum": "go.sum",
}


def worker(root, tip):
    # Resolve tags in the source repository. Then read only raw objects from
    # there: local trailer settings, notes and diff drivers must not affect
    # classification. No source from the outgoing tree is executed.
    coverage.HOOK_OUTPUT_LIMIT = 8 << 20
    objects = coverage.git("rev-parse", "--path-format=absolute", "--git-path", "objects").removesuffix("\n")
    for name in list(os.environ):
        if name.startswith(("GIT_", "GO", "CGO_")):
            del os.environ[name]
    os.environ.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
                      GIT_ATTR_NOSYSTEM="1", GIT_NO_LAZY_FETCH="1", GIT_ALLOW_PROTOCOL="",
                      GOWORK="off", GOENV="off", GOTOOLCHAIN="local", CGO_ENABLED="0",
                      GOFLAGS="-mod=readonly -buildvcs=false", GOPROXY="off", GOSUMDB="off")
    base = coverage.baseline(tip=tip)
    print(f"Checking release coverage from {base} to {tip}", file=sys.stderr)
    os.chdir(root)
    coverage.git("init", "--bare", "--quiet", "--template=")
    os.environ["GIT_OBJECT_DIRECTORY"] = objects
    # Keep the helper in an isolated module, never the checkout's module or
    # workspace. The installed go.mod and go.sum pin its YAML dependency.
    (root / "cmd/release_impact").mkdir(parents=True)
    for installed, path in INPUTS.items():
        shutil.copyfile(HERE / installed, root / path)
    try:
        coverage.cover(base, tip)
    except subprocess.CalledProcessError as exc:
        if exc.cmd[0] == "go":
            raise ValueError("release parser failed, check release files and the offline Go module cache") from exc
        raise

    # Report actual historical omissions first. Never accept coverage based
    # on stale policy when the outgoing checker or parser itself changed.
    files = coverage.paths("ls-tree", "-rz", "--name-only", tip, "--", "cmd/release_impact")
    helpers = {p for p in files if p.endswith(".go") and not p.endswith("_test.go")}
    if helpers != {p for p in INPUTS.values() if p.endswith(".go")}:
        raise ValueError("release helper layout changed, review the hook before pushing")
    for installed, path in [("release_coverage.py", "scripts/release_coverage.py"), *INPUTS.items()]:
        if coverage.read(tip, path) != (HERE / installed).read_text(encoding="utf-8"):
            raise ValueError(f"{path} differs from the installed copy, review and refresh hooks")


def check(tip):
    if not re.fullmatch("[0-9a-f]{40}", tip):
        raise ValueError("expected a full outgoing commit ID")
    with tempfile.TemporaryDirectory(prefix="gcrl-") as root:
        push_maps.supervise([sys.executable, "-I", "-B", str(Path(__file__).resolve()),
                             "--worker", root, tip], TIMEOUT)


if __name__ == "__main__":
    try:
        if len(sys.argv) == 4 and sys.argv[1] == "--worker":
            worker(Path(sys.argv[2]), sys.argv[3])
        else:
            tip, = sys.argv[1:]
            check(tip)
    except (OSError, ValueError, TypeError, subprocess.SubprocessError) as exc:
        if len(sys.argv) == 4:
            sys.exit("Release coverage: " + str(exc)[:1024])
        if not isinstance(exc, subprocess.CalledProcessError):
            print(f"Release coverage: {exc}", file=sys.stderr)
        sys.exit("Release coverage failed. Check local tags, tools and hook status. "
                 "See docs/runbooks/release-impact.md for correcting an unreleased commit.")
