"""Manage the shared hooks while no other Git operation is running."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile

sys.dont_write_bytecode = True
from commit_titles import BASE, baseline, git, require_history

# Exact stock git-lfs wrapper. Never guess what an unknown local hook does.
LFS_HASH = "a52d0510d0f8c75e27852156ec6f7791f0d8ed65fc58fcc368dd1de0a60a1d74"
NAMES = ("commit-msg", "pre-push")
STATE = "gocluster-titles"
CHECKER = Path(__file__).with_name("commit_titles.py")
SOURCES = {
    BASE.name: BASE,
    CHECKER.name: CHECKER,
    "push_maps.py": CHECKER.with_name("push_maps.py"),
    "command_fixture_process.py": CHECKER.with_name("command_fixture_process.py"),
    "codemap.go": CHECKER.parent.parent / "cmd" / "codemap" / "main.go",
}
MAP_BUNDLE = frozenset(SOURCES)
ROOT = CHECKER.parent.parent
SOURCES.update({
    "push_release.py": CHECKER.with_name("push_release.py"),
    "release_coverage.py": CHECKER.with_name("release_coverage.py"),
    "impact-main.go": ROOT / "cmd/release_impact/main.go",
    "impact-entry.go": ROOT / "cmd/release_impact/entry.go",
    "release.mod": ROOT / "go.mod",
    "release.sum": ROOT / "go.sum",
})
PREVIOUS = STATE + ".previous"


def redirected(path):
    # Windows junctions are not reported as symbolic links.
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    return stat.S_ISLNK(info.st_mode) or (
        os.name == "nt" and bool(info.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT))


def hooks_dir():
    common = Path(os.fsdecode(git("rev-parse", "--path-format=absolute", "--git-common-dir").strip()))
    paths = [common, *(common / "worktrees").glob("*")]
    for admin in paths:
        if not admin.is_dir():
            continue
        result = subprocess.run(["git", "--git-dir", str(admin), "config", "--get", "core.hooksPath"],
                                stdout=subprocess.PIPE)
        if result.returncode != 1:
            raise ValueError(f"check core.hooksPath override or inaccessible config in {admin}")
    hooks = common / "hooks"
    if os.path.lexists(hooks / PREVIOUS):
        raise ValueError(f"interrupted refresh, inspect {hooks / PREVIOUS} before recovery")
    if redirected(hooks) or any(redirected(hooks / name) for name in (*NAMES, STATE)):
        raise ValueError("refusing symlinked hook paths")
    return hooks


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fingerprints(files):
    return {p.name: [digest(p), stat.S_IMODE(p.stat().st_mode)] for p in files}


def wrapper(mode):
    python = shlex.quote(Path(sys.executable).as_posix())
    return (f'#!/bin/sh\nexec {python} -I -B "$(dirname "$0")/{STATE}/commit_titles.py" '
            f'{mode} "$@"\n').encode()


def inspect_install(hooks):
    state = hooks / STATE
    if redirected(state) or not state.is_dir():
        raise ValueError("title hooks are not installed")
    saved = state / "original-pre-push"
    # Accept both previous layouts for verified migration or removal only.
    members = {p.name for p in state.iterdir()} - {"manifest.json", saved.name}
    if members not in ({CHECKER.name, BASE.name}, MAP_BUNDLE, set(SOURCES)):
        raise ValueError("unexpected installation files, inspect before recovery")
    files = [hooks / name for name in NAMES] + [state / name for name in members]
    if redirected(saved):
        raise ValueError("refusing symlinked saved hook")
    if saved.exists():
        files.append(saved)
    manifest = state / "manifest.json"
    if any(redirected(p) or not p.is_file() for p in [*files, manifest]):
        raise ValueError("incomplete installation, inspect hooks before recovery")
    if json.loads(manifest.read_text()) != fingerprints(files):
        raise ValueError("modified installation, refusing to overwrite")
    if saved.exists() and digest(saved) != LFS_HASH:
        raise ValueError("unrecognized saved Git LFS hook")
    if any(not os.access(hooks / name, os.X_OK) for name in NAMES):
        raise ValueError("hook is not executable")
    return saved


def remove(hooks):
    saved = inspect_install(hooks)
    if saved.exists():
        os.replace(saved, hooks / "pre-push")
    else:
        (hooks / "pre-push").unlink()
    (hooks / "commit-msg").unlink()
    state = hooks / STATE
    for name in (*SOURCES, "manifest.json"):
        (state / name).unlink(missing_ok=True)
    state.rmdir()


def status(hooks):
    inspect_install(hooks)
    if not (hooks / STATE / "codemap.go").exists():
        raise ValueError("legacy installation, run refresh to enable code map checks")
    if not (hooks / STATE / "push_release.py").exists():
        raise ValueError("legacy installation, run refresh to enable release coverage checks")
    for name, source in SOURCES.items():
        installed = hooks / STATE / name
        actual, expected = installed.read_bytes(), source.read_bytes()
        if name == "codemap.go" or name not in MAP_BUNDLE:
            actual = actual.replace(b"\r\n", b"\n")
            expected = expected.replace(b"\r\n", b"\n")
        if actual != expected:
            raise ValueError(f"installed copy differs for {name}, run refresh")


def stage_bundle(stage, launchers, saved):
    bundle = stage / STATE
    bundle.mkdir()
    for name, source in SOURCES.items():
        if redirected(source) or not source.is_file():
            raise ValueError(f"missing or symlinked hook source: {source}")
        shutil.copyfile(source, bundle / name)
    if saved.exists():
        shutil.copy2(saved, bundle / "original-pre-push")
    manifest = fingerprints([*bundle.iterdir(), *(launchers / n for n in NAMES)])
    (bundle / "manifest.json").write_text(json.dumps(manifest))
    return bundle


def refresh(hooks):
    baseline()
    require_history()
    saved = inspect_install(hooks)
    state = hooks / STATE
    previous = hooks / PREVIOUS
    if os.path.lexists(previous):
        raise ValueError(f"interrupted refresh, inspect {previous} before recovery")
    # Keep both launchers and the original interpreter. The old bundle stays
    # outside the temporary directory so failed recovery cannot discard it.
    with tempfile.TemporaryDirectory(dir=hooks) as tmp:
        bundle = stage_bundle(Path(tmp), hooks, saved)
        inspect_install(hooks)
        state.rename(previous)
        try:
            bundle.rename(state)
            status(hooks)
            previous.rename(Path(tmp) / PREVIOUS)
        except BaseException:
            if not bundle.exists():
                state.rename(bundle)
            previous.rename(state)
            raise


def install(hooks):
    baseline()
    require_history()
    hooks.mkdir(exist_ok=True)
    state = hooks / STATE
    push = hooks / "pre-push"
    lfs = push.exists()
    if state.exists() or (hooks / "commit-msg").exists():
        raise ValueError("existing installation or commit-msg hook, inspect before installing")
    if lfs and (digest(push) != LFS_HASH or not os.access(push, os.X_OK)):
        raise ValueError("unrecognized pre-push hook, refusing to overwrite")
    # Stage on the same filesystem. Publish complete dependencies before the
    # launchers. Preserve the LFS entry point until the atomic replacement.
    with tempfile.TemporaryDirectory(dir=hooks) as tmp:
        stage = Path(tmp)
        for name, mode in zip(NAMES, ("message", "push-lfs" if lfs else "push")):
            path = stage / name
            path.write_bytes(wrapper(mode))
            path.chmod(0o755)
        bundle = stage_bundle(stage, stage, push)
        bundle.rename(state)
        created = []
        try:
            for name in NAMES:
                target = hooks / name
                if name == "pre-push" and lfs:
                    if digest(target) != LFS_HASH:
                        raise ValueError("pre-push changed during installation")
                    os.replace(stage / name, target)
                else:
                    os.link(stage / name, target)
                created.append(target)
            status(hooks)
        except BaseException:
            for target in reversed(created):
                if target == push and lfs:
                    os.replace(state / "original-pre-push", target)
                else:
                    target.unlink()
            state.rename(bundle)
            raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("install", "status", "refresh", "remove"))
    action = parser.parse_args().action
    hooks = hooks_dir()
    if action == "install":
        install(hooks)
    elif action == "refresh":
        refresh(hooks)
    elif action == "remove":
        remove(hooks)
    else:
        status(hooks)
    print(f"{action} OK in {hooks}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        sys.exit(f"Commit hooks: {exc}")
