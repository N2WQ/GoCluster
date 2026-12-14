"""Install or remove the shared hooks while no other Git operation is running."""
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
    if hooks.is_symlink() or any((hooks / name).is_symlink() for name in (*NAMES, STATE)):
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
    if not state.exists():
        raise ValueError("title hooks are not installed")
    saved = state / "original-pre-push"
    files = [hooks / name for name in NAMES] + [state / CHECKER.name, state / BASE.name]
    if saved.exists():
        files.append(saved)
    expected = {p.name for p in files if p.parent == state} | {"manifest.json"}
    if {p.name for p in state.iterdir()} != expected:
        raise ValueError("unexpected installation files, inspect before recovery")
    if any(p.is_symlink() or not p.is_file() for p in files):
        raise ValueError("incomplete installation, inspect hooks before recovery")
    if json.loads((state / "manifest.json").read_text()) != fingerprints(files):
        raise ValueError("modified installation, refusing to overwrite")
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
    for name in (BASE.name, CHECKER.name, "manifest.json"):
        (state / name).unlink()
    state.rmdir()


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
        bundle = stage / STATE
        bundle.mkdir()
        for source in (BASE, CHECKER):
            shutil.copyfile(source, bundle / source.name)
        if lfs:
            shutil.copy2(push, bundle / "original-pre-push")
        for name, mode in zip(NAMES, ("message", "push-lfs" if lfs else "push")):
            path = stage / name
            path.write_bytes(wrapper(mode))
            path.chmod(0o755)
        manifest = fingerprints([*bundle.iterdir(), *(stage / n for n in NAMES)])
        (bundle / "manifest.json").write_text(json.dumps(manifest))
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
            inspect_install(hooks)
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
    parser.add_argument("action", choices=("install", "status", "remove"))
    action = parser.parse_args().action
    hooks = hooks_dir()
    if action == "install":
        install(hooks)
    elif action == "remove":
        remove(hooks)
    else:
        inspect_install(hooks)
        for source in (BASE, CHECKER):
            if digest(source) != digest(hooks / STATE / source.name):
                raise ValueError("installed copy differs, remove and reinstall to refresh")
    print(f"{action} OK in {hooks}")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        sys.exit(f"Commit hooks: {exc}")
