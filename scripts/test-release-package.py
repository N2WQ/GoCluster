"""Independently inspect all four release packages against a clean Git checkout.

Unless --static-only is specified, trusted local builds also run --version
on the matching host in a disposable directory.
"""

import argparse
import datetime
from pathlib import Path
import platform
import re
import subprocess
import tempfile

from qualification.payload import TARGETS, inspect_archive, require, source_inventory


def check_local_version(root, target, args):
    system, arch = target.split("-")
    host_arch = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine().lower(), platform.machine().lower())
    if (system, arch) == (platform.system().lower(), host_arch):
        path = root / "package" / ("gocluster.exe" if system == "windows" else "gocluster")
        version = subprocess.check_output(["go", "env", "GOVERSION"], text=True, timeout=30).strip()
        output = subprocess.check_output([path, "--version"], cwd=path.parent, text=True, timeout=20)
        fields = dict(line.split(": ", 1) for line in output.splitlines())
        require({k: v.strip() for k, v in fields.items()} == {
            "Product version": args.tag[:6], "Release tag": args.tag, "Commit": args.short,
            "Built": args.built, "Go": version}, "incorrect native version stamp")
        print(target, "native --version passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, required=True)
    for name in ("commit", "short", "built", "tag", "base"):
        parser.add_argument("--" + name, required=name != "base")
    parser.add_argument("--static-only", action="store_true", help="never run a packaged executable")
    parser.add_argument("--base-tag")
    args = parser.parse_args()
    require(bool(args.base) == bool(args.base_tag), "incomplete baseline")
    require(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", args.built), "expected UTC timestamp")
    date = datetime.datetime.fromisoformat(args.built).strftime("%y%m%d")
    require(args.tag == date + "r" + args.commit[-4:] and args.commit.startswith(args.short)
            and len(args.short) >= 12, "inconsistent release identity")
    expected = source_inventory(args.commit)
    identity = dict(sha=args.commit, base=args.base, base_tag=args.base_tag, tag=args.tag, built=args.built)
    common = None
    for target in TARGETS:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            data, _ = inspect_archive(root, args.dir, target, identity, expected)
            if not args.static_only:
                check_local_version(root, target, args)
        require(common is None or common == data, f"generated common files differ for {target}")
        common = data
    if args.base:
        from release_notes import verify
        verify(common, identity)
    print("All four archives agree with the fixture commit and release identity.")


if __name__ == "__main__":
    main()
