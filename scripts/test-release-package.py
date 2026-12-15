"""Check four locally built fixture archives against Git, without using packager code.

Run from the clean fixture checkout with Python 3.12+. Use only trusted test builds.
One native executable runs with --version in a disposable directory.
"""

import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import stat
import struct
import subprocess
import tarfile
import tempfile
import zipfile


TARGETS = {f"{system}-{arch}": f"gocluster-{system}-{arch}.{extension}"
           for system, extension in (("windows", "zip"), ("linux", "tar.gz"))
           for arch in ("amd64", "arm64")}
DOCS = {
    "docs/OPERATOR_GUIDE.md": "docs/OPERATOR_GUIDE.md",
    "docs/clublog.md": "docs/clublog.md",
    "licenses/go-sqlite3-LICENSE.txt": "third_party/go-sqlite3/LICENSE",
    "licenses/go-sqlite3-engine-LICENSE.txt": "third_party/go-sqlite3/engine/LICENSE",
    "licenses/go-LICENSE.txt": "third_party/go-sqlite3/provenance/GO-LICENSE.txt",
}
MODELS = {"data/fcc/allowlist.txt", "data/rbn/priors/confusion_model.json",
          "data/rbn/priors/spotter_reliability.txt", "data/rbn/priors/spotter_reliability_cw.txt",
          "data/rbn/priors/spotter_reliability_rtty.txt"}


def require(condition, reason):
    # Keep checks enabled even under PYTHONOPTIMIZE.
    if not condition:
        raise ValueError(reason)


def git(*args):
    return subprocess.check_output(["git", *args], timeout=30)


def source_inventory(commit):
    require(git("rev-parse", "HEAD").decode().strip() == commit, "fixture commit mismatch")
    paths = git("ls-tree", "-rz", "--name-only", commit, "--", "data/config", "data/h3", "data/cty")
    files = {p: p for p in paths.decode().split("\0") if p}
    files.update(DOCS)
    files["data/peers/topology.db"] = "data/peers/topology.db"
    require("data/config/openai.yaml" not in files, "private configuration")
    expected = {}
    for name, path in files.items():
        blob = git("cat-file", "blob", f"{commit}:{path}")
        expected[name] = len(blob), hashlib.sha256(blob).hexdigest()
    for name in MODELS:
        pointer = git("cat-file", "blob", f"{commit}:{name}")
        match = re.fullmatch(rb"version https://git-lfs.github.com/spec/v1\noid sha256:([a-f0-9]{64})\nsize (\d+)\n?", pointer)
        require(match, f"invalid committed LFS pointer for {name}")
        expected[name] = int(match[2]), match[1].decode()
    return expected


def inspect_executable(path, target, args):
    system, arch = target.split("-")
    with path.open("rb") as stream:
        header = stream.read(64)
        if system == "windows":
            require(header[:2] == b"MZ", "missing PE header")
            stream.seek(int.from_bytes(header[60:64], "little"))
            machine = {"arm64": 0xAA64, "amd64": 0x8664}[arch]
            require(stream.read(6) == struct.pack("<4sH", b"PE\0\0", machine), "wrong PE machine")
        else:
            require(header[:6] == b"\x7fELF\x02\x01", "expected ELF64 little endian")
            require(struct.unpack_from("<HH", header, 16) == (2, 183 if arch == "arm64" else 62),
                    "wrong ELF machine or type")
            stream.seek(struct.unpack_from("<Q", header, 32)[0])
            size, count = struct.unpack_from("<HH", header, 54)
            require(size == 56 and 0 < count <= 256, "invalid ELF program header table")
            types = {struct.unpack_from("<I", stream.read(size))[0] for _ in range(count)}
            require(1 in types and not types.intersection({2, 3}), "dynamic Linux executable")

    info = json.loads(subprocess.check_output(["go", "version", "-m", "-json", path], timeout=30))
    settings = {row["Key"]: row["Value"] for row in info["Settings"]}
    required = {"GOOS": system, "GOARCH": arch, "CGO_ENABLED": "0", "-trimpath": "true",
                "vcs.revision": args.commit, "vcs.modified": "false"}
    require(info["Path"] == "dxcluster" and required.items() <= settings.items(), "wrong Go build")
    host_arch = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine().lower(), platform.machine().lower())
    if (system, arch) == (platform.system().lower(), host_arch):
        output = subprocess.check_output([path, "--version"], cwd=path.parent, text=True, timeout=20)
        fields = dict(line.split(": ", 1) for line in output.splitlines())
        require({k: v.strip() for k, v in fields.items()} == {
            "Product version": args.tag[:6], "Release tag": args.tag, "Commit": args.short,
            "Built": args.built, "Go": info["GoVersion"]}, "incorrect native version stamp")
        print(target, "native --version passed")


def inspect_archive(args, target, expected, directory):
    windows = target.startswith("windows-")
    binary = "gocluster.exe" if windows else "gocluster"
    generated = {"binaries.json", "README.md", "data/config-bundle.json"}
    if args.base:
        generated.update(("UPGRADE.md", "CONFIG-DIFF.md"))
    required = expected.keys() | generated | {binary}
    directories = {str(parent).replace("\\", "/") for path in required for parent in Path(path).parents}
    data, seen = {}, set()
    source = args.dir / TARGETS[target]
    with (zipfile.ZipFile(source) if windows else tarfile.open(source, "r:gz")) as archive:
        for entry in (archive.infolist() if windows else archive):
            raw = entry.orig_filename if windows else entry.name
            name = raw.removeprefix("ready_to_run/").removesuffix("/")
            is_dir = entry.is_dir() if windows else entry.isdir()
            if raw in {"ready_to_run/", "ready_to_run"} and is_dir:
                name = "."
            else:
                require(raw.startswith("ready_to_run/") and name not in ("", "."), f"unexpected root {raw}")
            require(name not in seen, f"duplicate {name}")
            seen.add(name)
            if windows:
                mode = stat.S_IFMT(entry.external_attr >> 16)
                require(mode in (0, stat.S_IFDIR if is_dir else stat.S_IFREG), f"unsafe ZIP entry {raw}")
            else:
                require(is_dir or entry.isreg() and not entry.issparse(), f"unsafe TAR entry {raw}")
                expected_mode = 0o755 if is_dir or name == binary else 0o644
                require(entry.mode == expected_mode, f"wrong Linux permissions for {name}")
            if is_dir:
                require(name in directories, f"unexpected directory {name}")
                continue
            require(name in required, f"unexpected file {raw}")
            size = entry.file_size if windows else entry.size
            if name == binary:
                require(0 < size <= 256 << 20, "invalid executable size")
                if windows:
                    archive.extract(entry, directory)
                else:
                    archive.extract(entry, directory, filter="data")
                continue
            if name in expected:
                require(size == expected[name][0], f"size mismatch {name}")
            else:
                require(0 < size <= 4 << 20, f"invalid generated size {name}")
            with (archive.open(entry) if windows else archive.extractfile(entry)) as stream:
                if name in expected:
                    require(hashlib.file_digest(stream, "sha256").hexdigest() == expected[name][1],
                            f"committed content mismatch {name}")
                else:
                    data[name] = stream.read(size).decode("utf-8")
    require(required <= seen, f"missing files {sorted(required - seen)}")
    executable = directory / "ready_to_run" / binary
    with executable.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    manifest = json.loads(data.pop("binaries.json"))
    require(len(manifest) == 1 and manifest[0]["file"] == binary and manifest[0]["sha256"].lower() == digest,
            "binary manifest mismatch")
    inspect_executable(executable, target, args)
    readme = data.pop("README.md")
    port = re.findall(rb"(?m)^  port:\s+(\d+)", git("cat-file", "blob", args.commit + ":data/config/runtime.yaml"))
    system, arch = target.split("-")
    require(f"{system.capitalize()} {arch}" in readme and len(port) == 1
            and f"telnet localhost {port[0].decode()}" in readme
            and (r".\gocluster.exe" if windows else "./gocluster") in readme, "wrong installation guide")
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, required=True)
    for name in ("commit", "short", "built", "tag", "base"):
        parser.add_argument("--" + name, required=name != "base")
    args = parser.parse_args()
    require(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", args.built), "expected UTC timestamp")
    date = datetime.datetime.fromisoformat(args.built).strftime("%y%m%d")
    require(args.tag == date + "r" + args.commit[-4:] and args.commit.startswith(args.short)
            and len(args.short) >= 12, "inconsistent release identity")
    expected = source_inventory(args.commit)
    common = None
    for target in TARGETS:
        with tempfile.TemporaryDirectory() as tmp:
            data = inspect_archive(args, target, expected, Path(tmp).resolve())
        require(common is None or common == data, f"generated common files differ for {target}")
        common = data
    yaml = [{"path": path, "sha256": expected[path][1]} for path in sorted(expected)
            if path.startswith("data/config/") and path.endswith((".yaml", ".yml"))]
    require(json.loads(common["data/config-bundle.json"]) == {
        "format_version": 1, "source_commit": args.commit, "dirty_preview": False,
        "release_tag": args.tag, "files": yaml}, "configuration bundle mismatch")
    if args.base:
        for value in (args.base, args.commit, args.tag, args.built, *TARGETS.values()):
            require(value in common["UPGRADE.md"], f"missing upgrade reference {value}")
        for value in (args.base, args.commit):
            require(value in common["CONFIG-DIFF.md"], f"incorrect config comparison {value}")
    print("All four archives agree with the fixture commit and release identity.")


if __name__ == "__main__":
    main()
