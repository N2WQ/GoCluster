"""Build and inspect a disposable installation. No executable is launched here."""

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import subprocess
import tarfile
import zipfile


def _header(binary, target):
    # Read the loader's fields independently of Go and the job's architecture.
    system, arch = target.split("-")
    with binary.open("rb") as f:
        head = f.read(64)
        if system == "windows":
            if len(head) != 64 or head[:2] != b"MZ":
                raise ValueError("missing DOS header")
            f.seek(struct.unpack_from("<I", head, 60)[0])
            pe = f.read(26)
            machine = {"amd64": 0x8664, "arm64": 0xAA64}[arch]
            if (len(pe) != 26 or pe[:6] != struct.pack("<4sH", b"PE\0\0", machine)
                    or pe[24:] != b"\x0b\x02"):
                raise ValueError(f"expected PE32+ {arch}")
            return

        machine = {"amd64": 62, "arm64": 183}[arch]
        if (system != "linux" or len(head) != 64 or head[:7] != b"\x7fELF\x02\x01\x01"
                or struct.unpack_from("<HH", head, 16) != (2, machine)):
            raise ValueError(f"expected ELF64 executable for {target}")
        offset, = struct.unpack_from("<Q", head, 32)
        size, count = struct.unpack_from("<HH", head, 54)
        if size != 56 or not 1 <= count <= 256 or offset + count * size > binary.stat().st_size:
            raise ValueError("invalid ELF program header table")
        f.seek(offset)
        kinds = {struct.unpack_from("<I", f.read(size))[0] for _ in range(count)}
        # Plain Go ET_EXEC needs PT_LOAD but neither PT_INTERP nor PT_DYNAMIC.
        # Rejecting the entire dynamic section also excludes DT_NEEDED libraries.
        if 1 not in kinds or kinds.intersection({2, 3}):
            raise ValueError("expected static Linux binary")


def _metadata(info, target, sha, version):
    if info["GoVersion"] != version:
        raise ValueError("embedded Go version differs from native toolchain")
    system, arch = target.split("-")
    settings = {row["Key"]: row["Value"] for row in info["Settings"]}
    expected = {
        "GOOS": system, "GOARCH": arch, "CGO_ENABLED": "0", "-trimpath": "true",
        "-buildmode": "exe", "vcs": "git", "vcs.revision": sha, "vcs.modified": "false",
    }
    if info["Path"] != "dxcluster" or len(settings) != len(info["Settings"]):
        raise ValueError("unexpected main package or duplicate build setting")
    for key, value in expected.items():
        if settings.get(key) != value:
            raise ValueError(f"unexpected Go build setting {key}, expected {value}")


def _digest(path):
    with path.open("rb") as f:
        pointer = b"version https://git-lfs.github.com/spec/v1"
        if f.read(len(pointer)) == pointer:
            raise ValueError(f"unhydrated LFS pointer at {path.name}")
        f.seek(0)
        return hashlib.file_digest(f, "sha256").hexdigest()


def _stage(root, binary, assets_tool, sha):
    stage = root / "stage"
    config = stage / "data/config"
    config.mkdir(parents=True)
    for source in Path("data/config").iterdir():
        if source.suffix.lower() in {".yaml", ".yml"}:
            if not stat.S_ISREG(source.lstat().st_mode) or source.name.lower() == "openai.yaml":
                raise ValueError("unsafe configuration input")
            shutil.copyfile(source, config / source.name)

    # This helper rejects extra/missing config, restores the committed YAML,
    # resolves its public inputs and verifies each hydrated LFS object.
    manifest = root / "assets.json"
    subprocess.run([assets_tool, "-repo", Path.cwd(), "-commit", sha, "-stage", stage,
                    "-manifest", manifest], check=True, timeout=120)
    if manifest.stat().st_size > 1 << 20:
        raise ValueError("oversized startup asset manifest")
    rows = json.loads(manifest.read_bytes())
    expected = {}
    for row in rows:
        name = row["path"]
        if name in expected or not re.fullmatch(r"data/(?:[\w-]+/)*[\w-]+(?:\.[\w-]+)*", name):
            raise ValueError(f"duplicate or invalid asset path {name!r}")
        expected[name] = row["sha256"]
    if not expected:
        raise ValueError("no startup assets")
    files = {name: stage / name for name in expected}
    files[binary.name] = binary
    expected[binary.name] = _digest(binary)
    return files, expected


def _archive(path, files):
    if path.suffix == ".zip":
        with zipfile.ZipFile(path, "x", zipfile.ZIP_DEFLATED) as z:
            for name, source in files.items():
                z.write(source, name)
    else:
        with tarfile.open(path, "x:gz", format=tarfile.USTAR_FORMAT) as t:
            for name, source in files.items():
                t.add(source, name, recursive=False)


def _extract(path, package, expected):
    # Only manifest paths can be written. Consume each name once and reject
    # links before extraction. A fresh output root precludes existing aliases.
    package.mkdir()
    missing = dict(expected)
    remaining = 512 << 20
    is_zip = path.suffix == ".zip"
    with (zipfile.ZipFile(path) if is_zip else tarfile.open(path, "r:gz")) as archive:
        for member in (archive.infolist() if is_zip else archive):
            if is_zip:
                name, size = member.orig_filename, member.file_size
                regular = stat.S_ISREG(member.external_attr >> 16) and name == member.filename
            else:
                name, size = member.name, member.size
                regular = member.type in (tarfile.REGTYPE, tarfile.AREGTYPE) and not member.issparse()
            if not regular or name not in missing or not 0 <= size <= remaining:
                raise ValueError(f"invalid or unexpected archive member {name!r}")
            if not is_zip and name == "gocluster" and not (member.mode & stat.S_IXUSR):
                raise ValueError("Linux executable permission lost")
            remaining -= size
            if is_zip:
                archive.extract(member, package)
            else:
                archive.extract(member, package, filter="data")
            dest = package / name
            if _digest(dest) != missing.pop(name):
                raise ValueError(f"asset digest mismatch for {name}")
    if missing:
        raise ValueError(f"missing archive members {sorted(missing)}")
    if not is_zip and not os.access(package / "gocluster", os.X_OK):
        raise ValueError("Linux executable permission lost")


def prepare(root: Path, binary: Path, assets_tool: Path, target: str, sha: str) -> dict:
    """Leave only verified installation contents under root/package for the probe."""
    windows = target.startswith("windows-")
    name = "gocluster.exe" if windows else "gocluster"
    if binary.name != name or not stat.S_ISREG(binary.lstat().st_mode):
        raise ValueError(f"expected regular {name}")
    if root.resolve().is_relative_to(Path.cwd().resolve()) or any(root.iterdir()):
        raise ValueError("expected empty extraction root outside the checkout")
    files, expected = _stage(root, binary, assets_tool, sha)
    archive = root / ("probe.zip" if windows else "probe.tar.gz")
    _archive(archive, files)
    package = root / "package"
    _extract(archive, package, expected)
    executable = package / name
    _header(executable, target)
    info = subprocess.check_output(["go", "version", "-m", "-json", executable], timeout=30)
    version = subprocess.check_output(["go", "env", "GOVERSION"], text=True, timeout=30).strip()
    _metadata(json.loads(info), target, sha, version)
    return {"binary_sha256": expected[name], "archive_sha256": _digest(archive)}
