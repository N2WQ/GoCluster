"""Inspect complete distribution archives against Git without launching the product."""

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

if __package__:
    from . import documents
else:
    import documents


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
          "data/rbn/priors/spotter_reliability_cw_near_miss.txt",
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


def _extract(source, package, required, binary):
    # Derive destinations exclusively from Git and the fixed generated list.
    # Never let an archive entry supply an extraction path or create a link.
    require(0 < len(required) <= 4096, "invalid release inventory size")
    for name in required:
        require(all(re.fullmatch(r"[\w.-]+", part) and part not in (".", "..")
                    and not part.endswith(".") for part in name.split("/")), "unsafe inventory path")
    dirs = {p.as_posix() for name in required for p in Path(name).parents}
    targets = {"ready_to_run/" + name: name for name in required}
    directories = {"ready_to_run" if d == "." else "ready_to_run/" + d for d in dirs}
    seen = set()
    remaining = 512 << 20
    package.mkdir()
    windows = source.suffix == ".zip"
    with (zipfile.ZipFile(source) if windows else tarfile.open(source, "r:gz")) as archive:
        for member in (archive.infolist() if windows else archive):
            if windows:
                raw, size = member.orig_filename, member.file_size
                mode = member.external_attr >> 16
                folder = member.is_dir()
                require(raw == member.filename and
                        mode == (stat.S_IFDIR | 0o755 if folder else stat.S_IFREG | 0o644),
                        f"unsafe ZIP member {raw!r}")
                if folder:
                    raw = raw.removesuffix("/")
            else:
                raw, size, folder = member.name, member.size, member.isdir()
                require((folder or member.type in (tarfile.REGTYPE, tarfile.AREGTYPE))
                        and not member.issparse() and not member.linkname, f"unsafe TAR member {raw!r}")
                require(member.mode == (0o755 if folder or raw == "ready_to_run/" + binary else 0o644),
                        f"wrong Linux permissions for {raw!r}")
            require(raw not in seen, f"duplicate archive member {raw!r}")
            seen.add(raw)
            if folder:
                require(raw in directories and size == 0, f"unexpected directory {raw!r}")
                continue
            require(raw in targets, f"unexpected archive member {raw!r}")
            name = targets[raw]
            require(0 <= size <= remaining, "archive exceeds extraction limit")
            remaining -= size
            expected = required[name]
            if expected is not None:
                require(size == expected[0], f"size mismatch {name}")
            else:
                require(0 < size <= (256 << 20 if name == binary else 4 << 20), f"invalid size {name}")
            dest = package / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            with (archive.open(member) if windows else archive.extractfile(member)) as stream:
                with dest.open("xb") as f:
                    shutil.copyfileobj(stream, f, 128 << 10)
            require(dest.stat().st_size == size, f"incomplete extraction {name}")
            if expected is not None:
                require(_digest(dest) == expected[1], f"committed digest mismatch {name}")
            if os.name != "nt":
                dest.chmod(0o755 if name == binary else 0o644)
    missing = (targets.keys() | directories) - seen
    require(not missing, f"missing archive members {sorted(missing)}")


def inspect_archive(root, bundle, target, identity, expected):
    """Inspect the producer's package or validate a downloaded copy against its receipt."""
    commit, base = identity["sha"], identity["base"]
    windows = target.startswith("windows-")
    binary = "gocluster.exe" if windows else "gocluster"
    generated = {"binaries.json", "README.md", "data/config-bundle.json"}
    if base:
        generated.update(("CHANGELOG.md", "UPGRADE.md", "CONFIG-DIFF.md"))

    source = bundle / TARGETS[target]
    require(stat.S_ISREG(source.lstat().st_mode) and 0 < source.stat().st_size <= 576 << 20,
            "expected a bounded regular archive")
    archive_hash = _digest(source)
    if "archives" in identity:
        require(archive_hash == identity["archives"][target], "wrong archive digest")
    package = root / "package"
    _extract(source, package, expected | dict.fromkeys(generated | {binary}), binary)
    executable = package / binary
    digest = _digest(executable)
    if "binaries" in identity:
        require(digest == identity["binaries"][target], "wrong executable digest")
    data = {key: (package / key).read_bytes().decode("utf-8") for key in generated}
    manifest = json.loads(data.pop("binaries.json"))
    require(manifest == [{"file": binary, "sha256": digest.upper()}], "binary manifest mismatch")
    _header(executable, target)
    info = json.loads(subprocess.check_output(["go", "version", "-m", "-json", executable], timeout=30))
    version = subprocess.check_output(["go", "env", "GOVERSION"], text=True, timeout=30).strip()
    _metadata(info, target, commit, version)
    readme = data.pop("README.md")
    port = re.findall(rb"(?m)^  port:\s+(\d+)", git("cat-file", "blob", commit + ":data/config/runtime.yaml"))
    system, arch = target.split("-")
    require(f"{system.capitalize()} {arch}" in readme and len(port) == 1
            and f"telnet localhost {port[0].decode()}" in readme
            and (r".\gocluster.exe" if windows else "./gocluster") in readme, "wrong installation guide")
    yaml = [{"path": path, "sha256": expected[path][1]} for path in sorted(expected)
            if path.startswith("data/config/") and path.endswith((".yaml", ".yml"))]
    require(json.loads(data["data/config-bundle.json"]) == {
        "format_version": 1, "source_commit": commit, "dirty_preview": False,
        "release_tag": identity["tag"], "files": yaml}, "configuration bundle mismatch")
    if base:
        for name in ("CHANGELOG.md", "UPGRADE.md"):
            documents.validate(name, data[name].encode("utf8"), identity)
        require(0 < len(data["CONFIG-DIFF.md"].encode()) <= 4 << 20, "invalid YAML appendix size")
        for value in (base, commit):
            require(value in data["CONFIG-DIFF.md"], f"incorrect config comparison {value}")
    return data, {"binary_sha256": digest, "archive_sha256": archive_hash}


def prepare(root: Path, bundle: Path, target: str, identity: dict) -> dict:
    """Only an installation bound to both producer hashes may enter the native probe."""
    require(not root.resolve().is_relative_to(Path.cwd().resolve()) and not any(root.iterdir()),
            "expected empty extraction root outside the checkout")
    require(identity["base"] and identity["base_tag"] and identity["archives"][target]
            and identity["binaries"][target], "incomplete rehearsal identity")
    _, hashes = inspect_archive(root, bundle, target, identity, source_inventory(identity["sha"]))
    if os.name != "nt":
        require(os.access(root / "package/gocluster", os.X_OK), "Linux executable permission lost")
    return hashes
