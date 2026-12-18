"""Faults at the loader, Go metadata, and extracted installation boundaries."""

import hashlib
import io
import json
from pathlib import Path
import stat
import struct
import tarfile
import tempfile
import unittest
import zipfile
from unittest import mock

import payload


class PayloadTests(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name)
        self.binary = self.root / "gocluster"

    def test_x64_pe_rejected_on_windows_arm(self):
        # DOS stub, PE signature, COFF x64 and optional-header magic.
        self.binary.write_bytes(b"MZ" + bytes(58) + b"\x40\0\0\0PE\0\0\x64\x86" + bytes(18) + b"\x0b\x02")
        payload._header(self.binary, "windows-amd64")
        with self.assertRaisesRegex(ValueError, "PE32"):
            payload._header(self.binary, "windows-arm64")

    def test_linux_requires_static_native_image(self):
        elf = bytearray(64 + 56 * 2)
        elf[:7] = b"\x7fELF\x02\x01\x01"
        struct.pack_into("<HH", elf, 16, 2, 183)
        struct.pack_into("<Q", elf, 32, 64)
        struct.pack_into("<HH", elf, 54, 56, 2)
        struct.pack_into("<I", elf, 64, 1)
        self.binary.write_bytes(elf)
        payload._header(self.binary, "linux-arm64")
        with self.assertRaisesRegex(ValueError, "ELF64"):
            payload._header(self.binary, "linux-amd64")
        for kind in (2, 3):
            struct.pack_into("<I", elf, 120, kind)
            self.binary.write_bytes(elf)
            with self.assertRaisesRegex(ValueError, "static Linux"):
                payload._header(self.binary, "linux-arm64")

    def test_build_metadata(self):
        sha = "a" * 40
        settings = {
            "GOARCH": "amd64", "GOOS": "windows", "CGO_ENABLED": "0", "-trimpath": "true",
            "vcs.revision": sha, "vcs.modified": "false", "vcs": "git", "-buildmode": "exe",
        }

        def check(version="go1.27.1", **overrides):
            rows = [{"Key": k, "Value": v} for k, v in (settings | overrides).items()]
            info = {"GoVersion": version, "Path": "dxcluster", "Settings": rows}
            payload._metadata(info, "windows-amd64", sha, "go1.27.1")

        check()
        with self.assertRaisesRegex(ValueError, "Go version"):
            check(version="go1.26.0")
        for name, bad in [("GOARCH", "arm64"), ("GOOS", "linux"), ("CGO_ENABLED", "1"),
                          ("vcs.revision", "b" * 40), ("vcs.modified", "true")]:
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, name):
                check(**{name: bad})

    @staticmethod
    def zip_file(archive, name, data, mode=stat.S_IFREG | 0o644):
        info = zipfile.ZipInfo("ready_to_run/" + name)
        info.external_attr = mode << 16
        archive.writestr(info, data)

    def test_zip_content_verified_after_extraction(self):
        model = "data/rbn/priors/confusion_model.json"
        valid = b'{"example":true}'
        expected = {model: (len(valid), hashlib.sha256(valid).hexdigest())}
        for i, (data, reason) in enumerate([
            (valid, None), (None, "missing"), (valid.swapcase(), "digest"),
            (b"version https://git-lfs.github.com/spec/v1\n", "size"),
        ]):
            path = self.root / f"{i}.zip"
            package = self.root / f"output-{i}"
            with zipfile.ZipFile(path, "w") as z:
                for folder in ("", "data/", "data/rbn/", "data/rbn/priors/"):
                    self.zip_file(z, folder, b"", stat.S_IFDIR | 0o755)
                if data is not None:
                    self.zip_file(z, model, data)
            if reason:
                with self.assertRaisesRegex(ValueError, reason):
                    payload._extract(path, package, expected, "gocluster.exe")
            else:
                payload._extract(path, package, expected, "gocluster.exe")
                self.assertEqual((package / model).read_bytes(), valid)

    def test_unsafe_zip_members(self):
        for i, (name, kind) in enumerate([("../escape", stat.S_IFREG), ("model", stat.S_IFLNK),
                                          ("model:stream", stat.S_IFREG), ("MODEL", stat.S_IFREG)]):
            path = self.root / f"{i}.zip"
            with zipfile.ZipFile(path, "w") as z:
                self.zip_file(z, name, b"target", kind | 0o644)
            with self.assertRaisesRegex(ValueError, "member"):
                payload._extract(path, self.root / f"output-{i}", {"model": None}, "gocluster.exe")
            self.assertFalse((self.root / "escape").exists())

    def test_tar_mode_and_links(self):
        for i, (mode, kind, reason) in enumerate([
            (0o644, tarfile.REGTYPE, "permission"), (0o755, tarfile.SYMTYPE, "unsafe TAR"),
            (0o755, tarfile.LNKTYPE, "unsafe TAR"), (0o755, tarfile.REGTYPE, None),
        ]):
            path = self.root / f"{i}.tar.gz"
            info = tarfile.TarInfo("ready_to_run/gocluster")
            info.mode, info.type, info.size = mode, kind, 1
            with tarfile.open(path, "w:gz") as archive:
                directory = tarfile.TarInfo("ready_to_run")
                directory.mode, directory.type = 0o755, tarfile.DIRTYPE
                archive.addfile(directory)
                archive.addfile(info, io.BytesIO(b"x"))
            out = self.root / f"output-{i}"
            if reason:
                with self.assertRaisesRegex(ValueError, reason):
                    payload._extract(path, out, {"gocluster": None}, "gocluster")
            else:
                payload._extract(path, out, {"gocluster": None}, "gocluster")
                self.assertEqual((out / "gocluster").read_bytes(), b"x")

    def test_bundle_identity(self):
        # Even a consistent substitution of binary + manifest + archive digest
        # must fail if the executable differs from the build job's receipt.
        target = "windows-amd64"
        binary = b"replacement"
        digest = hashlib.sha256(binary).hexdigest()
        source = self.root / payload.TARGETS[target]
        with zipfile.ZipFile(source, "w") as archive:
            for folder in ("", "data/"):
                self.zip_file(archive, folder, b"", stat.S_IFDIR | 0o755)
            self.zip_file(archive, "gocluster.exe", binary)
            self.zip_file(archive, "binaries.json",
                          json.dumps([{"file": "gocluster.exe", "sha256": digest.upper()}]))
            for name in ("README.md", "data/config-bundle.json", "CHANGELOG.md", "UPGRADE.md", "CONFIG-DIFF.md"):
                self.zip_file(archive, name, b"unused")
        identity = {"sha": "c" * 40, "base": "b" * 40, "base_tag": "baseline",
                    "archives": {target: "0" * 64}, "binaries": {target: "1" * 64}}
        root = self.root / "probe"
        root.mkdir()
        with mock.patch.object(payload, "source_inventory", return_value={}):
            with self.assertRaisesRegex(ValueError, "wrong archive digest"):
                payload.prepare(root, self.root, target, identity)
            self.assertFalse((root / "package").exists())
            identity["archives"][target] = hashlib.sha256(source.read_bytes()).hexdigest()
            with self.assertRaisesRegex(ValueError, "wrong executable digest"):
                payload.prepare(root, self.root, target, identity)


if __name__ == "__main__":
    unittest.main()
