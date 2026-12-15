"""Faults at the loader, Go metadata, and extracted installation boundaries."""

import hashlib
import io
import os
from pathlib import Path
import stat
import struct
import tarfile
import tempfile
import unittest
import zipfile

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

    def test_zip_content_verified_after_extraction(self):
        model = "data/rbn/priors/confusion_model.json"
        valid = b'{"example":true}'
        expected = {model: hashlib.sha256(valid).hexdigest()}
        for i, (data, reason) in enumerate([
            (valid, None), (None, "missing"), (b"corrupt", "digest"),
            (b"version https://git-lfs.github.com/spec/v1\n", "pointer"),
        ]):
            path = self.root / f"{i}.zip"
            package = self.root / f"output-{i}"
            with zipfile.ZipFile(path, "w") as z:
                if data is not None:
                    self.binary.write_bytes(data)
                    z.write(self.binary, model)
            if reason:
                with self.assertRaisesRegex(ValueError, reason):
                    payload._extract(path, package, expected)
            else:
                payload._extract(path, package, expected)
                self.assertEqual((package / model).read_bytes(), valid)

    def test_unsafe_zip_members(self):
        for i, (name, mode) in enumerate([("../escape", stat.S_IFREG), ("model", stat.S_IFLNK)]):
            path = self.root / f"{i}.zip"
            info = zipfile.ZipInfo(name)
            info.external_attr = mode << 16
            with zipfile.ZipFile(path, "w") as z:
                z.writestr(info, b"target")
            with self.assertRaisesRegex(ValueError, "archive member"):
                payload._extract(path, self.root / f"output-{i}", {"model": "unreachable"})
            self.assertFalse((self.root / "escape").exists())

    def test_tar_mode_and_links(self):
        for i, (mode, kind, reason) in enumerate([
            (0o644, tarfile.REGTYPE, "permission"), (0o755, tarfile.SYMTYPE, "archive member"),
        ]):
            path = self.root / f"{i}.tar.gz"
            info = tarfile.TarInfo("gocluster")
            info.mode, info.type = mode, kind
            with tarfile.open(path, "w:gz") as t:
                t.addfile(info, io.BytesIO())
            with self.assertRaisesRegex(ValueError, reason):
                payload._extract(path, self.root / f"output-{i}", {"gocluster": "unreachable"})

    def test_native_archive_roundtrip(self):
        self.binary.write_bytes(b"fixture")
        self.binary.chmod(0o755)
        path = self.root / ("probe.zip" if os.name == "nt" else "probe.tar.gz")
        payload._archive(path, {"gocluster": self.binary})
        out = self.root / "output"
        payload._extract(path, out, {"gocluster": hashlib.sha256(b"fixture").hexdigest()})
        self.assertEqual((out / "gocluster").read_bytes(), b"fixture")


if __name__ == "__main__":
    unittest.main()
