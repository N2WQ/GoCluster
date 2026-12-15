"""Canonical checksum file also identifies packages owned by scheduled publication."""

import re

FILES = ("gocluster-linux-amd64.tar.gz", "gocluster-linux-arm64.tar.gz",
         "gocluster-windows-amd64.zip", "gocluster-windows-arm64.zip")


def checksums(sha, tag, files):
    if (not re.fullmatch("[a-f0-9]{40}", sha) or not re.fullmatch("[0-9]{6}r" + sha[-4:], tag)
            or set(files) != set(FILES)
            or any(not re.fullmatch("[a-f0-9]{64}", digest) for digest in files.values())):
        raise ValueError("invalid scheduled release manifest")
    # The first line is a sha256sum-compatible comment. Reconstruct these
    # bytes from immutable asset digests and the tag, never from editable notes.
    header = f"# N2WQ/GoCluster scheduled-v1 {sha} {tag}\n"
    return (header + "".join(f"{files[name]}  {name}\n" for name in FILES)).encode("ascii")
