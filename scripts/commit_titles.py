"""Validate commit titles and check outgoing main updates before Git LFS."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading

BASE = Path(__file__).with_name("commit-history.txt")
BASE_HASH = "efb1657d87237104c9e69793da9ef764f02583af4398ccf7fa1d484e25d51c8c"
OID = re.compile(rb"[0-9a-f]{40}")
TITLE = re.compile(r"[a-z][a-z0-9-]*(?:\([^\s():!]+\))?!?: \S[^\r\n\x00]*")
PICK = re.compile(rb"\(cherry picked from commit ([0-9a-f]{40})\)")
HINT = "expected 'fix: restore presets' or 'fix(filter): restore presets'"
ZERO = b"0" * 40
CHECK_TIMEOUT = 30
DIAGNOSTIC_LIMIT = 8192


def git(*args, data=b"", timeout=None):
    return subprocess.run(["git", "--no-replace-objects", *args], input=data,
                          stdout=subprocess.PIPE, check=True, timeout=timeout).stdout


def require_history():
    if git("rev-parse", "--is-shallow-repository").strip() != b"false":
        raise ValueError("full history required, fetch with --unshallow")
    grafts = Path(os.fsdecode(git("rev-parse", "--git-path", "info/grafts").strip()))
    if grafts.exists() or os.getenv("GIT_GRAFT_FILE"):
        raise ValueError("cannot verify grafted history")


def baseline():
    raw = BASE.read_bytes().replace(b"\r\n", b"\n")
    if hashlib.sha256(raw).hexdigest() != BASE_HASH:
        raise ValueError("historical title baseline missing or changed")
    return dict(line.split() for line in raw.splitlines())


def valid(subject):
    try:
        return bool(TITLE.fullmatch(subject.decode("utf-8")))
    except UnicodeDecodeError:
        return False


def evidence(source, title, parent, commit=None):
    # Raw NUL records bind paths, file modes and both blob IDs, including binary
    # data. Disable user-specific rename detection and diff ordering.
    opts = ["--raw", "-r", "-z", "--no-abbrev", "--no-renames",
            "--ignore-submodules=none", "-O/dev/null"]
    if commit is None:
        delta = git("diff-index", "--cached", *opts, parent)
    else:
        delta = git("diff-tree", "--no-commit-id", *opts, parent, commit)
    if not delta:
        return b"-"
    return hashlib.sha256(source + b"\0" + title + b"\0" + delta).hexdigest().encode()


def check(message, old, parents, commit=None):
    subject = message.partition(b"\n")[0].removesuffix(b"\r")
    if valid(subject):
        return
    markers = [line for line in message.splitlines() if b"cherry picked from commit" in line]
    match = PICK.fullmatch(markers[0]) if len(markers) == 1 else None
    if match and len(parents) == 1:
        source = match[1]
        if old.get(source, b"-") != b"-" and old[source] == evidence(
                source, subject, parents[0], commit):
            return
    where = commit.decode()[:12] if commit else "commit message"
    raise ValueError(f"{where}: {subject[:120]!r} — {HINT}")


def verify(tips):
    require_history()
    old = baseline()
    # Inspect the actual first line, not %s (which folds adjacent lines).
    # Walk both sides of merges even on force pushes and newly created refs.
    revisions = git("rev-list", "--stdin", data=b"\n".join(tips) + b"\n")
    pending = [oid for oid in revisions.splitlines() if oid not in old]
    for i in range(0, len(pending), 64):
        batch = pending[i:i + 64]
        records = git("log", "--no-walk=unsorted", "--no-show-signature",
                      "--no-notes", "--encoding=none", "-z", "--format=%H %P%x00%B", *batch)
        fields = records.split(b"\0")
        if len(fields) != 2 * len(batch) + 1 or fields[-1]:
            raise ValueError("incomplete or malformed commit records")
        for oid, header, message in zip(batch, fields[::2], fields[1::2]):
            actual, *parents = header.split()
            if actual != oid:
                raise ValueError("unexpected commit order")
            check(message, old, parents, oid)
    return len(pending)


def check_whitespace(before, tip):
    # A two-commit diff still consults checkout attributes and local settings.
    # Use only the original object store, with the outgoing tree's attributes.
    objects = git("rev-parse", "--path-format=absolute", "--git-path", "objects",
                  timeout=CHECK_TIMEOUT).removesuffix(b"\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
               GIT_ATTR_NOSYSTEM="1", GIT_NO_LAZY_FETCH="1", LC_ALL="C")
    with tempfile.TemporaryDirectory(prefix="gcr-") as root:
        subprocess.run(["git", "init", "--bare", "--quiet", "--template="],
                       cwd=root, env=env, check=True, timeout=CHECK_TIMEOUT)
        env["GIT_OBJECT_DIRECTORY"] = os.fsdecode(objects)
        command = ["git", "--no-replace-objects", "-c", "core.attributesFile=" + os.devnull,
                   "--attr-source=" + tip,
                   "diff", "--check", "--no-ext-diff", "--no-textconv",
                   before + "^{commit}", tip + "^{commit}", "--"]
        # A single bad line can be arbitrarily long. Bound the pipe read and
        # stop Git on overflow or timeout, even if it hasn't emitted a line.
        with subprocess.Popen(command, cwd=root, env=env, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL) as proc:
            watchdog = threading.Timer(CHECK_TIMEOUT, proc.kill)
            watchdog.start()
            try:
                output = proc.stdout.read(DIAGNOSTIC_LIMIT + 1)
                truncated = len(output) > DIAGNOSTIC_LIMIT
                if truncated:
                    proc.kill()
                status = proc.wait()
            finally:
                watchdog.cancel()
                watchdog.join()
        if status or truncated:
            # Omit Git's copies of the offending source lines.
            lines = output[:DIAGNOSTIC_LIMIT].split(b"\n")
            details = b"\n".join(line for line in lines if not line.startswith(b"+"))
            if details:
                print(details.decode("utf-8", "replace"), file=sys.stderr)
            reason = "output truncated" if truncated else f"Git exit {status}"
            raise ValueError(f"main whitespace check failed ({reason}). Verify local history and run "
                             f"git diff --check {before} {tip} --")


def push(payload):
    tips = set()
    main = set()
    ranges = set()
    for line in payload.splitlines():
        local, oid, remote, before = line.split()
        if not OID.fullmatch(oid) or not OID.fullmatch(before):
            raise ValueError("invalid pre-push ref record")
        if oid == ZERO:
            continue
        obj = oid.decode() + "^{}"
        kind = git("cat-file", "-t", obj).strip()
        if kind == b"commit":
            tip = git("rev-parse", "--verify", obj).strip()
            tips.add(tip)
            if remote == b"refs/heads/main":
                main.add(tip)
                if before != ZERO:
                    ranges.add((before, tip))
        elif remote == b"refs/heads/main":
            raise ValueError("main requires a commit")
        elif kind not in (b"tree", b"blob"):
            raise ValueError("unknown pushed object type")
    if tips:
        verify(sorted(tips))
    for before, tip in sorted(ranges):
        check_whitespace(before.decode(), tip.decode())
    # The destination controls publication, including SHA refspecs and force pushes.
    # Run the installed checker before handing the unchanged payload to Git LFS.
    for tip in sorted(main):
        subprocess.run([sys.executable, "-I", "-B", str(BASE.with_name("push_maps.py")),
                        tip.decode()], check=True)
    for tip in sorted({tip for _, tip in ranges}):
        subprocess.run([sys.executable, "-I", "-B", str(BASE.with_name("push_release.py")),
                        tip.decode()], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["title", "message", "history", "push", "push-lfs"])
    parser.add_argument("args", nargs=argparse.REMAINDER)
    options = parser.parse_args()
    mode, args = options.mode, options.args
    if mode == "title":
        if len(args) != 1 or not valid(args[0].encode()):
            raise ValueError(HINT)
    elif mode == "message":
        path, = args
        msg = Path(path).read_bytes()
        old = baseline()
        if not valid(msg.partition(b"\n")[0].removesuffix(b"\r")):
            require_history()
            merge = git("rev-parse", "--git-path", "MERGE_HEAD").strip()
            parents = [] if Path(os.fsdecode(merge)).exists() else [b"HEAD"]
            check(msg, old, parents)
    elif mode == "history":
        rev, = args or ["HEAD"]
        tip = git("rev-parse", "--verify", "--end-of-options", rev + "^{commit}").strip()
        print(f"Checked {verify([tip])} post-adoption commits")
    else:
        payload = sys.stdin.buffer.read()
        push(payload)
        if mode == "push-lfs":
            return subprocess.run(["git", "lfs", "pre-push", *args], input=payload).returncode
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        label = "Pre-push" if len(sys.argv) > 1 and sys.argv[1] in ("push", "push-lfs") else "Commit titles"
        print(f"{label}: {exc}", file=sys.stderr)
        sys.exit(1)
