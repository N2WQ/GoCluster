"""Prove startup and graceful exit of one extracted, isolated installation."""

import contextlib
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

if os.name == "nt":
    import windows_guard


def linux_namespace():
    # Re-exec only after dropping privilege. The transient PID namespace
    # retires all descendants when its init (the probe) exits, even on error.
    script = """
        ip link set lo up
        uid=$1 gid=$2
        shift 2
        exec /usr/bin/setpriv --reuid="$uid" --regid="$gid" --clear-groups \
            --bounding-set=-all --no-new-privs -- "$@"
    """
    original = os.readlink("/proc/self/ns/net")
    os.execvp("sudo", [
        "sudo", "-n", "--", "/usr/bin/unshare", "--net", "--pid", "--fork",
        "--kill-child", "--mount-proc", "/bin/sh", "-ec", script, "smoke",
        str(os.getuid()), str(os.getgid()), sys.executable, "-B",
        str(Path(__file__).resolve()), *sys.argv[1:], original,
    ])


def verify_namespace(original):
    if (os.getpid() != 1 or os.geteuid() == 0 or os.getegid() == 0 or
            os.readlink("/proc/self/ns/net") == original or
            [name for _, name in socket.if_nameindex()] != ["lo"]):
        raise RuntimeError("private loopback-only namespace not established")
    fields = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    if int(fields["CapEff"], 16) or int(fields["CapBnd"], 16) or int(fields["NoNewPrivs"]) != 1:
        raise RuntimeError("probe retained privileges")


def linux_sockets(port):
    inodes = set()
    for name in ("tcp", "tcp6"):
        with open("/proc/net/" + name, encoding="ascii") as rows:
            next(rows)
            for row in rows:
                fields = row.split()
                if fields[3] == "0A" and int(fields[1].split(":")[1], 16) == port:
                    inodes.add("socket:[" + fields[9] + "]")
    return inodes


def require_owner(pid, port):
    if os.name == "nt":
        if windows_guard.listeners(port) != {pid}:
            raise RuntimeError("unexpected listener owner")
        return
    sockets = linux_sockets(port)
    if not sockets:
        raise RuntimeError("unexpected listener owner")
    for fd in Path(f"/proc/{pid}/fd").iterdir():
        with contextlib.suppress(FileNotFoundError):  # a concurrent close
            sockets.discard(os.readlink(fd))
    if sockets:
        raise RuntimeError("unexpected listener owner")


def listener():
    sock = socket.socket()
    try:
        if os.name == "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        sock.bind(("127.0.0.1", 0))
        sock.listen()
        return sock
    except BaseException:
        sock.close()
        raise


def environment(root, pkg, config):
    home, tmp = root / "home", root / "temp"
    home.mkdir()
    tmp.mkdir()
    env = {"PATH": str(pkg), "DXC_CONFIG_PATH": str(config), "HOME": str(home),
           "TEMP": str(tmp), "TMP": str(tmp), "TMPDIR": str(tmp)}
    if os.name == "nt":
        for key in ("SystemRoot", "SystemDrive", "WINDIR"):
            env[key] = os.environ[key]
        for key in ("USERPROFILE", "APPDATA", "LOCALAPPDATA", "PROGRAMDATA", "ALLUSERSPROFILE"):
            env[key] = str(home)
    return env


def read_log(log):
    try:
        with log.open("rb") as stream:
            data = stream.read((4 << 20) + 1)
    except FileNotFoundError:
        return b""
    if len(data) > 4 << 20:
        raise RuntimeError("unexpected system log volume")
    return data


def startup_complete(data, port):
    for label in (b"", b"CW ", b"RTTY "):
        if not re.search(rb"Loaded [1-9][0-9]* " + label + rb"spotter reliability weights from \S", data):
            return False
    return (re.search(rb"Loaded call correction confusion model from \S", data) is not None
            and b"Cluster is running. Press Ctrl+C to stop." in data
            and f"Connect via: telnet localhost {port}".encode() + b"\n" in data.replace(b"\r\n", b"\n")
            and b"Statistics will be displayed every " in data)


def verify_shutdown(data, code):
    if code != 0:
        raise RuntimeError(f"cluster exited with status {code}")
    sig = b"interrupt" if os.name == "nt" else b"terminated"
    # The log sink prefixes each message with a UTC timestamp.
    lines = iter(data.splitlines())
    for marker in (b"Received signal: " + sig, b"Shutting down gracefully...", b"Cluster stopped"):
        if not any(line == marker or line.endswith(b" " + marker) for line in lines):
            raise RuntimeError(f"missing or unordered shutdown evidence {marker!r}")


def operator_session(client, guard, tag, go):
    # The shipped greeting ends with the logged-in callsign and UTC prompt.
    # Keep one budget across all phases, including fragmented or silent peers.
    deadline = time.monotonic() + 15
    remaining = 65536
    pending = bytearray()

    def check(phase):
        guard()
        if time.monotonic() >= deadline:
            raise TimeoutError(f"late Telnet {phase}")

    def line(phase):
        nonlocal remaining
        while b"\n" not in pending:
            check(phase)
            try:
                part = client.recv(min(4096, remaining + 1))
            except TimeoutError:
                continue
            check(phase)
            if not part:
                if pending:
                    raise RuntimeError(f"incomplete Telnet {phase}")
                return None
            remaining -= len(part)
            if remaining < 0:
                raise RuntimeError("excessive Telnet output")
            pending.extend(part)
        end = pending.index(b"\n") + 1
        record = bytes(pending[:end])
        del pending[:end]
        if not record.endswith(b"\r\n"):
            raise RuntimeError(f"invalid Telnet {phase} line ending")
        return record[:-2]

    def send(command):
        check("command")
        if pending:
            raise RuntimeError("unexpected data before Telnet command")
        # LF alone completes an input record without leaving a CR companion
        # unread on BYE. The shipped server echoes each command as a line.
        client.sendall(command + b"\n")

    send(b"W6TEST-1")
    while True:
        greeting = line("login")
        if greeting is None:
            raise RuntimeError("Telnet login failed")
        if greeting.startswith(b"W6TEST-1 de ") and greeting.endswith(b" UTC>"):
            break

    send(b"SHOW BUILD")
    for expected in (b"SHOW BUILD", b"Build version: " + tag[:6].encode("ascii"),
                     b"Release tag: " + tag.encode("ascii"), b"Go: " + go.encode("ascii")):
        if line("SHOW BUILD") != expected:
            raise RuntimeError(f"Telnet SHOW BUILD expected {expected!r}")

    send(b"BYE")
    if line("BYE") != b"BYE" or line("BYE") != b"73!" or line("disconnect") is not None:
        raise RuntimeError("Telnet BYE did not end the session cleanly")


def telnet(pid, port, prompt, deadline, guard, tag, go):
    require_owner(pid, port)
    with socket.create_connection(("127.0.0.1", port), timeout=1) as client:
        client.settimeout(0.2)
        greeting = bytearray()
        while time.monotonic() < deadline and len(greeting) < 8192:
            guard()
            try:
                part = client.recv(512)
            except TimeoutError:
                continue
            if not part:
                break
            greeting.extend(part)
            if prompt.encode() in greeting:
                require_owner(pid, port)
                if time.monotonic() >= deadline:
                    raise TimeoutError("late Telnet prompt")
                if not greeting.endswith(prompt.encode()):
                    raise RuntimeError("unexpected data after Telnet prompt")
                operator_session(client, guard, tag, go)
                return
    raise RuntimeError("unique Telnet prompt not received")


def shutdown(child, guard, log, timeout=30):
    previous = read_log(log)
    guard()
    if child.poll() is not None:
        raise RuntimeError("cluster stopped before signal")
    deadline = time.monotonic() + timeout
    if os.name == "nt":
        windows_guard.interrupt(child.pid)
    else:
        child.send_signal(signal.SIGTERM)
    while child.poll() is None:
        guard()
        if time.monotonic() >= deadline:
            raise TimeoutError("graceful shutdown timed out")
        time.sleep(0.1)
    if time.monotonic() >= deadline:
        raise TimeoutError("late shutdown")
    guard()
    verify_shutdown(read_log(log)[len(previous):], child.returncode)


def verify_version(exe, env, guard, tag, short, built, go):
    # A native launch is mandatory even when the Python interpreter is
    # emulated on ARM. Never infer a pass from metadata or host detection.
    expected = (f"Product version: {tag[:6]}\nRelease tag:     {tag}\n"
                f"Commit:          {short}\nBuilt:           {built}\nGo:              {go}\n").encode("ascii")
    with tempfile.TemporaryFile(dir=env["TMP"]) as output:
        guard()
        child = subprocess.Popen([exe, "--version"], cwd=exe.parent, env=env,
                                 stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.DEVNULL)
        try:
            deadline = time.monotonic() + 20
            while child.poll() is None:
                guard()
                if time.monotonic() >= deadline or os.fstat(output.fileno()).st_size > 1024:
                    raise RuntimeError("version probe exceeded its limit")
                time.sleep(0.1)
            guard()
            output.seek(0)
            if (time.monotonic() >= deadline or child.returncode != 0
                    or output.read(1025).replace(b"\r\n", b"\n") != expected):
                raise RuntimeError("native version does not match this build")
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)


def exercise(exe, env, port, prompt, guard, passed, tag, go):
    log = exe.parent / "data/release-smoke/system/system.log"
    if log.exists():
        raise RuntimeError("stale smoke log")
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    guard()
    child = subprocess.Popen([exe], cwd=exe.parent, env=env, creationflags=flags,
                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
    try:
        deadline = time.monotonic() + 60
        while True:
            guard()
            if child.poll() is not None:
                raise RuntimeError(f"startup exited early with status {child.returncode}")
            if time.monotonic() >= deadline:
                raise TimeoutError("missing startup or model evidence")
            if startup_complete(read_log(log), port):
                break
            time.sleep(0.1)
        passed("models")
        telnet(child.pid, port, prompt, deadline, guard, tag, go)
        passed("telnet")
        shutdown(child, guard, log)
        remaining = windows_guard.listeners(port) if os.name == "nt" else linux_sockets(port)
        if remaining:
            raise RuntimeError("listener survived clean exit")
        passed("shutdown")
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=10)


def smoke(pkg, config_tool, assets_tool, tag, short, built, go, original=None):
    if os.name == "nt":
        windows_guard.private_console()
        exe = pkg / "gocluster.exe"
        isolation = windows_guard.firewall(exe)
    else:
        verify_namespace(original)
        exe = pkg / "gocluster"
        isolation = contextlib.nullcontext(lambda: verify_namespace(original))
    root = pkg.parent
    config = root / "smoke-config"
    shutil.copytree(pkg / "data/config", config)
    env = environment(root, pkg, config)
    prompt = "release-smoke-" + secrets.token_hex(16) + "> "
    with listener() as sink, listener() as probe:
        port = probe.getsockname()[1]
        subprocess.run([config_tool, "-config", config, "-port", str(port),
                        "-sink", str(sink.getsockname()[1]), "-prompt", prompt],
                       check=True, env=env, timeout=15)
        subprocess.run([assets_tool, "-check-smoke-config", config],
                       check=True, env=env, timeout=15)
        with (root / "checks").open("x", encoding="ascii") as progress, isolation as guard:
            def passed(check):
                print(check, file=progress, flush=True)

            guard()
            passed("isolation")
            verify_version(exe, env, guard, tag, short, built, go)
            passed("version")
            probe.close()
            exercise(exe, env, port, prompt, guard, passed, tag, go)


if __name__ == "__main__":
    if sys.platform == "linux" and len(sys.argv) == 8:
        linux_namespace()
    smoke(*map(Path, sys.argv[1:4]), *sys.argv[4:])
