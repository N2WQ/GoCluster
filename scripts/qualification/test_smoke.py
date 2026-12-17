"""Exercise the smoke checkers without changing firewall or namespace policy."""

import contextlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import qualify
import smoke


STARTUP = b"""Loaded 3 spotter reliability weights from priors.txt
Loaded 4 CW spotter reliability weights from cw.txt
Loaded 5 RTTY spotter reliability weights from rtty.txt
Loaded call correction confusion model from confusion.json
Cluster is running. Press Ctrl+C to stop.
Connect via: telnet localhost 1234
Statistics will be displayed every 60 seconds...
"""


class SmokeTests(unittest.TestCase):
    def test_downloaded_installation(self):
        target = "windows-arm64"
        build = dict(tag="261214r1234", short="123456789abc", built="2026-12-14T23:59:59Z",
                     archives={target: "a" * 64}, binaries={target: "b" * 64})
        receipt = dict(binary_sha256="b" * 64, archive_sha256="a" * 64)
        row = dict(target=target, sha="c" * 40)
        with (tempfile.TemporaryDirectory() as tmp, patch("qualify.clean"),
              patch("qualify.host", return_value=dict(go="go1.27.1")),
              patch("qualify.payload.prepare", return_value=receipt) as prepare,
              patch("qualify.native_test"), patch("qualify.subprocess.run") as run):
            bundle = Path(tmp) / "download"
            evidence = "isolation\nversion\nmodels\ntelnet\nshutdown\n"

            def child(argv, **options):
                if argv[2] == qualify.HERE / "smoke.py":
                    root, source, platform, identity = prepare.call_args.args
                    self.assertEqual((source, platform, identity), (bundle, target, build))
                    self.assertEqual(argv[3], root / "package")
                    self.assertEqual(argv[6:], [build["tag"], build["short"], build["built"], "go1.27.1"])
                    (root / "checks").write_text(evidence)

            run.side_effect = child
            passed = row | {"checks": []}
            qualify.qualify(passed, tmp, bundle, build)
            self.assertEqual(passed["checks"][-1], "cleanup")
            built = [c.args[0][-1] for c in run.call_args_list if c.args[0][:2] == ["go", "build"]]
            self.assertEqual(built, ["./cmd/release_smoke_config", "./cmd/release_assets"])
            evidence = evidence.replace("version\n", "")
            with self.assertRaisesRegex(RuntimeError, "unexpected smoke result"):
                qualify.qualify(row | {"checks": []}, tmp, bundle, build)
            prepare.return_value = receipt | {"archive_sha256": "c" * 64}
            with self.assertRaisesRegex(RuntimeError, "installation"):
                qualify.qualify(row | {"checks": []}, tmp, bundle, build)

    def test_version(self):
        expected = (b"Product version: 261214\nRelease tag:     261214r1234\n"
                    b"Commit:          123456789abc\nBuilt:           2026-12-14T23:59:59Z\n"
                    b"Go:              go1.27.1\n")
        with tempfile.TemporaryDirectory() as root, patch("smoke.subprocess.Popen") as launch:
            exe = Path(root) / "package" / "gocluster"
            guard = Mock()
            args = (exe, {"TMP": root}, guard, "261214r1234", "123456789abc",
                    "2026-12-14T23:59:59Z", "go1.27.1")
            child = Mock(returncode=0)
            child.poll.return_value = 0

            def run(argv, **options):
                self.assertEqual(argv, [exe, "--version"])
                self.assertEqual(options["cwd"], exe.parent)
                options["stdout"].write(output)
                return child

            launch.side_effect = run
            output = expected
            smoke.verify_version(*args)
            launch.assert_called_once()
            for field in expected.splitlines():
                output = expected.replace(field, field + b"x")
                with self.assertRaisesRegex(RuntimeError, "native version"):
                    smoke.verify_version(*args)
            output = expected
            child.returncode = 1
            with self.assertRaisesRegex(RuntimeError, "native version"):
                smoke.verify_version(*args)
            child.poll.return_value = None
            guard.side_effect = [None, RuntimeError("guard lost")]
            with self.assertRaisesRegex(RuntimeError, "guard lost"):
                smoke.verify_version(*args)
            child.kill.assert_called_once()
            child.wait.assert_called_once_with(timeout=10)

    def test_startup(self):
        self.assertTrue(smoke.startup_complete(STARTUP, 1234))
        for line in STARTUP.splitlines():
            self.assertFalse(smoke.startup_complete(STARTUP.replace(line, b""), 1234), line)
        self.assertFalse(smoke.startup_complete(STARTUP.replace(b"5 RTTY", b"0 RTTY"), 1234))
        self.assertFalse(smoke.startup_complete(STARTUP, 123))

    def test_owner_and_telnet(self):
        with smoke.listener() as sock:
            port = sock.getsockname()[1]
            # The runner's parent can belong to another account. Use an
            # inspectable, unrelated process that cannot inherit this socket.
            with subprocess.Popen([sys.executable, "-B", "-c", "import sys; sys.stdin.read(1)"],
                                  stdin=subprocess.PIPE, close_fds=True) as other:
                try:
                    with self.assertRaisesRegex(RuntimeError, "owner"):
                        smoke.require_owner(other.pid, port)
                finally:
                    other.kill()
                    other.wait(timeout=10)

            connect = smoke.socket.create_connection
            sock.settimeout(5)

            def exchange(message, *, late=False):
                # The listening socket queues the real loopback connection.
                # Serve it immediately after connect so each case owns its
                # accept and no responder thread can outlive a failed check.
                received = bytearray()
                deadline = time.monotonic() + 5

                @contextlib.contextmanager
                def respond(address, timeout):
                    with connect(address, timeout=timeout) as client:
                        conn, _ = sock.accept()
                        with conn:
                            conn.sendall(message)

                        def fragment(size):
                            part = client.recv(min(size, 3))
                            received.extend(part)
                            return part

                        reader = Mock(wraps=client)
                        reader.recv.side_effect = fragment
                        yield reader

                # Expire only after the last prompt byte, regardless of how
                # many recv calls were needed. Keep a real bound on silence.
                def now():
                    if late and received == message:
                        return deadline + 1
                    return time.monotonic()

                with (patch("smoke.socket.create_connection", respond),
                      patch("smoke.time", wraps=time) as clock,
                      patch("smoke.require_owner", wraps=smoke.require_owner) as owner):
                    clock.monotonic.side_effect = now
                    try:
                        smoke.telnet(os.getpid(), port, "challenge> ", deadline, lambda: None)
                    finally:
                        self.assertEqual(received, message)
                        self.assertEqual(owner.call_count, 2 if b"challenge> " in message else 1)

            with self.assertRaisesRegex(RuntimeError, "prompt"):
                exchange(b"wrong")
            exchange(b"login challenge> ")
            with self.assertRaisesRegex(TimeoutError, "late Telnet"):
                exchange(b"login challenge> ", late=True)

    def test_guard_deadline(self):
        if os.name != "nt":
            # A runner outside the private namespace must refuse launch.
            with self.assertRaisesRegex(RuntimeError, "namespace"):
                smoke.verify_namespace(os.readlink("/proc/self/ns/net"))
            return
        helper = Mock()
        helper.poll.return_value = None
        start = 1000
        ready, timeout, failed = 0, 258, 0xFFFFFFFF
        with (patch("windows_guard.kernel.WaitForSingleObject", side_effect=[timeout, ready]) as wait,
              patch("windows_guard.time.monotonic", side_effect=[start, start + 46, start + 89.99])):
            smoke.windows_guard.wait_ready(helper, 1)
            self.assertEqual(wait.call_count, 2)

        for result, elapsed in ((ready, 90), (ready, 90.01), (timeout, 90), (failed, 1)):
            with (self.subTest(result=result, elapsed=elapsed),
                  patch("windows_guard.kernel.WaitForSingleObject", side_effect=[result]),
                  patch("windows_guard.time.monotonic", side_effect=[start, start + elapsed]),
                  self.assertRaisesRegex(RuntimeError, "readiness")):
                smoke.windows_guard.wait_ready(helper, 1)

        helper.poll.side_effect = [None, 1]
        with (patch("windows_guard.kernel.WaitForSingleObject", side_effect=[timeout]),
              patch("windows_guard.time.monotonic", side_effect=[start, start + 1]),
              self.assertRaisesRegex(RuntimeError, "guard exited")):
            smoke.windows_guard.wait_ready(helper, 1)

    def test_guard_loss(self):
        with tempfile.TemporaryDirectory() as root, patch("smoke.subprocess.Popen") as launch:
            exe = Path(root) / "gocluster"
            guard = Mock(side_effect=RuntimeError("guard unavailable"))
            with self.assertRaisesRegex(RuntimeError, "guard unavailable"):
                smoke.exercise(exe, {}, 1234, "prompt", guard, Mock())
            launch.assert_not_called()
            guard.side_effect = [None, RuntimeError("guard lost")]
            child = launch.return_value
            child.poll.return_value = None
            with self.assertRaisesRegex(RuntimeError, "guard lost"):
                smoke.exercise(exe, {}, 1234, "prompt", guard, Mock())
            child.kill.assert_called_once()
            child.wait.assert_called_once_with(timeout=10)

    def test_shutdown_requires_order_and_success(self):
        first = b"Received signal: " + (b"interrupt" if os.name == "nt" else b"terminated")
        second = b"Shutting down gracefully..."
        last = b"Cluster stopped"
        ordered = b"\n".join((first, second, last))
        smoke.verify_shutdown(ordered, 0)
        with self.assertRaisesRegex(RuntimeError, "status"):
            smoke.verify_shutdown(ordered, 1)
        for bad in (last, first + second, b"\n".join((second, first, last)), ordered + b": failed"):
            with self.assertRaisesRegex(RuntimeError, "evidence"):
                smoke.verify_shutdown(bad, 0)

    def test_late_clean_exit(self):
        child = Mock(returncode=0)
        child.poll.side_effect = [None, 0]
        with (patch("smoke.read_log", return_value=b""),
              patch("smoke.time.monotonic", side_effect=[0, 31]),
              patch("windows_guard.interrupt") if os.name == "nt" else contextlib.nullcontext()):
            with self.assertRaisesRegex(TimeoutError, "late shutdown"):
                smoke.shutdown(child, lambda: None, Path("unused"))

    def test_stalled_shutdown_forces_cleanup_and_fails(self):
        with (tempfile.TemporaryDirectory() as root,
              patch("smoke.subprocess.Popen") as launch,
              patch("smoke.read_log", return_value=STARTUP),
              patch("smoke.telnet"),
              patch("smoke.time.monotonic", side_effect=[0, 1, 2, 33])):
            child = launch.return_value
            child.poll.return_value = None
            if os.name == "nt":
                with patch("windows_guard.interrupt") as interrupt:
                    with self.assertRaisesRegex(TimeoutError, "shutdown"):
                        smoke.exercise(Path(root) / "gocluster", {}, 1234, "test", lambda: None, Mock())
                    interrupt.assert_called_once_with(child.pid)
            else:
                with self.assertRaisesRegex(TimeoutError, "shutdown"):
                    smoke.exercise(Path(root) / "gocluster", {}, 1234, "test", lambda: None, Mock())
                child.send_signal.assert_called_once()
            child.kill.assert_called_once()
            child.wait.assert_called_once_with(timeout=10)


if __name__ == "__main__":
    unittest.main()
