"""Exercise the smoke checkers without changing firewall or namespace policy."""

import contextlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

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

            def respond():
                for message in (b"wrong", b"login challenge> ", b"login challenge> "):
                    conn, _ = sock.accept()
                    with conn:
                        conn.sendall(message)

            sock.settimeout(5)
            responder = threading.Thread(target=respond, daemon=True)
            responder.start()
            deadline = time.monotonic() + 5
            with self.assertRaisesRegex(RuntimeError, "prompt"):
                smoke.telnet(os.getpid(), port, "challenge> ", deadline, lambda: None)
            smoke.telnet(os.getpid(), port, "challenge> ", deadline, lambda: None)
            with patch("smoke.time.monotonic", side_effect=[0, 61]):
                with self.assertRaisesRegex(TimeoutError, "late Telnet"):
                    smoke.telnet(os.getpid(), port, "challenge> ", 60, lambda: None)
            responder.join(1)
            self.assertFalse(responder.is_alive())

    def test_guard_deadline(self):
        if os.name != "nt":
            # A runner outside the private namespace must refuse launch.
            with self.assertRaisesRegex(RuntimeError, "namespace"):
                smoke.verify_namespace(os.readlink("/proc/self/ns/net"))
            return
        helper = Mock()
        helper.poll.return_value = None
        with (patch("windows_guard.kernel.WaitForSingleObject", return_value=0),
              patch("windows_guard.time.monotonic", side_effect=[0, 45.01])):
            with self.assertRaisesRegex(RuntimeError, "readiness"):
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
