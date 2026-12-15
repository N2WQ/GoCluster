"""Windows-only isolation and process control for the qualification child."""

import contextlib
import ctypes as c
from ctypes import wintypes as w
import os
from pathlib import Path
import re
import socket
import subprocess
import time


kernel = c.WinDLL("kernel32", use_last_error=True)
kernel.CreateEventW.argtypes = (c.c_void_p, w.BOOL, w.BOOL, w.LPCWSTR)
kernel.CreateEventW.restype = w.HANDLE
kernel.SetEvent.argtypes = (w.HANDLE,)
kernel.CloseHandle.argtypes = (w.HANDLE,)
kernel.WaitForSingleObject.argtypes = (w.HANDLE, w.DWORD)
kernel.WaitForSingleObject.restype = w.DWORD
kernel.GenerateConsoleCtrlEvent.argtypes = (w.DWORD, w.DWORD)


def private_console():
    # smoke.py owns its own process. Never broadcast to the Actions runner.
    kernel.FreeConsole()
    if not kernel.AllocConsole():
        raise c.WinError(c.get_last_error())


def interrupt(pid):
    # Only the root of the newly-created process group may receive CTRL_BREAK.
    if pid <= 0 or not kernel.GenerateConsoleCtrlEvent(1, pid):
        raise RuntimeError("could not signal smoke process group")


def listeners(port):
    """Resolve IPv4 and IPv6 listeners without parsing localized netstat text."""
    table = c.WinDLL("iphlpapi").GetExtendedTcpTable
    owners = set()
    # MIB_TCPROW_OWNER_PID, MIB_TCP6ROW_OWNER_PID. Offsets in DWORDs.
    for family, width, port_index in ((socket.AF_INET, 6, 2), (socket.AF_INET6, 14, 5)):
        size = w.DWORD(4 << 20)
        buf = (w.DWORD * (size.value // 4))()
        # TCP_TABLE_OWNER_PID_LISTENER = 3. A truncated snapshot is not proof.
        status = table(buf, c.byref(size), False, family, 3, 0)
        if status:
            raise c.WinError(status)
        for index in range(buf[0]):
            start = 1 + index * width
            if socket.ntohs(buf[start + port_index] & 0xffff) == port:
                owners.add(buf[start + width - 1])
    return owners


def wait_ready(helper, ready):
    deadline = time.monotonic() + 45
    while True:
        check_alive(helper)
        result = kernel.WaitForSingleObject(ready, 100)
        if result == 0 and time.monotonic() < deadline:
            return
        if result != 258 or time.monotonic() >= deadline:  # WAIT_TIMEOUT
            raise RuntimeError("firewall readiness was not established")


def check_alive(helper):
    if helper.poll() is not None:
        raise RuntimeError("firewall guard exited before isolation could be retired")


@contextlib.contextmanager
def firewall(exe):
    root = exe.parent.parent
    match = re.fullmatch(r"gocluster-release-smoke-([a-f0-9]{32})", root.name)
    if not match:
        raise ValueError("unexpected extraction path")
    run_id = match[1]
    script = Path(__file__).resolve().parents[1] / "release-smoke-firewall.ps1"
    shell = Path(os.environ["SystemRoot"]) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    with contextlib.ExitStack() as stack:
        events = []
        for label in ("ready", "done"):
            name = rf"Local\GoCluster-release-smoke-{run_id}-{label}"
            handle = kernel.CreateEventW(None, True, False, name)
            if not handle:
                raise c.WinError(c.get_last_error())
            stack.callback(kernel.CloseHandle, handle)
            if c.get_last_error() == 183:  # ERROR_ALREADY_EXISTS
                raise RuntimeError("duplicate smoke event")
            events.append(handle)
        ready, done = events
        helper = subprocess.Popen(
            [shell, "-NoProfile", "-NonInteractive", "-File", script, "-RunId", run_id,
             "-Executable", exe, "-OwnerPid", str(os.getpid())],
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        try:
            wait_ready(helper, ready)
            yield lambda: check_alive(helper)
            check_alive(helper)
        finally:
            # The helper checks for an orphaned image before removing its rules.
            # Never kill it on timeout: loss of its owner also initiates cleanup.
            if not kernel.SetEvent(done) or helper.wait(timeout=25) != 0:
                raise RuntimeError("firewall helper failed or could not clean up")
