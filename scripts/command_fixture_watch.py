"""Progress supervision for the Windows checkout driver only.

A profile worker owns the wire oracles. The lock owner observes its job, child
exits and a finite sequence of verified steps. A bounded regular file avoids a
blocking pipe read (including when a writer dies halfway through a record).
"""
import contextlib
import ctypes
from ctypes import wintypes
import hashlib
import json
import math
import os
from pathlib import Path
import runpy
import subprocess
import sys
import time
import uuid

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from command_fixture_process import ToolJob, checked, kernel_api
from command_fixture_support import MAX_LOG, ROOT, digest, plain_output, require

IDLE = 150
RESOURCE_STEPS = ("baseline", "overflow", "RAW", "CANONICAL", "WORK", "config", "dedupe")
LINE_LIMIT = 65536
DRIVER = ROOT / "scripts" / "test-command-fixes.py"


class RetirementError(RuntimeError):
    """An unknown process owner fences ALL further profile launches."""


def bounded(path, limit=MAX_LOG):
    with plain_output(path).open("rb") as stream:
        data = stream.read(limit + 1)
    require(len(data) <= limit, f"oversized fixture evidence: {path.name}")
    return data


def verify_inputs(request):
    for name, expected in request["scripts"].items():
        require(digest(ROOT / name) == expected, f"fixture source changed: {name}")
    require(digest(request["binary"]) == request["binary_hash"], "fixture binary changed")


def publish(path, data):
    temp = path.with_suffix(".tmp")
    with temp.open("xb") as output:
        output.write(json.dumps(data).encode())
    temp.rename(path)


class Publisher:
    """One writer per private root. Only launch/retirement boundaries need a reply."""

    def __init__(self, root, token, stream):
        self.root, self.token, self.stream = root, token, stream
        self.sequence = self.size = 0
        self.generation = -1

    def send(self, kind, value, *, barrier=False):
        self.sequence += 1
        line = json.dumps([self.token, self.sequence, time.monotonic(), self.generation, kind, value]).encode() + b"\n"
        self.size += len(line)
        require(len(line) <= LINE_LIMIT and self.size <= MAX_LOG, "progress limit exceeded")
        require(self.stream.write(line) == len(line), "incomplete progress record")
        if barrier:
            ack = self.root / f"allow-{self.sequence}.json"
            deadline = time.monotonic() + 15
            while not ack.exists():
                require(time.monotonic() < deadline, "supervisor authorization missing")
                time.sleep(.01)
            require(json.loads(bounded(ack, 128)) == self.token, "wrong supervisor authorization")

    def ready(self, child, generation):
        self.generation = generation
        self.child = child
        self.send("ready", child.identity, barrier=True)

    def retired(self, child):
        self.send("retired", child.nonce, barrier=True)


def worker(root, token, job_name):
    # No fixture, helper or driver execution before assignment and a live
    # parent authorization. Nested resource jobs retain their own limits.
    kernel = kernel_api()
    handle = checked(kernel.OpenJobObjectW(1, False, job_name))
    try:
        checked(kernel.AssignProcessToJobObject(handle, kernel.GetCurrentProcess()))
    finally:
        checked(kernel.CloseHandle(handle))
    with (root / "progress.jsonl").open("xb", buffering=0) as stream:
        writer = Publisher(root, token, stream)
        writer.send("joined", os.getpid(), barrier=True)
        request = json.loads(bounded(root / "request.json"))
        require(request["token"] == token and request["profile"] == root.name, "wrong profile request")
        verify_inputs(request)
        driver = runpy.run_path(str(DRIVER))
        verify_inputs(request)
        operation = driver[request["operation"]]
        report = operation(Path(request["binary"]), root, {"digest": request["source"], "supervisor": token},
                           request["transport"], writer)
        verify_inputs(request)
        require(json.loads(bounded(root / "results.json")) == report, "worker report mismatch")
        writer.send("complete", digest(root / "results.json"))


class ProcessWitness:
    """Keep the actual job member handle, never look up a recycled PID at exit."""

    def __init__(self, job, pid):
        k = self.k = job.kernel
        k.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        k.OpenProcess.restype = wintypes.HANDLE
        k.IsProcessInJob.argtypes = (wintypes.HANDLE, wintypes.HANDLE, ctypes.POINTER(wintypes.BOOL))
        k.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
        k.WaitForSingleObject.restype = wintypes.DWORD
        k.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
        require(type(pid) is int and 0 < pid < 2**32, "invalid process identity")
        self.handle = checked(k.OpenProcess(0x1000 | 0x100000, False, pid))  # query limited + synchronize
        try:
            member = wintypes.BOOL()
            checked(k.IsProcessInJob(self.handle, job.handle, ctypes.byref(member)))
            require(member.value, "process outside supervisor job")
            self.require_running()
        except BaseException:
            self.close()
            raise

    def require_running(self):
        require(self.k.WaitForSingleObject(self.handle, 0) == 258, "fixture process exited prematurely")

    def wait_retired(self):
        # Windows can remove a terminating member from active accounting
        # before its process handle is signalled. Observe both boundaries.
        require(self.k.WaitForSingleObject(self.handle, 5000) == 0, "job member did not exit")

    def require_success(self):
        code = wintypes.DWORD()
        require(self.k.WaitForSingleObject(self.handle, 0) == 0, "unconfirmed fixture process retirement")
        checked(self.k.GetExitCodeProcess(self.handle, ctypes.byref(code)))
        require(code.value == 0, f"fixture process failed: {code.value}")

    def close(self):
        checked(self.k.CloseHandle(self.handle))


class Progress:
    """Only predeclared, successfully verified work advances the idle clock."""

    def __init__(self, token, plan):
        self.token, self.plan = token, plan
        self.last = self.previous = time.monotonic()
        self.sequence = self.index = self.step = 0
        self.generation = -1
        self.rows, self.errors = [], []
        self.last_work = "launch"
        self.active = False
        self.complete = None

    def check(self, now):
        if now - self.last >= IDLE:
            raise TimeoutError(f"no verified progress for {IDLE}s after {self.last_work}")

    def accept(self, record, now, validate=None):
        self.check(now)
        token, sequence, stamp, gen, kind, value = record
        require(token == self.token and type(sequence) is int and sequence == self.sequence + 1 and
                type(gen) is int and type(stamp) in (float, int) and math.isfinite(stamp) and
                self.previous <= stamp <= now and self.complete is None, "invalid or stale progress")
        self.previous, self.sequence = stamp, sequence
        if kind == "joined":
            require(sequence == 1 and gen == -1, "unexpected job membership")
            return
        require(sequence > 1, "worker did not join")
        if kind == "interrupted":
            require(gen == self.generation and isinstance(value, str), "wrong failure generation")
            self.errors.append(value)
            return
        if kind == "ready":
            require(not self.active and gen == self.generation + 1 and gen in (0, 1), "wrong generation")
            if validate:
                validate()
            self.generation, self.active, self.index = gen, True, 0
        elif kind == "complete":
            require(not self.active and self.generation == gen == 1 and not self.errors, "incomplete profile")
            self.complete = value
            return
        else:
            require(self.active and gen == self.generation, "inactive generation")
            expected = self.plan[gen]
            if kind == "retired":
                require(self.index == len(expected), "missing case before shutdown")
                if validate:
                    validate()
                self.active = False
            else:
                require(self.index < len(expected), "unexpected case")
                name, steps = expected[self.index]
                require(value["case"] == name, "case order mismatch")
                if kind == "fault":
                    self.errors.append(value["error"])
                    return
                if kind == "step":
                    # After a failed cold case only, rebuilding the missing
                    # cache in the independent warm case is finite new work.
                    if (self.errors and self.step == 0 and ": warm resource" in name and
                            value["step"] == "baseline"):
                        steps[:0] = RESOURCE_STEPS
                    require(self.step < len(steps) and value["step"] == steps[self.step],
                            f"unexpected progress in {name}: {value['step']}")
                    self.step += 1
                else:
                    require(kind == "case", "unexpected progress kind")
                    self.rows.append(value)
                    if value["result"] != "PASS":
                        self.errors.append(value.get("detail", name))
                        self.step, self.index = 0, self.index + 1
                        return
                    require(self.step == len(steps), f"missing verified steps in {name}")
                    self.step, self.index = 0, self.index + 1
        self.last, self.last_work = stamp, f"{gen} {kind} {value if kind in ('step','case') else ''}"[:300]
        self.check(now)


class Supervisor:
    def __init__(self, root, request, plan):
        self.root, self.request = root, request
        self.progress = Progress(request["token"], plan)
        self.worker = self.child = None
        self.children = []
        self.offset, self.partial = 0, b""

    def event(self, job, record):
        kind, value = record[-2:]
        def validate():
            self.verify_child(job, kind, value)
            self.progress.check(time.monotonic())

        self.progress.accept(record, time.monotonic(), validate)
        if kind == "joined":
            self.worker = ProcessWitness(job, value)
        if kind in ("joined", "ready", "retired"):
            self.progress.check(time.monotonic())
            publish(self.root / f"allow-{self.progress.sequence}.json", self.progress.token)

    def verify_child(self, job, kind, value):
        if kind == "ready":
            self.child = ProcessWitness(job, value["pid"])
            nonce = value["nonce"]
            require(len(nonce) == 32 and nonce.isalnum() and
                    all(old["nonce"] != nonce for old in self.children), "invalid child nonce")
            ready = json.loads(bounded(self.root / f"ready-{nonce}.json"))
            require(ready["started"] is True and ready["source_digest"] == self.request["source"] and
                    ready["binary_hash"] == self.request["binary_hash"] and
                    ready["config_hashes"] == self.request["config"] and
                    {**ready, "asset_hashes": self.request["assets"]} == value, "wrong child identity")
            self.children.append(value)
        elif kind == "retired":
            self.child.require_success()
            identity = self.children[-1]
            require(value == identity["nonce"], "wrong child retirement")
            receipt = json.loads(bounded(self.root / f"stopped-{value}.json"))
            require(all(receipt[k] == identity[k] for k in identity if k not in
                        ("asset_hashes", "clients_retired", "consumer_joined", "archive_stopped")) and
                    all(receipt[k] is True for k in ("clients_retired", "consumer_joined", "archive_stopped")),
                    "invalid shutdown evidence")
            log = bounded(self.root / f"child-{value}.log").decode(errors="replace")
            require("CHECKOUT_FIXTURE_EXECUTED " + value in log and
                    "--- PASS: TestCheckoutCommandFixture" in log, "missing fixture execution")
            self.child.close()
            self.child = None

    def drain(self, job):
        try:
            stream = (self.root / "progress.jsonl").open("rb")
        except FileNotFoundError:
            require(not self.offset, "progress disappeared")
            return
        with stream:
            stream.seek(self.offset)
            data = stream.read(MAX_LOG + 1 - self.offset)
        self.offset += len(data)
        require(self.offset <= MAX_LOG, "oversized progress stream")
        lines = (self.partial + data).split(b"\n")
        self.partial = lines.pop()
        require(len(self.partial) < LINE_LIMIT, "oversized partial progress")
        for line in lines:
            require(len(line) < LINE_LIMIT, "oversized progress record")
            self.event(job, json.loads(line))

    def finish(self, process):
        p = self.progress
        p.check(time.monotonic())
        detail = bounded(self.root / "worker.log")[-2000:].decode(errors="replace")
        require(process.returncode == 0, f"profile worker failed: {detail}")
        require(not self.partial and p.complete and not p.errors, "missing terminal evidence")
        self.worker.require_success()
        verify_inputs(self.request)
        raw = bounded(self.root / "results.json")
        require(hashlib.sha256(raw).hexdigest() == p.complete, "substituted profile report")
        row = json.loads(raw)
        require(row["required"] == [name for batch in p.plan for name, steps in batch] and
                row["transport"] == self.request["transport"] and row["results"] == p.rows and
                row["children"] == self.children and row["wire_failures"] == row["cleanup_errors"] == [],
                "profile report contradicts independent progress")
        p.check(time.monotonic())
        return row

    def run(self):
        publish(self.root / "request.json", self.request)
        job = ToolJob()
        process = None
        try:
            with (self.root / "worker.log").open("xb") as log:
                args = [sys.executable, "-I", "-B", "-X", f"pycache_prefix={self.root / 'unused-cache'}",
                        str(Path(__file__).resolve()), str(self.root), self.progress.token, job.name]
                process = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)
                while True:
                    exited = process.poll() is not None
                    self.progress.check(time.monotonic())
                    self.drain(job)
                    require((self.root / "worker.log").stat().st_size <= MAX_LOG, "worker log exceeded bound")
                    if exited:
                        break
                    time.sleep(.025)
                job.join()
                return self.finish(process)
        except BaseException as failure:
            # ExitStack may replace the exception during job/handle cleanup.
            self.progress.errors.append(f"{type(failure).__name__}: {failure}"[:4000])
            raise
        finally:
            # Even a failed kill/wait must not bypass termination of descendants.
            # The outer runner must stop if it cannot prove ownership retired.
            try:
                # Register in reverse order. Attempt every release, even if a
                # previous one fails. No close error can mask the launch fence.
                with contextlib.ExitStack() as cleanup:
                    if self.worker:
                        cleanup.callback(self.worker.close)
                    if self.child:
                        cleanup.callback(self.child.close)
                    cleanup.callback(job.close)
                    if self.worker:
                        cleanup.callback(self.worker.wait_retired)
                    if self.child:
                        cleanup.callback(self.child.wait_retired)
                    if process:
                        cleanup.callback(process.wait, timeout=10)
                    cleanup.callback(job.join, terminate=True)
                    if process and process.poll() is None:
                        process.kill()
            except BaseException as error:
                raise RetirementError("unconfirmed profile retirement") from error

    def failure(self, error):
        p = self.progress
        causes = []
        previous = error
        while previous and len(causes) < 12:
            causes.append(f"{type(previous).__name__}: {previous}"[:4000])
            previous = previous.__context__
        errors = list(dict.fromkeys(p.errors + causes[::-1]))
        return dict(qualification="FAIL", error=errors[0], errors=errors,
                    results=p.rows, children=self.children, last_verified=p.last_work)


def prepare(root, source, binary, binary_hash, transport, operation, plan):
    request = dict(token=uuid.uuid4().hex, profile=root.name, transport=transport, operation=operation.__name__,
                   source=source["digest"], binary=str(binary), binary_hash=binary_hash,
                   scripts={k: v for k, v in source["files"].items() if k.endswith(".py")},
                   config={p.name: digest(p) for p in (root / "config").iterdir()},
                   assets={name: digest(root / name) for name in ("cty.plist", "h3/res1.bin", "h3/res2.bin")})
    verify_inputs(request)
    return Supervisor(root, request, plan)


if __name__ == "__main__":
    worker(plain_output(Path(sys.argv[1])), sys.argv[2], sys.argv[3])
