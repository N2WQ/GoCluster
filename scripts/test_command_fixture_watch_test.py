"""Adversarial controls for command profile progress, retirement and evidence."""
import io
import json
from pathlib import Path
import runpy
import sys
import tempfile
import time
import unittest
from unittest import mock

import command_fixture_support as support
import command_fixture_watch as watch

driver = runpy.run_path(str(watch.DRIVER))
Suite = driver["CommandSuite"]


def progress(steps=None):
    clock = watch.Progress("token", [[("first", steps or [])], [("second", [])]])
    clock.last = clock.previous = 0
    clock.accept(["token", 1, 0, -1, "joined", 123], 0)
    clock.accept(["token", 2, 0, 0, "ready", {}], 0)
    return clock


def case(name="first", status="PASS"):
    return dict(case=name, result=status, elapsed_seconds=1)


class ProgressControls(unittest.TestCase):
    def test_all_three_private_paths_have_two_generations_and_unique_inventory(self):
        names = []
        for transport in ("native", "ziutek"):
            for key, counts in (("profile", (30, 25)), ("reputation_profile", (5, 2)), ("dedupe_profile", (4, 3))):
                batches = driver["progress_plan"](driver[key], transport)
                self.assertEqual(tuple(map(len, batches)), counts)
                for generation, batch in enumerate(batches):
                    for name, steps in batch:
                        self.assertTrue(name.startswith(transport))
                        self.assertNotIn(f"/{1-generation}:", name)
                        self.assertEqual(len(steps), len(set(steps)), name)
                        if "warm resource" in name:
                            self.assertEqual(steps, ["K1ABC-24", "K1ABC-25", "K1ABC-26", "K1ABC-28", "K1ABC-29"])
                        if "prospective human" in name:
                            self.assertEqual(steps, ["prospective"])
                        names.append(name)
        self.assertEqual(len(names), 138)
        self.assertEqual(len(set(names)), 138)

    def test_verified_rows_can_outlive_all_three_old_deadlines(self):
        for tag in ("HELP routes", "filter discovery"):
            plan = driver["progress_plan"](driver["profile"], "native")
            steps = next(items for name, items in plan[0] if tag in name)
            clock = progress(steps)
            for index, step in enumerate(steps, 1):
                elapsed = 6 * index
                clock.accept(["token", index + 2, elapsed, 0, "step", dict(case="first", step=step)], elapsed)
            self.assertGreater(elapsed, 240)
            clock.accept(["token", clock.sequence + 1, elapsed, 0, "case", case()], elapsed)
            self.assertEqual(clock.rows, [case()])

    def test_gap_includes_equality_backlog_and_exit(self):
        for stamp, now in ((150, 150), (1, 150), (149, 151)):
            clock = progress()
            with self.assertRaises(TimeoutError):
                clock.accept(["token", 3, stamp, 0, "case", case()], now)
            self.assertEqual(clock.rows, [])
        with self.assertRaises(TimeoutError):
            progress().check(150)

    def test_invalid_work_never_grants_time(self):
        for wrong in (["wrong", 3, 2, 0, "case", case()], ["token", 4, 2, 0, "case", case()],
                      ["token", 3, 2, 1, "case", case()], ["token", 3, 2, 0, "case", case("second")],
                      ["token", 3, 2, 0, "poll", case()], ["token", 3, 2, 0, "retired", "old"],
                      ["token", 3, 2, 0, "complete", "digest"], ["token", 3, 3, 0, "case", case()],
                      ["token", 3, float("nan"), 0, "case", case()]):
            with self.subTest(record=wrong), self.assertRaises(ValueError):
                progress().accept(wrong, 2)
        for bad in ("first-row", "heartbeat", "SHOW HOLD"):
            clock = progress(["first-row", "second-row"])
            clock.accept(["token", 3, 40, 0, "step", dict(case="first", step="first-row")], 40)
            with self.assertRaises(ValueError):
                clock.accept(["token", 4, 41, 0, "step", dict(case="first", step=bad)], 41)
            self.assertEqual(clock.last, 40)
        with self.assertRaises(ValueError):
            progress(["unexecuted"]).accept(["token", 3, 2, 0, "case", case()], 2)

    def test_failed_cold_measurement_does_not_mask_warm_retry_or_reset_failure(self):
        name = "native: warm resource refusals retry authoritative saves and logout"
        clock = progress(list(watch.RESOURCE_STEPS))
        clock.plan[0].append((name, ["verified"]))
        clock.accept(["token", 3, 1, 0, "step", dict(case="first", step="baseline")], 1)
        clock.accept(["token", 4, 2, 0, "case", case(status="FAIL")], 2)
        self.assertEqual(clock.last, 1)
        for i, step in enumerate((*watch.RESOURCE_STEPS, "verified"), 5):
            clock.accept(["token", i, i, 0, "step", dict(case=name, step=step)], i)
        clock.accept(["token", i+1, i+1, 0, "case", case(name)], i+1)
        self.assertTrue(clock.errors)
        self.assertEqual([r["result"] for r in clock.rows], ["FAIL", "PASS"])

    def test_wire_and_cleanup_faults_deny_credit_and_keep_first_failure(self):
        for fault in ("wire", "cleanup", "assertion"):
            suite = Suite.__new__(Suite)
            suite.sessions, suite.results, suite.wire_failures, suite.cleanup_errors = [], [], [], []
            suite.deadline, suite.monitor = time.monotonic() + 100, mock.Mock()
            def operation():
                if fault == "wire":
                    suite.wire_failures.append("bad frame")
                    suite.checkpoint("never")
                else:
                    connection = mock.Mock()
                    connection.close.side_effect = TimeoutError("close failed")
                    suite.sessions.append(connection)
                    if fault == "assertion":
                        raise ValueError("first assertion")
            suite.case("example", operation)
            calls = suite.monitor.send.call_args_list
            self.assertEqual(calls[-1].args[0], "case")
            self.assertEqual(calls[-1].args[1]["result"], "FAIL")
            self.assertFalse(any(call.args[0] == "step" for call in calls))
            if fault == "assertion":
                self.assertEqual(calls[0].args[0], "fault")
                self.assertIn("first assertion", calls[0].args[1]["error"])

    def test_initial_login_failure_is_visible_before_shutdown(self):
        run = driver["profile"]
        monitor, child = mock.Mock(), mock.Mock()
        child.stop.side_effect = TimeoutError("shutdown also failed")
        with tempfile.TemporaryDirectory(dir=support.ROOT / ".tmp") as directory, \
                mock.patch.dict(run.__globals__, Child=mock.Mock(return_value=child),
                                fixture_session=mock.Mock(side_effect=ValueError("login refused"))), \
                self.assertRaisesRegex(TimeoutError, "shutdown also failed"):
            run(None, Path(directory), {}, "native", monitor)
        monitor.send.assert_called_once_with("interrupted", "ValueError: login refused")
        monitor.retired.assert_not_called()

    def test_setup_wire_error_denies_first_case_credit(self):
        suite = Suite.__new__(Suite)
        suite.sessions, suite.results, suite.wire_failures, suite.cleanup_errors = [], [], ["login frame"], []
        suite.deadline, suite.monitor = time.monotonic() + 120, mock.Mock()
        suite.case("first", lambda: suite.checkpoint("setup"))
        self.assertEqual(suite.results[0]["result"], "FAIL")
        self.assertIn("login frame", suite.results[0]["detail"])
        self.assertFalse(any(c.args[0] == "step" for c in suite.monitor.send.call_args_list))
        suite.case("next", lambda: None)
        self.assertEqual(suite.results[1]["result"], "PASS")

    def test_retirement_does_not_shorten_live_budget(self):
        suite = Suite.__new__(Suite)
        suite.deadline = time.monotonic() + 120
        original = suite.deadline
        with suite.retirement_deadline():
            self.assertEqual(suite.deadline, original)

    def test_no_successor_if_stop_and_abort_fail(self):
        for method in ("kill", "wait"):
            child = support.Child.__new__(support.Child)
            child.process, child.log = mock.Mock(), io.BytesIO()
            child.check_running = mock.Mock(side_effect=RuntimeError("lost STOP"))
            child.process.poll.return_value = None
            getattr(child.process, method).side_effect = TimeoutError("retirement unknown")
            start = mock.Mock(return_value=child)
            monitor = mock.Mock()
            with self.assertRaisesRegex(TimeoutError, "retirement unknown") as caught:
                for generation in range(2):
                    driver["finish_generation"](start(), None, monitor, [], [], [])
            start.assert_called_once()
            monitor.retired.assert_not_called()
            self.assertIn("lost STOP", str(caught.exception.__context__))

    def test_failed_log_close_still_stops_child(self):
        suite, child, monitor = mock.MagicMock(), mock.Mock(), mock.Mock()
        suite.log.close.side_effect = OSError("transcript")
        with self.assertRaisesRegex(OSError, "transcript"):
            driver["finish_generation"](child, suite, monitor, [], [], [])
        child.stop.assert_called_once()


class EvidenceControls(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(dir=support.ROOT / ".tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.binary = self.root / "binary"
        self.binary.write_bytes(b"build")
        self.source = self.root / "driver.py"
        self.source.write_bytes(b"driver")
        self.request = dict(token="token", binary=str(self.binary), binary_hash=support.digest(self.binary),
                            scripts={str(self.source.relative_to(support.ROOT)): support.digest(self.source)},
                            transport="native")
        self.supervisor = watch.Supervisor(self.root, self.request, [[("first", [])], [("second", [])]])
        self.supervisor.worker = mock.Mock()
        self.report = dict(transport="native", results=[case(), case("second")], required=["first", "second"],
                           children=[{"nonce": "one"}, {"nonce": "two"}], wire_failures=[], cleanup_errors=[])
        self.supervisor.progress.rows = list(self.report["results"])
        self.supervisor.children = list(self.report["children"])
        self.file = self.root / "results.json"
        self.save(self.report)
        (self.root / "worker.log").touch()

    def save(self, report):
        self.file.write_text(json.dumps(report))
        self.supervisor.progress.complete = support.digest(self.file)

    def finish(self):
        return self.supervisor.finish(mock.Mock(returncode=0))

    def test_exit_zero_cannot_substitute_stale_or_incomplete_evidence(self):
        self.assertEqual(self.finish(), self.report)
        for changes in (dict(results=[case()]), dict(results=[case(), case()]), dict(required=["second", "first"]),
                        dict(transport="ziutek"), dict(children=[]), dict(wire_failures=["missing barrier"]),
                        dict(cleanup_errors=["unjoined"])):
            self.save({**self.report, **changes})
            with self.assertRaises(ValueError):
                self.finish()
        self.save(self.report)
        self.file.write_text("{")
        with self.assertRaisesRegex(ValueError, "substituted"):
            self.finish()
        self.file.unlink()
        with self.assertRaises(FileNotFoundError):
            self.finish()

    def test_worker_crash_after_pass_and_code_drift(self):
        with self.assertRaisesRegex(ValueError, "worker failed"):
            self.supervisor.finish(mock.Mock(returncode=3))
        self.supervisor.worker.require_success.side_effect = ValueError("failed after PASS")
        with self.assertRaisesRegex(ValueError, "failed after PASS"):
            self.finish()
        self.supervisor.worker.require_success.side_effect = None
        for path in (self.source, self.binary):
            original = path.read_bytes()
            path.write_bytes(b"drift")
            with self.assertRaisesRegex(ValueError, "changed"):
                self.finish()
            path.write_bytes(original)

    def test_shutdown_receipt_cannot_hide_failure(self):
        sup = self.supervisor
        sup.progress = progress()
        sup.progress.accept(["token", 3, 1, 0, "case", case()], 1)
        sup.child = mock.Mock()
        (self.root / "stopped-one.json").write_text(json.dumps(
            dict(nonce="one", clients_retired=True, consumer_joined=True, archive_stopped=True)))
        sup.children = [{"nonce": "one"}]
        (self.root / "child-one.log").write_text("--- FAIL: TestCheckoutCommandFixture (150.51s)")
        previous = sup.progress.last, sup.progress.last_work
        with mock.patch.object(watch.time, "monotonic", return_value=2), self.assertRaisesRegex(ValueError, "execution"):
            sup.event(None, ["token", 4, 2, 0, "retired", "one"])
        self.assertFalse((self.root / "allow-4.json").exists())
        self.assertEqual((sup.progress.last, sup.progress.last_work), previous)

    def test_partial_progress_is_bounded_and_cannot_renew(self):
        path = self.root / "progress.jsonl"
        path.write_bytes(b'["token",1')
        before = self.supervisor.progress.last
        self.supervisor.drain(None)
        self.assertEqual(self.supervisor.progress.last, before)
        with path.open("ab") as stream:
            stream.write(b"x"*watch.LINE_LIMIT)
        with self.assertRaisesRegex(ValueError, "partial"):
            self.supervisor.drain(None)

    def test_job_accounting_failure_fences_next_profile(self):
        job = mock.Mock()
        (self.root / "worker.log").unlink()
        job.join.side_effect = TimeoutError("accounting unavailable")
        job.close.side_effect = OSError("bad handle")
        with mock.patch.object(watch, "ToolJob", return_value=job), \
                mock.patch.object(watch.subprocess, "Popen", side_effect=OSError("launch refused")), \
                self.assertRaises(watch.RetirementError) as caught:
            self.supervisor.run()
        job.join.assert_called_once_with(terminate=True)
        job.close.assert_called_once()
        self.supervisor.worker.close.assert_called_once()
        errors = self.supervisor.failure(caught.exception)["errors"]
        for reason in ("launch refused", "accounting unavailable", "bad handle"):
            self.assertTrue(any(reason in message for message in errors), errors)


    @unittest.skipUnless(sys.platform == "win32", "native Windows job containment")
    def test_stalled_partial_writer_dies_before_return(self):
        # Isolate the stall from Go and network variability. Use the real
        # bootstrap, authorization, progress file, native job and worker handle.
        script = self.root / "probe.py"
        script.write_text(
            "import sys\nfrom pathlib import Path\n"
            f"sys.path.insert(0, {str(watch.ROOT / 'scripts')!r})\n"
            "import command_fixture_watch as watch\n"
            "watch.DRIVER = Path(__file__).with_name('driver.py')\n"
            "watch.worker(Path(sys.argv[1]), sys.argv[2], sys.argv[3])\n")
        self.source.write_text(
            "import time\n"
            "def hang(binary, root, source, transport, writer):\n"
            "    writer.stream.write(b'[')\n"
            "    time.sleep(30)\n")
        self.request.update(profile=self.root.name, source="test", operation="hang",
                            scripts={str(self.source.relative_to(support.ROOT)): support.digest(self.source)})
        (self.root / "worker.log").unlink()
        sup = watch.Supervisor(self.root, self.request, [[], []])
        read = sup.drain
        witnesses = []

        def expire_after_partial(job):
            read(job)
            if sup.partial:
                pid = json.loads((self.root / "progress.jsonl").read_bytes().splitlines()[0])[-1]
                witnesses.append(watch.ProcessWitness(job, pid))
                sup.progress.last = time.monotonic() - watch.IDLE

        sup.drain = expire_after_partial
        try:
            with mock.patch.object(watch, "__file__", str(script)), self.assertRaises(TimeoutError):
                sup.run()
            self.assertEqual(len(witnesses), 1)
            self.assertEqual(witnesses[0].k.WaitForSingleObject(witnesses[0].handle, 0), 0)
        finally:
            for witness in witnesses:
                witness.close()


class TableProgress(unittest.TestCase):
    def test_real_table_loops_renew_only_after_state_checks(self):
        # Use the actual iterators and checkpoint placements. Wire decoders
        # and saved-state oracles have their own independent negative tests.
        batches = driver["progress_plan"](driver["profile"], "native")
        for function, tag in (("help_routing_cases", "HELP routing"), ("filter_discovery_cases", "discovery wording")):
            name, steps = next(pair for pair in batches[1] if tag in pair[0])
            clock = progress(steps)
            suite = Suite.__new__(Suite)
            suite.monitor = mock.Mock()
            suite.sessions, suite.results, suite.wire_failures, suite.cleanup_errors = [], [], [], []
            suite.deadline, suite.error_counts, suite.case_name = 150, (0, 0), "first"
            checked = []
            def verified(*args):
                checked.append(True)

            def send(kind, value):
                self.assertEqual(len(checked), clock.step + 1, name)
                t = 6 * len(checked)
                clock.accept(["token", clock.sequence+1, t, 0, kind, value], t)

            def session(suite, call):
                dialect = "go" if call.endswith(("73", "75")) else "cc"
                current = mock.Mock()
                current.get.return_value = dict(configuration=dict(settings=dict(dialect=dialect)),
                    status=dict(server=dict(auto_read_pause_min_rows=10, auto_read_pause_seconds=30),
                                session=dict(pause_active=False, diagnostic_comments="OFF"),
                                presets={dialect: dict(associated=True, name="HELP18"+dialect.upper(), modified=False)}))
                return current

            suite.monitor.send.side_effect = send
            shortcuts = driver["HELP_SHORTCUT_MODES"]
            modes = [dict(name=k, filter_visible=True, cc_shortcut=True,
                          variants=["CW_ALIAS", "COMMENT", "BAND", "MODE"]) for k in shortcuts]
            modes.append(dict(name="TEST_MODE", filter_visible=True))
            config = dict(telnet=dict(auto_read_pause_min_rows=10, auto_read_pause_seconds=30), modes=modes)
            doubles = dict(fixture_session=session, stored_document=lambda raw: config,
                           require_help_routing_saved=mock.Mock(), require_discovery_saved=mock.Mock(),
                           require_setting_control=lambda *args: args[0].get(),
                           resume_help_fixture=lambda c, record, doc, **kw: (c, doc),
                           help_routing_readback=lambda *a: (a[0].get(), False),
                           discovery_readback=lambda *a: a[0].get(),
                           discovery_file_receipt=mock.Mock(), require_help_routing_state=verified,
                           require_discovery_owners=verified)
            run = driver[function]
            with mock.patch.dict(run.__globals__, doubles), mock.patch.object(Path, "read_bytes", return_value=b""):
                run(suite, Path("unused"), 1, {f"VE3ABC-{i}": {} for i in range(73, 77)})
            self.assertEqual(clock.step, len(steps))
            self.assertGreater(clock.last, 240)
