# TSR-0135 - CI Fixture Inputs and Synchronization

Status: Monitoring
Date Opened: 2026-11-16
Date Resolved: n/a
Owner: Repository maintainer / Codex
Technical Area: geography and synchronization fixtures, Windows CTY permissions, Linux identity widths, command integration, package and fixture timing
Trigger Source: Chat request
Led To ADR(s): ADR-0419, ADR-0421, ADR-0461

## RCA Summary

### 2026-12-28 License database timeout count

[Ubuntu CI](https://github.com/N2WQ/GoCluster/actions/runs/52410424600/job/162120830180)
reported eight stopped FCC callers in 400 attempts at `56f16f2a`. Requiring
ten failed before file removal. Both [Windows cases](https://github.com/N2WQ/GoCluster/actions/runs/52410424600/job/162120830125)
passed. The caller can stop before SQLite starts or receive an answer at
the deadline. No minimum count follows from the lookup contract.

Commit `40846c8a` forced a cancellation inside SQLite and added Linux file
descriptor checks. The additional driver test below exercises the handoff
after SQLite returns rows. It cannot control every internal driver instruction.
The unwrapped 400-deadline sweep still checks answers and file release.

Under Go 1.27.1 on Ubuntu, disposable overlays made each named test fail
for the following reasons. The unchanged production paths passed the focused
checks. Use the [timing inventory](../runbooks/test-timing-inventory.md)
for the allocation controls, limits and dispositions.

| Test | Injected fault and observed failure |
|---|---|
| `TestBoundedLookupInFlightCancellation` | Propagating caller cancellation exposed a cancellable SQL context. |
| `TestBoundedLookupStallCancellationAndLaterError` | A third outstanding slot let a third caller queue. |
| `TestBoundedLookupRejectsPreviousCanadianDay`, `TestCanadianMidnightRejectsWarmAndInFlightFacts` | Removing the cache day or in-flight date check exposed earlier evidence. |
| `TestPeerLicensePeriodAllowanceAndPause`, `TestCorrectedLocalLicenseSharedByOutputAndRelease` | A 49 ms grant failed the 50 ms check. Ignoring the busy guard started overlapping queries. |
| `TestControllerPartitionsBySourceType`, `TestControllerSuppressesBeforePrimaryDedupe` | Forwarding the suppressed spot produced a third output or a second primary admission. |
| `TestRetryDelayIsBoundedDeterministicAndDoesNotSpin` | Removing the delay violated real retry spacing. Retrying on cancellation advanced the stopped client. |

The additional cases are preventive. The Ubuntu incident established only
the timeout-count failure. [ADR-0461](../decisions/ADR-0461-test-reliability-review.md)
records how to review both directions of test failure.

### 2026-12-16 Login mismatch control closed its own pipe

[Windows job 153645984118](https://github.com/N2WQ/GoCluster/actions/runs/49861150151/job/153645984118)
failed `TestDeliveryLoginFailures` with `io: read/write on closed pipe`
after the real client had registered. The empty command in the failure
came from the synthetic greeting check. Its peer could send a buffered
receipt and close before `deliveryExchange` set the deadline. Go rejects
that operation when either end of a pipe is closed. Forcing the peer to
run first reproduced the failure on the original fixture.

Keep the real TCP submission failure, retirement and readmission outside
the virtual clock. In the four synthetic exchanges the peer now waits for
client EOF or one forbidden extra byte. Check that it remains blocked
through the exchange, then close the client, join the reader and check
the exact bytes and read result. Require just the seventeenth line to
remain unread. A defect that stopped at fifteen still reported the same
sixteen-line error and failed this remaining-input check.

### 2026-12-16 Windows progress fixture failed before the stall

In [CI 49855801752](https://github.com/N2WQ/GoCluster/actions/runs/49855801752/job/153627042864)
the Windows product suite passed 16,256 cases. The subsequent self-test
reported `Wrong silent expiry` with an invalid filename at process creation.
Check whether the child reached `TestReady` before investigating a timeout.

With two Go installations on PATH, `(Get-Command go -CommandType Application).Source`
returned both paths. PowerShell combined them into one filename for the native
launcher. The unchanged fixture reproduced Windows error 123 locally. The
hosted log did not list every PATH entry. The earlier repair in `5d40e7f2`
covered a different lookup in the runner tests.

The progress fixture now asks Go for GOROOT inside the disposable module
and requires one existing absolute `bin/go.exe` for both direct launch paths.
The runner self-test adds a second Go candidate and separately checks a
project-selected toolchain that differs from the first PATH match. A launch
failure must still fail the fixture before it can earn a stall verdict.

### 2026-12-16 Distinguishing failed work from elapsed suite time

[Windows CI 48799469705](https://github.com/N2WQ/GoCluster/actions/runs/48799469705/job/150033307541)
hit the ten-minute **package** alarm. Go reported one second for the active
test. Check the preceding case completions before investigating the test at
the top of the stack. [ADR-0421](../decisions/ADR-0421-windows-cluster-test-progress.md)
gives the default Windows cluster run separate limits for stalled progress and
total runtime. An explicit `-Timeout 10m` still reproduces the old total limit.

Two disposable native Windows runs, ordinary and race, each completed 11
successive 56-second cases and their parent in 616 seconds under the default
guard. These were boundary controls, not measurements of the cluster suite.
Shortened test clocks caught silence, chatter, held output and continued
progress at the absolute ceiling. A clean premature exit failed even after
a named pass. An injected retirement error retained the original test
failure and blocked preparation. Run the product and runner fixtures in
the same PowerShell session as CI. Loading identical monitor files by path
from the disposable checkout caused duplicate type errors. Loading by
source permits the identical copy and rejects changed definitions.

Two different delivery tests reached the same three-second login wait in
[46798115477](https://github.com/N2WQ/GoCluster/actions/runs/46798115477/job/143177186661)
and [49805540619](https://github.com/N2WQ/GoCluster/actions/runs/49805540619/job/153448543539).
The logs do not identify which registration operation took the time.
Check socket prompt, admission ticket release and registered identity before
timing the greeting and individual acknowledgements. The server still owns
the prelogin deadline. After a partial login, close the socket and verify
retirement before restoring the working directory. The focused Windows
ordinary and race selections each passed 88 cases, including a real expired
admission and a withheld greeting.

The optional FCC workload also exposed two input problems. The old command
was refused and the default flood rule suppressed the thirteenth report.
`TestFCCRuntimeStateTCP` checks the refusal and the accepted replacement
`PASS RULE 0 DXSTATE=CA`. Only its in-memory UPSTREAM sender threshold is
set to the 500-report workload. Local Windows and Linux checks received 500
complete TCP lines and 500 decoded archive rows. Check the Git LFS objects
if startup rejects a priors file. This fixture needs the actual data.

The [native probe failure](https://github.com/N2WQ/GoCluster/actions/runs/46696533163/job/142817971707)
also needs phase evidence. Look for the selected image, completed compilation,
live job membership and joined exit in order. In fault tests, establish that
the intended live process owns the disputed operation before triggering
cancellation. A cold compiler can otherwise time out before returning the
injected exit code. The revised Windows runner self-test passed 50 fixture
groups locally. All three Python process-tree controls passed with checks on
the actual handles and zero active job members.

Local Linux fault injections exercised the [timing inventory](../runbooks/test-timing-inventory.md).
Use the failing assertion to identify what each test detects.

| Deliberate fault | Test that failed |
|---|---|
| Omit a losing vote or the final neighboring vote | `TestMaybeApplyResolverCorrectionAppliesWinner`, `TestMaybeApplyResolverCorrectionRejectsNeighborhoodConflict` |
| Substitute a heartbeat for the changed weather generation | `TestPropCaptureSpotAndSpaceWeatherRoundTrip` |
| Remove the tie-break among three simultaneous releases or stop after one tick | `TestTelnetSpotStabilizerReleasesInEnqueueOrderForSameDeadline`, `TestPeriodicCleanupStopHaltsTicks` |
| Skip the stabilizer or directory worker join | `TestRuntimeOutputCloseJoinsStabilizerReleaseConsumer`, `TestRBNDirectoryRuntimeCancelsFetch` |
| Return after 10 ms while a source, warning or cancellation is still held | `TestCanadianRuntimeCloseWaitsForBothSourceOwners`, `TestGridRecoveryCompletionJoinsWarning`, `TestStatsDisplayStopsOnCancellation` |
| Drop the phase deadline on the real publication path | `TestCCResponseDeadlineIncludesControllerQueue`, `TestPC92HandshakeDeadlineIncludesControllerQueue` |
| Allow a retry on expiry or return from Stop before replay retirement | `TestPC92V14RetryHandshakeDeadline`, `TestPC92StopJoinsParkedReplayAndReleasesOwnership` |
| Ignore missed pongs or remove the write-deadline gate | `TestWebSessionMissingPongRetires`, `TestProbeWriteSetAndClearCannotReviveCanceledIO` |
| Reset MQTT backoff at equality, omit the CONNACK read or serialize two handlers | `TestGetBackoffSleepTime`, `TestCustomConnectionFunction`, `TestMatchAndDispatchWorkerPoolAllowsParallel` |

Two more serial delivery parents now reuse one peer manager each.
`TestCorrectionSNRDeliveredPresenceAndDomain` retained all 11 cases and
`TestLegacyHistoryRuntimeDeliveredFloors` all nine. Across three local
ordinary Windows runs per version, the summed parent durations were 19.80,
19.52 and 19.56 seconds at `6743cbd0`, then 3.42, 3.54 and 3.28 seconds.
Both race runs on Windows and Linux retained all 20 cases. Linux blocking
profiles showed cumulative waiting in `Manager.StartLoopback` falling from
15.98 to 0.97 seconds. These numbers describe those two parents only.
When failure was injected after dialing and before the prompt, each parent
stopped after the first case and reported zero active owners after shutdown.

The local full-run comparison on the timing changes over `6743cbd0` counted
named results, including parent tests and subtests. Windows ordinary and
race recorded 16,256 passes with 99 skips and 16,254 with 101 skips.
Linux ordinary and race recorded 16,109 with 101 skips and 16,107 with 103
skips. All prior named outcomes were accounted for. Six new login controls
ran on each OS and one additional native probe ran on Windows. Compare
race with its own selection. Two allocation checks skip under instrumentation
and the topology test uses a different build tag. The final one-byte
prelogin read assertion was rechecked across the Linux Telnet package
after lint, with the same 3,148 results. Injecting a renewed budget made it
fail on the first prompt byte.

For the CustomSCP counterexample, first verify the producer builds.
At this revision the stock `-Baseline` overlay for `4d711a4` fails on
later eviction and test-helper dependencies. That failure proves nothing
about delivery. A temporary producer-only overlay also restored historical
expiry code and isolated the incompatible newer sources. Both refreshed
keys disappeared on reopen. The current consumer registered successfully
then failed the preserved-observation case with one pending item, no ring
entry and no archive row. The missing-observation control still passed.
This diagnostic did not repair the historical overlay in the runner.

### Phase 2 command collection and delivery fixtures

On 2026-12-15, replay of 6,892 complete YAML frames from 12 recorded local
command transcripts showed that checking for the end marker split the whole
growing buffer 1,491,220 times. Checking just the last line removed those
splits. The 33,901,439 input bytes and strict decoder stayed the same.

With Python 3.13.18 and PyYAML 6.0.3 on Windows, three paired collection
samples with decoding stubbed had median times of 27.24 s at `ed2b3f74` and
2.97 s after the change. One separate replay with strict decoding took
100.05 s and 71.03 s respectively. The decoded documents and expected log
bytes matched. Replay excludes server pacing, network traffic and restarts.
For malformed input, compare the exception, wire errors, remaining bytes and
flushed receipt through the actual Telnet reader.

The following serial groups now start five peer managers for 26 fresh sessions.

| Parent | Cases |
| --- | ---: |
| `TestCallCorrectionDeliveredAttributionControls` | 9 |
| `TestReplacementLicenseDeliveredOriginalAndCorrection` | 6 |
| `TestCallCorrectionTemporalDeliveredFreshAuthority` | 4 |
| `TestSelectiveRescueDistanceThreeKeepsFullRails` | 4 |
| `TestSelectiveRescueOverflowNeverAcquiresImmediateAuthority` | 3 |

Using the ordinary Windows runner with Go 1.27.1, the median sum of these
five parent durations across three samples fell from 25.77 s to 5.80 s.
All five parents and 26 children ran and passed without skips in each sample.
Separate Linux blocking profiles showed less waiting in `waitStartupSecond`.
Keep the [session isolation checks](../runbooks/testing-architecture.md#timing-and-fixture-isolation)
when investigating any change in order or runtime. In the overflow cases, a
count of one can hide an incorrect action or replacement of the pending spot.
Check the configured action, original request ID and spot through forced cleanup.
These measurements cover the selected workloads only.

On 2026-12-16, the ordinary Windows command run passed all 138 objectives.
The initial `scripts/test-command-fixes.py --race` run failed two HOLD cases.
In isolation, the first native and ziutek children reached the 150-second
control deadline in `telnet/command_fixture_test.go` during HOLD. The server
then closed the sockets. Check the child log for `fixture control deadline
expired` before attributing EOF or a missing restart preference to HOLD.

An isolated control using the original collector reproduced both expirations
with the same race binary. Only the collector differed in the two source
manifests. In the revised run the eight resource helpers spanned about 29 s
per transport from first specification to last receipt, compared with 7–9 s
ordinarily. This accounts for part of the added time. Disabling only the Go
race detector's exit sleep in a diagnostic run still reproduced the deadlines.
Preserve failed receipts and investigate work inside the child lifetime
before changing the fixture. A passing package race suite cannot qualify
these command profiles.

### 2026-12-16 Command fixture lifetime

The ordinary and isolated race runs had identical source manifests and named
objectives. The native and ziutek Go logs reported control expiry at 150.51 s
and 150.47 s. Both stopped receipts still showed all cleanup flags true.
The deferred shutdown path runs even after Go fails. Require execution markers,
retirement and successful exits together. Another failed run lost the native
case list when an early child exit interrupted report publication.

[ADR-0419](../decisions/ADR-0419-command-fixture-progress.md) replaces the
competing cumulative clocks with supervised progress. For a failed profile
inspect its last verified work, `progress.jsonl`, `worker.log`, child log and
per-generation transcript. An interrupted record grants no time. Preserve
the first error even if stopping the process also fails. Do not reuse the
private stores after uncertain retirement. If a table grows, identify its
next finite checked row and verify the saved state before granting progress.
A repeated read while waiting for the same result must never extend the wait.

Local Windows qualification on December 16 retained all 138 ordered
objectives. The ordinary run took 412.49 s. Two consecutive default race
runs took 532.31 s and 527.27 s. All 36 server processes retired cleanly.
The first main servers under race ran for 159.28–160.52 s from ready to
confirmed retirement, with a maximum verified progress gap under 10.6 s.
The six Python worker launches per run took about 1.6–1.8 s combined
from opening their logs to creating their progress files. This measures
startup only. A separate paced trial obtained matching replies in the same
generation after 240 s for main and after 120 s for reputation and dedupe.
These measurements describe local runs. Hosted timings may differ.

### 2026-12-15 RBN polling and repeated fixture waits

Windows jobs [153077865856](https://github.com/N2WQ/GoCluster/actions/runs/49694985924/job/153077865856),
[152227685262](https://github.com/N2WQ/GoCluster/actions/runs/49452057487/job/152227685262)
and [152172632166](https://github.com/N2WQ/GoCluster/actions/runs/49435895280/job/152172632166)
rejected both initial RBN timestamps. The test inferred the earliest valid UTC
sample by adding the 30-second ticker interval to a wall-clock reading. That
assumes wall time and elapsed timer time advance together. The logs omitted
the bounds, so they cannot establish the direction or cause of the discrepancy.

The runtime test now brackets the real client observations between releasing
the first poll and observing the log writes. A separate monitor test checks
elapsed cadence and client timestamp provenance. For the remaining fixtures,
blocking profiles identified repeated scheduler and startup waits. See
[timing and isolation](../runbooks/testing-architecture.md#timing-and-fixture-isolation)
for the coverage retained in each case.

On Windows with Go 1.27.1, three ordinary runner samples at `9f0fc13e` and
three after the change exercised the same 15 top-level tests in
`./internal/cluster` and `./peer`, plus three new boundary tests afterward.
Each run matched all 104 original RUN/PASS identities with zero skips. The
only normalized field was the validated UTC second in one PC92 case name.
The new checks brought the total to 110 including subtests.

| Selected group | Before median (s) | After median (s) |
| --- | ---: | ---: |
| RBN runtime and cadence | 36.04 | 7.07 |
| Accepted learning and weighted delivery | 50.14 | 28.56 |
| Correction and temporal delivery, 31 cases | 30.59 | 6.09 |
| Peer session, handshake, retry and startup | 38.92 | 0.56 |
| Combined per-run time | 155.67 | 42.35 |

Sum each top-level PASS duration once per run, excluding nested durations
and duplicate output streams. Take the median of each group and the median
of run totals separately. Builds, runner overhead and unrelated tests are
excluded. These local measurements do not predict hosted job duration or a
future failure rate.

### 2026-12-15 HELP wording drift and Club Log connection evidence

In [job 152890391512](https://github.com/N2WQ/GoCluster/actions/runs/49641791062/job/152890391512),
174 offline tests passed. Native and ziutek then rejected the updated
archive introduction and GO filter instructions on initial and restarted
sessions. Commit b827e471 changed the screens while the Python tests and
their synthetic inputs still agreed on the old wording. The
[paired checks](../runbooks/testing-architecture.md#telnet-help-changes)
reproduced both discrepancies before the expectations were corrected.
Keep separate failure controls for the blank line, the personal-rule
exception and the numbered REJECT instructions.

In [job 152785121721](https://github.com/N2WQ/GoCluster/actions/runs/49612428223/job/152785121721),
the Club Log full-grid test reported a generic invalid request. Its combined
assertion cannot identify which check failed. A client address can recur
across distinct accepts. The test now compares per-accept IDs and reports
protocol, user agent, path, pacing and connection failures separately.
`TestClubLogConnectionIdentity` exercises real HTTP/1.1 reuse and models
address recycling on two independent accepts. A repeated ID in the grid
test merits investigation of the transport.

### 2026-12-14 Windows command discovery rejected the correct package

In [job 151376618149](https://github.com/N2WQ/GoCluster/actions/runs/49206693806/job/151376618149)
and [job 151634287454](https://github.com/N2WQ/GoCluster/actions/runs/49284144295/job/151634287454),
171 offline tests passed. Integration then stopped before compilation with
`unexpected checkout module identity`. Each tool log contained 33 Go download
messages followed by the expected `dxcluster/telnet`. The runner merged
stderr with stdout before comparing the entire string. A populated module
cache can hide the failure.

The runner now parses stdout alone for Go environment and package discovery.
It keeps the diagnostic stream and checks the combined byte count again
after descendants exit. Nonzero exit, malformed JSON and extra package
lines still fail. Keep exact identity checks even when the last line looks
correct.

Use the [command integration procedure](../runbooks/testing-architecture.md#command-collection-and-fixture-isolation)
with an empty private `GOMODCACHE`, then repeat with that cache populated.
Check the paired logs for download progress on stderr and the package name
on stdout. Confirm all six profiles against the same source digest. A
successful build alone does not establish command qualification.

### 2026-12-13 parallel listener collisions

Two Linux race-test processes selected port 37683. The custom SCP capacity
test started Telnet there before the correction delivery test could bind its
peer listener. Closing a probe socket frees the port for another process.

For tests that start Telnet or peer listeners directly, use `StartLoopback`,
dial the returned port on 127.0.0.1 and register `Stop` for cleanup. The
accepting socket stays bound from allocation through shutdown. Full runtime
and executable launches still use configured ports and need separate diagnosis.

`TestLoopbackFixtureOwnership` verifies both logins on distinct live sockets.
The original two failing-run cases passed ten paired launches in separate
Linux processes under the race detector.

### 2026-11-19 command integration follow-up

Hosted run 44623331387 passed the Windows product tests and runner fixtures,
then failed all six command profiles at login. The captured transcript shows a
successful shipped `Welcome to` greeting and prompt; the client required the old
`Hello` wording. The operator can configure greeting text, so the client now
checks the correlated schema-7 session callsign after the bounded prompt read.
The protected-login oracle also follows the current v7 warning while retaining
its temporary-defaults and original-file assertions.

The 168 offline Python tests passed locally. The subsequent native and ziutek
source-bound integration completed 130 of 138 objectives with no reported wire
or cleanup failures. Eight HELP-routing/discovery objectives failed because
their exact-header oracle encountered current introductory content first. This
was corrected with exact introductory content and current switch wording while
retaining usage, alias, ordering, terminal and state checks. The 169 offline
tests passed. A subsequent local integration completed 136 of 138 objectives;
the two remaining first-generation HOLD cases exhausted the 120-second profile
deadline, followed by three cleanup deadline errors per transport. Both
second-generation HOLD cases and all HELP objectives passed. The main profile
budget is now 240 seconds; individual operation limits remain unchanged. If a
profile deadline has expired, session retirement receives one separate bounded
30-second window and preserves the original failure and cleanup errors. The 171
offline Python tests and all 138 local source-bound integration objectives then
passed across six profiles, with no wire or cleanup errors and 12 child receipts.
Receipt: `.tmp/command-fixes/20261119-190610-83ba6a46/`. Hosted confirmation
requires publishing the fix and observing a subsequent CI run.

### 2026-11-19 follow-up

Hosted run 44606340988 exposed replay diagnostic fixtures that supplied the
unresolved Windows temporary path after the diagnostic owner had resolved its
root. On the hosted runner this included a short-name path; a separate relative
path fixture assumed the checkout and temporary directory shared a drive. A
scratch provenance assertion also compared the unresolved root. Setup failure
before cleanup registration left diagnostic streams open. The fixtures now
use the owned root, create the relative-path fixture on the checkout volume,
and register cleanup immediately after acquiring the streams. Containment
checks remain in force.

Nightly run 44568056161 exposed a different ordering issue: observing a resolver
winner did not prove that the remaining resource-cap evidence was processed.
The test now drains its admitted evidence synchronously before reading metrics.
The Linux lint job also reported G703 at two private filter filesystem helpers;
their paths originate in validated user-record or preset paths and a sibling
temporary file. Narrow annotations document that ownership. These changes do
not alter operator behavior. Hosted confirmation requires a subsequent run.

- What happened: hosted CI failed geography startup on Linux and Windows and
  CTY permission restoration on Windows. An earlier nightly race run also
  failed corrected-grid scheduler and VOACAP persistence assertions. Follow-up
  CI exposed the remaining ACL mismatch and Linux lint errors; the previously
  blocked command integration then exposed invalid logins and stale schema.
- Why: the geography test read an unexpanded LFS model pointer; two concurrent
  tests assumed intermediate state would survive until their next assertion.
  Follow-up ACL diagnostics found ambient inheritance-control differences and
  inconsistent owner/group projections. Linux native field widths vary by
  architecture. Positive fixture SSIDs violated the current login contract,
  and the cumulative command corpus still assumed generation-four filters/storage.
- What fixed it: geography owns temporary model/reliability inputs; scheduler
  receipt proves admission; the fake forecaster waits for the initial lookup.
  The first ACL trial exposed a hosted inheritance-model mismatch; the v2
  fixture constructs declared security before capturing exact originals.
  The v3 command driver uses accepted one/two-digit positive login identities.
  The portable width adapter preserves identity conversion; v4 migrates all
  command objectives to native seven with both-bank and resource-owner oracles.
- How we know: current source, hosted logs and local command receipts distinguish
  the failure mechanisms; ordinary/race and full qualification results are below.
- Operator/support answer: fixture repairs and portable conversion preserve
  runtime policy. Local success does not establish a hosted Windows repair;
  monitoring remains open until the published patch is observed in hosted CI.

## Triggering Request

- Request date: 2026-11-16
- Request summary: review GitHub CI failures and implement bounded fixture and
  synchronization fixes under Approved v1.
- Request reference: [CI run 43878352822](https://github.com/N2WQ/GoCluster/actions/runs/43878352822).

## Findings

- Root cause: `TestGeographyStartup` enables correction after using a shared
  fixture that resolves configured asset paths into the checkout. CI does not
  expand LFS data, so JSON parsing encounters the `version` pointer header.
  All three reliability tables also came from external production priors.
  The geography test now owns a valid minimal model and finite reliability
  weights, explicitly enables model loading, and checks that it occurred.
  Real cold H3 startup, missing-input failures and consumer controls remain.
- Root cause: `Pending` counts reserved scheduler slots, not released retry
  envelopes. The one-nanosecond scheduler may decrement it before the test
  reads it. The corrected-grid test now receives the actual envelope with
  the existing bounded helper, checking key, evidence and completed-check
  context before using it. Output and reopened-store assertions remain.
- Root cause: `CheckForecastWindow` queues work, then performs a second cache
  lookup. An immediate fake worker can publish between those operations.
  A fixture-local channel now holds completion until the initial lookup
  returns. Context cancellation unblocks early-failure cleanup; worker join
  still fences disk assertions, including raw rows and reloaded metadata.
- Initial ACL explanation (v1): restoring the directory after the child can
  propagate inherited ACEs, but does not explain the directory's own hosted
  mismatch. The trial restores parent first and child last, logs baseline,
  protected, each-restoration and final SDDL/control, and rejects empty SDDL
  conversion results. Exact equality and all permission-denial, unchanged-file,
  startup and successful-publication controls remain. Any remaining difference
  requires evidence-based follow-up rather than normalization or weaker checks.

## Hypotheses and Tests

1. Local production model data is a necessary geography-test prerequisite.
   Rejected: valid temporary inputs preserve enabled loading and geography
   controls without depending on checkout priors.
2. A missing pending slot or immediate forecast proves production work loss.
   Rejected by the current scheduler and cache-lock ownership paths; these
   intermediate observations admit legal timing interleavings.
3. Parent-first restoration completely repairs the hosted Windows descriptor.
   Rejected by follow-up CI 43914092794: both hosted objects gained AI
   (`0x8004` to `0x8404`) although their ACE sequences were unchanged. Owner
   and group appeared inconsistently because snapshots requested only DACL.

## Follow-up: controlled fixture and portable identity conversion

Approved v2 addresses both remaining failures on baseline `df7dbd04`:

- Construct a nested owned directory and file with explicit current-token
  full-control ACLs. Their enclosing TempDir's descriptor is read and checked,
  never written. Query owner, group and DACL consistently at every snapshot.
- Creation alone ignored AI, persisting `0x9004` despite supplied `D:PAI`.
  Finish construction with one supported protected-DACL initialization per
  object, before either original is captured and before either deny is applied.
  There is no retry, alternate baseline, flag masking or legacy/native API.
- Require persisted P/AI and clear AR. Inspect native ACE type, trustee,
  inheritance and access mask, including a noninheritable deny. Restore exact
  O/G/D SDDL and full control flags, with registered cleanup before denial.
  Close creation handles on every path before publication attempts.
- Preserve the actual changed-content removal denial, unchanged input checksum,
  startup consumption and successful post-restoration publication. Separate
  controls prove ordinary publication and restoration through registered cleanup.
- Linux `Stat_t.Dev` is uint32 on MIPS; `Nlink` is uint32 on ARM64 and other
  targets. Both are uint64 on amd64. A private unsigned-width adapter preserves
  widening at the two original call sites without disabling lint or changing
  device/inode identity, link counts or error handling.
- Latest hosted Linux unit, connected Custom SCP, vet and Staticcheck steps
  passed, as did nightly race 43914686754 and both maintained-module jobs.
  Hosted Windows runner self-tests and command integration were blocked behind
  the ACL failure, so v2 explicitly runs those checks locally as well.

The detailed test review preserves actual filesystem evidence rather than
substituting metadata normalization or a synthetic conversion-only test:

| Contract | Failure or false green | Stimulus and observable oracle | Checker and owner |
| --- | --- | --- | --- |
| Declared fixture state | Host ignores supplied creation metadata | Query persisted P/AI/no-AR and exact explicit full-control ACE after construction | `TestCTYFixtureAllowsUnprotectedPublication`; cluster integration |
| Exact restoration | Drop AI/AR, owner/group or denial cleanup | Capture both originals before mutation; compare full control and O/G/D afterward; outer descriptor unchanged | `TestCTYProtectedInputPublication`, `TestCTYFixtureRestoresDuringCleanup`; native ordinary/race |
| Real publication protection | Sharing violation, 304 or temp-create failure masquerades as denial | Closed creation handles, writable temp body, changed HTTP payload, permission error at the replacement step, unchanged input and positive replacement | `TestCTYProtectedInputPublication`; cluster integration |
| Portable identity | Removing casts breaks other architectures or weakens link checks | Real alias/hard-link identities with no skipped Linux cases; compile supported 32/64-bit field widths | `internal/logidentity` tests and Linux amd64/arm64/386/MIPS/MIPS64 compilation |
| Previously blocked CI tail | Unit tests pass while integration never reaches commands | Runner self-tests, pinned Python oracles and source-bound native/ziutek integration | Existing Windows/Python scripts; lead validation |

Local v2 qualification passed targeted ordinary/race Windows tests,
Linux identity race tests (including nonskipped alias/hard-link cases), all five
cross-compilation targets and both platforms' vet, Staticcheck and lint checks.
Windows runner self-tests passed 50 groups. Full results are recorded below.
Source-bound integration exposed an additional existing fixture mismatch:
`K1ABC-70001` is rejected before command execution under ADR-0322's accepted
one/two-digit login-SSID rule. Its child retired cleanly; no profile completed.
The preserved receipt is `.tmp/command-fixes/20261116-123716-7cf01c98/`.

## Follow-up: valid command-fixture allocations

Approved v3 retains v2 and adds only the driver/offline-test fixture repair:

- Replace positive `700NN` SSIDs with the exact two-digit `NN` spelling,
  including generated 21..26, 50..55 and 79..80. Reputation-only 70101..70103
  become 81..83. Update the literal saved-record path and offline readbacks.
- A finite allocation table declares main, dedupe and reputation identities.
  Preflight checks selected bases, ASCII one/two-digit suffixes and duplicate
  full identities before building, staging or creating output. Every positive
  session goes through its allocation-membership guard. Reconnects preserve
  the same full spelling; distinct base calls remain distinct.
- Offline literal expected allocations, malformed/non-ASCII suffixes, leading
  zeroes, collisions, generated endpoints and no-effects preflight checks
  exercise the fixture contract. Source review establishes current caller
  separation: declared inventory uniqueness alone cannot prevent future callers
  from choosing an existing allocation for an unrelated case.
- Deliberate invalid controls, corrupt/legacy records, frequency examples,
  128/129-byte input checks and all 138 semantic registrations remain. Shorter
  names must still prove fitting/oversized response outcomes; no product frame
  limit, login grammar, timeout or admission policy changes are authorized.
- Six new pure offline checks passed. A whole-suite attempt during the native
  runner encountered its intentional shared lock in four interoperability
  tests; it is not qualification evidence. The final serial run passed all 144
  tests. Both Python and PowerShell runners own the same lock.

The source-bound integration now reaches login, but does not qualify: its
legacy schema-four client and flat filter/profile/preset expectations predate
the accepted schema-seven two-bank contract. The first barrier rejects
`GET YAML CONFIG SCHEMA 4`; changing that header alone cannot make the old
storage and filter assertions correct. ADR-0330 expressly rejects translating
arbitrary GO expressions into native CC categories and preserving old filters
or presets during upgrade. Production compatibility behavior must not be
changed to satisfy the stale corpus.

A read-only audit invoked all six existing profile functions independently, so
the first failing profile could not hide the remaining profiles. All 138
registered objectives were attempted: each transport's main/reputation/dedupe
profiles passed only 4/55, 1/7 and 0/7 respectively. These are failed evidence,
not coverage qualification. Later session-quota and EOF failures follow aborted
cases retaining sessions; they do not establish a separate admission defect.
Process-stop receipts establish child retirement despite protocol cleanup
errors. Preserve `.tmp/command-fixes/20261116-132448-f945099f/` and the full audit
`.tmp/command-fixes/20261116-134511-all-a1215c69/`.

Migrating this corpus requires a separate approved scope covering current
wire, both banks, tagged presets, native storage, explicit legacy-reset controls,
resource oracles and assertion-failure cleanup. Approved v3 does not authorize
that migration. Do not skip existing objectives, raise limits or weaken
fitting/oversized assertions to obtain a green result.

## Follow-up: current command-integration contract

Approved v4 retains v2/v3 and migrates the cumulative driver to accepted native
seven behavior. ADR-0330 resolves two-bank ownership, tagged presets and legacy
reset; ADR-0329 resolves the operand-free GO NEARBY predicate. This is test
maintenance, not a restoration of retired product commands or storage behavior.

The same 55 main, seven reputation and seven dedupe objective identities remain
required per transport: 138 total. The driver records every independent profile
even after another fails; any failed, missing, reordered or interrupted objective,
wire failure or cleanup error prevents qualification.

| Existing objective group | Current contract and falsifiable evidence |
| --- | --- |
| Endpoint identity and physical command input | Source-bound child receipts; native/ziutek framing; valid/invalid physical input, command arity and actual archive effects |
| Live preferences, late failures and restart | Complete CONFIG7 and both preset owners; immediate native disk equality before logout; actual replacement faults; clean process retirement and fresh-child restoration |
| Compatible storage, aliases and presets | Separate pre-seven reset controls with exact original backups, preserved shared settings and library completion; later presets survive another SSID's upgrade; native tagged LOAD preserves inactive bank/reference |
| Raw, canonical and decoding-work admission | Structurally native owners; exact refusal reasons and fitting controls; authoritative repair, retry and logout; prospective human/SAVE/LOAD/VALIDATE/PUT/PATCH must refuse before effects |
| MODE, callsign, GRID, NEARBY and taxonomy | Numbered GO predicates and native CC selections; explicit retired-form refusals; literal rule/state goldens, independent archive visibility, both-bank persistence and restart |
| HELP, discovery, DEDUPE, SOLAR, history and HOLD | Current grammar and aliases; bounded printable wire receipts and complete correlated barriers; configured/effective distinction; unchanged preference owners; original countdown, suppression and fresh delivery controls |
| Reputation and unavailable dedupe | Full-SSID preference ownership, independent base-call histories and real loaded gate; runtime count reset only after process replacement; stored unavailable choice is read without rewriting it |

Native disk encoding and machine output have different limits and grammars.
Stored aliases pay the bounded shared work budget; machine uploads reject them.
The isolated environment-gated resource helper reuses the existing telnet test
executable to measure actual Go canonical encoding and final native frames.
Requests, operations, files, output and searches are bounded. Nonce, executable,
source and input/output hashes are verified before artifacts are used. Python
owns literal expected bounds/reasons; generated measurements cannot qualify
themselves. Owner-level frame probes record ordinary and compatible compact
encodings at the observed renderer boundary; the separate exact-encoder/capacity
tests own maximum-capacity correctness. Native login now rejects the old largest
DEDUPE values before a session can inspect them. Live probes therefore prove a
40,000-byte fitting choice and a protected oversized-login refusal. A detached
probe of the actual final-send owner retains the original 49,200-byte fitting
response (65,438 wire bytes) and 49,366-byte body (65,536 before its pause footer),
which must produce only the exact 49-byte refusal. Protection during login is
never counted as proof of that later final-send refusal.
The shared frame refusal sentinel retains historical 65,536-byte wording; its
text alone does not identify which admission boundary was reached.

Assertions inspect disk before logout so final autosave cannot repair a false
pass. Fixtures never rewrite a record after closing its old owner to seed a new
case: EOF alone is not a final-save retirement barrier. New identities use an
already captured native template; changes to an existing identity use actual
admitted commands before reconnect.

Case-owned sessions close in `finally`, preserving the original semantic error
and recording cleanup failures separately. Intentional shared sessions retain
their profile lifetime. Independent semantic groups may reconnect the same
literal SSID only after proving immediate persistence; complete banks, both
references and fresh session state are checked before continuing. No failed
command or refused login is retried. The public client's login delay is adapted
to the private fixture's unchanged loaded 100-accept/second limit, with client
pacing below that bound. Command pacing, server limits and deadlines are unchanged.
Adjacent edit/refusal checks may reuse the last complete correlated CONFIG7
reply from this sole command writer. That snapshot is detached from caller
mutation; errors, legacy projections and other resources cannot replace it.
Every tested command still has its own complete post-command barrier and exact
live/disk assertions. This removes redundant reads rather than dropping cases
or extending the deadline. Per-case elapsed times make remaining pacing failures
visible in the report.

The final source-bound v4 run passed all six profiles and all 138 objectives;
165 serial offline tests passed. Failed development runs remain evidence of the
specific defects corrected, not qualifying retries. Final Go lanes and evidence
are recorded below.

## Decision Linkage

- The command supervisor follows [ADR-0419](../decisions/ADR-0419-command-fixture-progress.md).
  The default Windows cluster package follows [ADR-0421](../decisions/ADR-0421-windows-cluster-test-progress.md).
- The original fixture repairs required no ADR change. Preserve ADR-0344 shared-geography
  startup and ADR-0340 CTY authority. Preserve exact permission restoration.
- Existing history remains in TSR-0126, TSR-0127 and TSR-0128; TSR-0130 records
  the older local-priors prerequisite and local/hosted qualification boundary.
- Support-agent docs impact: Not required. Product behavior and operator
  instructions are unchanged; existing support routes link those records.

## Verification and Monitoring

### v4 evidence

- Final Python 3.13.18/PyYAML 6.0.3 offline qualification used CI's exact
  `python -m unittest discover -s scripts -p 'test*_test.py'` selection and passed
  165 tests. The suite intentionally prints failure/blocked records while
  testing its own refusal paths; its final `OK` and zero exit establish success.
- Final real integration passed native main/reputation/dedupe 55/7/7 and ziutek
  main/reputation/dedupe 55/7/7: 138/138 with no wire or cleanup failures.
  All 12 stopped-child receipts establish retired clients, joined consumer and
  stopped archive. Every source-manifest file still matches the built run.
  Receipts: `.tmp/command-fixes/20261116-151815-54642431/`.
- Native Windows full ordinary and race each passed 13,662 cases with 98 skips
  across 76 packages (61 executed, 15 build-only). Every repaired/added test ran;
  selected CTY/identity and resource-owner checks had no skips. Final runner
  self-tests passed all 50 fixture groups. No new skip path was introduced.
- Linux full ordinary/race each passed 61 test packages and built 16 packages
  without tests; final resource-owner selections also passed
  five cases without skips in ordinary and race modes after the final helper
  addition. Both platforms' full vet, Staticcheck and golangci-lint checks passed;
  lint reported zero issues. Cross-architecture identity and nonskipped filesystem
  evidence from v2 remain applicable: that implementation is unchanged by v4.
- Five targeted native resource cases passed without skips. Direct human
  final-send receipts retain exact 65,438-byte fitting output and 49-byte refusal;
  the corpus verifies literal values, footer, CRLF, width and absence of partial
  output. Owner snapshots separately prove no preference/persistence effects.
- The final diff has lead-owned source review and bounded read-only fixture and
  resource review. The 508-line Go helper keeps four fixed probes under one
  gated request/receipt owner; it is not a general-purpose runner or service.
  The frame probe reports an observed renderer boundary, supplemented by the
  separate exact-encoder/capacity tests; it is not an independent maximum-capacity
  proof for arbitrary compact encodings.
- Logs are in `.tmp/ci-fixtures-v3/`. The latest hosted CI remains 43914092794 at
  `df7dbd04`; no commit, push, hosted rerun or deployment is part of this patch.

| Approved v4 item | Implementation | Validation |
| --- | --- | --- |
| Current schema/bank/storage/preset corpus | `scripts/test-command-fixes.py` and its offline test module | All original 138 objective identities pass across both transports and both process generations; immediate disk and restart checks |
| Bounded actual-encoder and send-owner probes | `telnet/command_fixture_resources_test.go`; `scripts/command_fixture_support.py` | Exact native byte/work causes, fitted positive neighbors, CONFIG frame observations, original human final-send boundary and authenticated receipts; native/Linux ordinary/race owner checks |
| Failure cleanup and bounded execution | Driver session/case ownership and checked same-SSID reconnects | Negative controls retain original semantic errors, retire every newly owned session, reject missing persistence/references and never retry failed commands; final 12 clean child receipts |
| Efficient adjacent state checks | Detached complete CONFIG7 snapshot at every frame, including manual barriers | Mutated caller, wrong resource/schema, incomplete/error frame and diagnostic-refusal negatives; every actual command retains its post-frame/disk assertions; final source-bound qualification |

### v2/v3 evidence

- On baseline `df7dbd04` plus the approved patch, native Windows full ordinary
  and race each passed 13,656 cases with 98 skips across 76 packages (61 executed,
  15 build-only). Final targeted ordinary/race selections each passed all six
  CTY/identity cases without skips. The ordinary full run preceded only the
  diagnostic error-wrapping correction; final targeted tests and static checks
  cover that correction. The full race run includes it.
- Linux full ordinary and race each passed 61 test packages and built 16
  packages without tests. Real Linux identity/hard-link race tests passed.
  Linux amd64, arm64, 386, MIPS and MIPS64 identity test binaries compiled;
  cross-compiled binaries were not executed on those other architectures.
- Full vet, Staticcheck and golangci-lint passed on Windows and Linux; both
  lint runs reported zero issues. Windows runner self-tests passed 50 groups.
- Python 3.13.18/PyYAML 6.0.3 serial offline tests passed 144 tests. Real command
  integration failed against schema-seven behavior as described above. No
  command-integration profile qualified.
- Logs are in `.tmp/ci-fixtures-v2/` and `.tmp/ci-fixtures-v3/`. These are local
  results; no commit, push, hosted rerun, deployment or production-performance
  result is established. The latest hosted CI remains run 43914092794; nightly
  race 43914686754 passed at the same baseline.

| Approved item | Implementation | Validation |
| --- | --- | --- |
| v2 controlled ACL fixture | `internal/cluster/cty_protected_input_windows_test.go` | Persisted native ACL structure, exact O/G/D/control restoration, outer descriptor preservation, denial/hash/startup/positive publication and cleanup controls; native targeted/full ordinary/race |
| v2 portable identity conversion | `internal/logidentity/identity_linux.go` | Real nonskipped Linux identity/hard-link tests, five architecture compilations, full Linux ordinary/race and zero-issue lint |
| v3 valid positive login allocations | `scripts/test-command-fixes.py`, `scripts/test_command_fixes_test.py` | Six allocation/preflight/guard oracles; 144 serial offline tests; all six live profiles attempted, exposing the separate stale schema/model failure |

### v1 evidence

- Targeted native Windows ordinary/race selections passed all 50 cases without
  skips, including exact CTY descriptor restoration and all geography modes.
  Linux targeted ordinary selection also passed.
- Linux full ordinary and race commands (`go test -count=1 -timeout=10m ./...`
  and the same command with `-race`) each passed 61 test packages and built
  16 packages without tests. The race command exited zero.
- Repeated race checks passed each synchronization test 60 times on Linux
  (`-count=20 -cpu=1,2,4`), and nine times on Windows (three runner invocations
  per `GOMAXPROCS=1,2,4`). The native runner required both named tests to pass.
- Native Windows full ordinary (`scripts/test-windows.ps1`) and full race
  (`scripts/test-windows.ps1 -Race`) each passed 13,654 cases with 98 skips
  across 76 packages (61 executed, 15 build-only). Every repaired test ran and
  passed; the optional hash-pinned flood-recorder capture test was skipped,
  so these runs supply no recorder-capture evidence.
- Windows targeted vet and Linux full vet/Staticcheck passed. Linux lint reports
  two pre-existing `unconvert`
  findings at `internal/logidentity/identity_linux.go:20,22`; that production
  file is unchanged and outside Approved v1. Lint exited one; it is not a pass.
- Validation was collected on 2026-11-16 over baseline `d2e93b52` plus the
  Approved v1 test changes. Local command logs are in `.tmp/ci-fixtures-v1/`.
- Stop ACL repair if either original descriptor differs. Do not weaken equality,
  drop inheritance flags, add retries/skips, or substitute restoration APIs.
- Hosted rerun/publication is outside Approved v1. Hosted CI success, production
  behavior and runtime performance are not established by local test results.

| Approved item | Implementation | Validation |
| --- | --- | --- |
| Owned geography priors | `internal/cluster/geography_startup_test.go`; existing numeric fixture helper | All seven cold child modes, enabled model check, missing H3 and consumer controls; full ordinary/race on both platforms |
| Scheduler ownership | `internal/cluster/corrected_grid_delivery_test.go`; existing bounded envelope receiver | All 18 corrected-grid scenarios and reopened-store assertions; repeated and full ordinary/race checks |
| Worker publication ordering | `pathreliability/voacap_fallback_test.go`; cancellation-aware completion gate | Empty initial cache, exactly one completion, joined raw persistence and reload checks; repeated and full ordinary/race checks |
| ACL diagnostic trial | `internal/cluster/cty_protected_input_windows_test.go` | Exact local descriptor equality, denial/hash/startup/positive publication controls in targeted and full native ordinary/race; hosted result outstanding |

## References

- [Nightly race 43726369225](https://github.com/N2WQ/GoCluster/actions/runs/43726369225).
- [Follow-up CI 43914092794](https://github.com/N2WQ/GoCluster/actions/runs/43914092794)
  and [passing nightly race 43914686754](https://github.com/N2WQ/GoCluster/actions/runs/43914686754).
- [ADR-0322](../decisions/ADR-0322-local-user-login-ssids.md),
  [ADR-0329](../decisions/ADR-0329-nearby-boolean-predicate-and-generation-six.md),
  [ADR-0330](../decisions/ADR-0330-native-cc-banks-and-generation-seven.md).
- [Windows inheritance propagation](https://learn.microsoft.com/en-us/windows/win32/api/aclapi/nf-aclapi-setnamedsecurityinfow).
- [TSR-0126](TSR-0126-cty-grid-classification.md),
  [TSR-0127](TSR-0127-stabilizer-live-output.md),
  [TSR-0128](TSR-0128-shared-geography-startup.md),
  [TSR-0130](TSR-0130-main-test-firewall-path.md).
