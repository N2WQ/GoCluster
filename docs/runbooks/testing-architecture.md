---
title: Testing Architecture
description: Test ownership, execution lanes, fixture isolation, and qualification boundaries.
---

Owner tests retain exhaustive semantics. Composed tests witness distinct wiring,
transport, persistence and lifecycle mechanisms. Retired integration variants
retain owner coverage, but lose their individual integration runs. Package
counts and test names alone do not establish end-to-end qualification.

## Permanent testing scope

Apply the shared [proportionate permanent testing rules](../code-quality.md#proportionate-permanent-testing)
when planning and reviewing test additions. Reuse existing fixtures and lanes;
keep detailed semantics with the owner and use composed checks for distinct
boundary risks. Full qualification machinery is not the default for each fix.
Explain exceptional infrastructure within the existing plan or review, without
creating another approval step or checker.

[ADR-0316](../decisions/ADR-0316-proportionate-permanent-testing.md) extends the
ownership policy without retiring any lane below. July's suite is a reference
for simplicity, not a completeness guarantee or a rollback target. Existing
test reduction needs separately approved, bounded scope distinguishing redundant
evidence from unique regression protection. Renaming or merging files alone is
not a reduction in maintenance burden.

## Execution lanes

| Lane | Entry point | Evidence boundary |
| --- | --- | --- |
| Windows packages | `scripts/test-windows.ps1` | Actual saved binaries; execution, build-only and optional skips reported separately |
| Linux packages | `go test -count=1 ./...`, ordinary/race as selected | Root module, not nested modules or full optional qualification |
| Connected CustomSCP | `scripts/test-customscp-regression.ps1` and explicit CI stage | One fresh database/run identity across producer and consumer processes |
| Command oracle controls | Both Python unittest suites | Collector/accounting faults, not server behavior |
| Checkout command integration | `scripts/test-command-fixes.py` | Source/binary/config identity, both transports, persistence/restart and cleanup |
| Maintained dependencies | Explicit module selections | Selected local-fork regressions omitted by root `./...` |
| Full PC92 qualification | Original wrappers and finalizer | Complete workload/resource/platform obligations on frozen source |

Push/manual CI is post-landing verification. Windows/dependency jobs do not
replace nightly Linux race or risk-triggered local validation. Full qualification
remains outside ordinary CI.

## Timing and fixture isolation

- The RBN runtime test holds the health ticker until the real console snapshot,
  then checks the TCP clients and serialized log observations. The separate
  cadence test runs the monitor with virtual time through two 30-second polls
  and cancellation. The application still uses `time.NewTicker`.
- Selected manual delivery tests verify the configured one-second stabilizer,
  shorten its queue delay before the first send, and inspect the actual release
  before handling it. The scheduler test checks both the first and repeated
  delays just before and at one second. Overflow and live timing tests retain
  their original clocks.
- Serial delivery groups using `startCorrectionEvidencePeer` share one loopback
  manager per group. Each case logs in on a fresh socket, acknowledges registration,
  verifies exclusive ownership and waits for session and context retirement.
  The five groups added in [Phase 2](../troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md#phase-2-command-collection-and-delivery-fixtures)
  and subsequent SNR, historical-floor, CW, decision, accepted-learning and
  support-basis groups stop after a failed child completes cleanup. A zero session count before the prompt cannot exclude a
  pending login. The parent stops the manager and joins its remaining owners.
  Resolvers, pipelines, clients, archives and license fixtures remain case-local.
  Cases that need simultaneous sessions retain separate managers.
- Selected ordinary peer session tests give the startup gate a previous-second
  first reading. Subsequent reads use real time. The gate itself has explicit
  advance, cancellation and stalled-clock checks. Qualification builds always
  use the original peer clock. The DXSpider login cases still exercise the
  real handshake, PC22 deadline and negative wire checks.
- Four serial flood configuration groups restore the original YAML and
  verify all file names and bytes before reuse. Every child still calls Load.
  The Telnet boundary tests clone the common country bank before searching
  for each configuration's frame limit.

Use the [timing inventory](test-timing-inventory.md) to trace waits through
shared helpers. Separate admission, greeting and command acknowledgements.
Hold asynchronous owners at the actual operation and observe completion
before asserting absence or reusing a fixture. In virtual time, advance
through the disputed boundary and let the worker run. For an actual
deadline, retain the live transport and check which operation timed out.
See [TSR-0135](../troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md)
for measurement limits and examples of injected faults.

## Required Windows execution

`-ModuleRoot` accepts only `.`, `third_party/go-sqlite3`,
`third_party/go-sqlite3/qualification` and `third_party/paho.mqtt.golang`.
SQLite's engine is dependency/build coverage. `-Tags` applies to discovery and
compilation. Actual module/package/output paths must stay in allowed roots
without reparse-point escapes.

Required identities are `package::Test/subtest`, with actual RUN then PASS from
the same retained binary. Parent PASS and SKIP cannot qualify a leaf.
Slash-qualified filters require explicit identities. Unfiltered package lanes
may retain documented optional skips.

The [Windows cluster package exception](../../scripts/README.md#windows-cluster-package-deadlines)
uses a ten-minute gap since launch or the last unique matched case pass
and an independent twenty-minute ceiling. The Go alarm is also twenty
minutes. Explicit timeouts bypass this policy. The supervisor creates the
Go tool inside a private Windows job, validates the marker-mode event stream
and requires zero exit, both streams drained and every job member retired.
A recorded failure remains a failure even if subsequent cases pass.

Collect each full identity and status when changing a suite. The monitor
can detect an unmatched RUN, but a case absent from the stream entirely
needs an external comparison or an exact `-RequireCases` entry. Even a
zero exit and a converter package pass can follow premature termination.
The supervised run must also contain the Go harness package PASS frame,
at least one passing case and a terminal result for every started case.

After the Go tool exits, the monitor allows five seconds for both streams
to close and the job to empty. The progress and total deadlines still apply.
It rejects an event line over 1 MiB, more than 1,000,000 records,
more than 65,536 distinct cases or a name longer than 4,096 characters.
It bounds decoded event text at 128 Ã— 1,048,576 characters and buffered
test output at 32 Ã— 1,048,576 characters. Inspect the first failed check,
last pass, active count and elapsed time if a guard expires. The
[runner recovery procedure](../../scripts/README.md#recover-an-interrupted-windows-cluster-run)
applies if job retirement is uncertain. See
[ADR-0421](../decisions/ADR-0421-windows-cluster-test-progress.md).

```powershell
./scripts/test-windows.ps1 -Packages ./telnet `
  -Run '^TestConfigurationClosedOwnerFinalSave$' `
  -RequireCases 'dxcluster/telnet::TestConfigurationClosedOwnerFinalSave'
./scripts/test-windows.ps1 -ModuleRoot third_party/go-sqlite3
```

Use `-PrepareOnly` for stable executable-path preparation and `-Race` when
selected. Firewall policy remains user-managed. The summary separates executed
packages, build-only packages, passed cases and skipped cases. A filtered lane
with no passing cases fails; exact required identities protect the intended set.

The first-party cluster selection includes a separately built plain main image
at `.tmp/windows-tests/dxcluster/internal/cluster/main/gocluster.exe`. Preparation
never launches it. Its private handoff, current-build requirement, no-companion
witness and retirement are covered by the existing runner/real-main fixtures;
see [ADR-0346](../decisions/ADR-0346-stable-real-main-test-image.md). This does not
change non-Windows execution or make the child a race-instrumented application.

Ordinary executable guards and lifecycle artifacts are anchored to the current
checkout. They do not relax the opt-in controlled qualification paths, workloads
or historical evidence. New ordinary guards discover the checkout from the
package working directory and `go.mod`, independently of recorded compiler
source filenames. The output tree remains private to the runner; pre-write
path checks do not promise protection against hostile concurrent replacement.

Windows diagnostic fixtures qualify the actual native PowerShell 7 runner
image, not an arbitrary PATH resolution. A private native supervisor preserves
the existing parent/job, native-wrapper and test-child owners. Atomic job-list
creation, restricted stdio inheritance and a creation-local desktop-app policy
fund the native process tree's containment. Actual live image, distinct PID and
intended-job membership precede release; aggregate process totals alone are not
admission. Failed invocations require confirmed retirement before fixture reuse.
See [ADR-0314](../decisions/ADR-0314-ordinary-fixture-paths-and-native-test-ownership.md).

## Telnet HELP changes

Run these checks together for changes to HELP wording, rendering, routing,
reviewed screens or their validators. From the repository root on Windows,
use the pinned environment below and run sequentially.

```powershell
pwsh -NoProfile -File scripts/test-windows.ps1 -Packages ./commands -Run '^Test(Help|ArchiveHelp)'
if ($LASTEXITCODE) { throw 'Go HELP checks failed' }
& .tmp/telnet-test-venv/Scripts/python.exe -B -m unittest discover -s scripts -p 'test*_test.py' -k help
if ($LASTEXITCODE) { throw 'Python HELP checks failed' }
```

Go compares the rendered GO and CC archive and filter pages to reviewed
screens in `commands/testdata/help-{archive,filters}-{go,cc}.txt`. Python
passes those same pages through the integration decoders, with simulated
echo and pause framing. Review changes to the screens and the independent
expectations separately. Never derive the expected reply from the test input.
Finish with the offline suite and live driver below to verify actual framing,
saved preferences and restart behavior on both transports.

## Command collection and fixture isolation

`Session.frame` checks only the newest complete line for the YAML end marker.
The recovery limit includes the terminator. Keep the original bytes for strict
decoding and wire errors. A successful read leaves any following reply buffered.
On failure the receipt includes as much of the decoded partial suffix as fits
within `MAX_BUFFER` and flags truncation. Offline checks exercise the Telnet
reader directly because saved application transcripts cannot reproduce
negotiation or packet boundaries.

Use PyYAML 6.0.3 in the pinned environment, without optimized Python:

```powershell
& .tmp/telnet-test-venv/Scripts/python.exe -m unittest discover -s scripts -p 'test*_test.py'
& .tmp/telnet-test-venv/Scripts/python.exe scripts/test-command-fixes.py
```

Finish edits before starting the driver. Keep HEAD, source, scripts,
configuration and all other manifest inputs fixed until it exits. A change
during a profile can invalidate the whole run. Save logs under `.tmp/`.
See [TSR-0179](../troubleshooting/TSR-0179-command-revision-check.md) for
the schema 7 response and retry controls.

The driver builds current source and runs native/ziutek command, reputation and
dedupe profiles. In one checkout, run offline fixtures, the driver and the
native runner sequentially. The offline controls exercise the shared exclusive
lock and both builders write the same telnet test executable.

For race qualification repeat the live command with `--race` on an idle
runner. Keep the default race detector settings. Require both transports,
55 main, seven reputation and seven dedupe objectives per transport in
their original order, plus both graceful server exits per profile. Compare
the names and table inputs with a known-good run when changing the harness.

The [supervisor](../decisions/ADR-0419-command-fixture-progress.md) observes
a 150-second gap between verified checkpoints. The clock covers each profile
worker, including native helper work. After failure, retain the run directory
under `.tmp/command-fixes/`. Match the last complete line of `progress.jsonl`
to the case result, transcript and child nonce. Inspect `worker.log` and
`child-*.log` for the first failure. A clean stopped receipt alone cannot
qualify a run. If Windows cannot confirm process retirement, stop launching
profiles and investigate the job before reusing the executable.

On GitHub, two Windows jobs check out the same revision on separate runners.
Require both results when assessing Windows coverage. `windows-product` runs
the Go packages and runner fixtures. `windows-command-oracle` runs the offline
controls before integration and uploads `windows-command-receipts` even on
failure when files exist. A Go failure no longer prevents command diagnostics.

For discovery failures, inspect the paired files in `tool-logs` in the
receipt artifact. For `go env` and `go list`, `<id>.log` holds stdout and
`<id>.stderr.log` holds diagnostics, including module download progress.
The package output must equal `dxcluster/telnet` after trimming whitespace.
Both streams share the 8 MiB per-command limit. The runner polls their sizes
and checks again after the Windows job retires, before reading the result.
See [TSR-0135](../troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md).

Qualification requires independently inventoried leaves, strict envelope types
and raw framing, complete correlated replies, remote logout, immediate disk and
restart evidence, and successful cleanup. Malformed output remains failure even
when parsing can continue. Partial receipts are bounded. Family status reflects
failed, blocked or missing children. Admission refusal cannot become an empty
history pass; bounded archive polling requires exact admitted labels/identities.

Close owned sockets and await registry retirement before restoring working
directories. Unregistration saves before registry removal, so the client-empty
fence covers final profile writes. Runtime witnesses submit work and FIFO
sentinels through the same upstream owner; never run a synchronous resolver
driver beside the live resolver.

## Dependency and qualification boundaries

Select SQLite/VFS and its separate qualification module explicitly on Windows
and Linux. Keep native/fallback, crash/reopen, lock/coherence, mapping budgets and
lifecycle evidence distinct from sustained profiles. Required Windows file
symlink evidence sets `GOCLUSTER_SQLITE_SYMLINK_REQUIRED=1`; unavailable privilege
is failure for that lane.

Bounded dependency CI selects the four portable WAL roots explicitly. It does
not claim the separately required full-qualification Windows symlink proof.

Selected broker-free Paho regressions cover worker parallelism, three inbound
queue outcomes, custom connection and backoff, plus packets. Ordinary/race passes
do not establish broker FVT; full FVT requires separately provisioned endpoints.

Count all changed testing source, including new helpers, scripts, fixtures and
CI. Report declarations, retained semantic vectors and executed rows separately.
Do not fund infrastructure by deleting unreviewed tests.

Fresh PC92 evidence uses Go 1.27.1, all original 11 profiles, 16 check records,
20 correction reviews and ten partitions totaling at most 480 MiB. Rates,
durations, thresholds and pinned DXSpider inputs remain unchanged. Short or
synthetic runs cannot qualify full profiles.

Finish source/docs/maps, freeze raw bytes, and store captures, reviews and
finalization outside the checkout. Cross-platform line endings must match.
Changed source/assets invalidate affected evidence. Failed or unavailable gates
keep acceptance open; production repairs need separate authority.

See [ADR-0299](../decisions/ADR-0299-test-ownership-and-current-source-qualification.md)
and the [qualification contract](../pc92-qualification.md).
