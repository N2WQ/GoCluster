---
title: Test timing inventory
description: Baseline timing dependencies, regression evidence and review boundaries for GoCluster test lanes.
---

# Test timing inventory

Use this with [testing architecture](testing-architecture.md) when a test times out,
a new wait enters a fixture, or a test could pass before the work it observes.
Start with the elapsed operation, its owner and all callers of the helper. The name
of the test running when a package alarm fires can be misleading.

## 2026-12-28 review at `56f16f2a`

Running the [source screen](#reproduce-the-source-screen) below with this
revision found 1,377 Go test files, 588 with timing references (3,506 lines),
330 with direct waits and 650 including possible callers. Another 92 files
matched `testing.AllocsPerRun(` or `runtime.ReadMemStats(` (literal search,
count each file once). Categories overlap and include benchmarks and optional
builds. These are search hits. The review followed selected callers and
fixtures, including Python command deadlines and Windows runner progress
checks. It did not establish the behavior of every match.

Of 40 main CI runs from December 18 through 28 ending with
[52410424600](https://github.com/N2WQ/GoCluster/actions/runs/52410424600),
two failed unit tests. Three others failed release coverage, whitespace or
tool installation. Four of 12 Nightly Race runs failed assertions without a
race warning. See [TSR-0162](../troubleshooting/TSR-0162-benchmark-panic-exit.md),
[TSR-0165](../troubleshooting/TSR-0165-peer-allocation-test.md) and
[TSR-0170](../troubleshooting/TSR-0170-cw-retention-allocation-sampling.md).
Count repeated failures separately from distinct causes.

| Selected case | Disposition and distinguishing check |
|---|---|
| FCC and ISED lookup | Keep the SQL callback and file checks added in `40846c8a`. Separately hold real rows on their way to the caller, observe slot and connection release, and sweep actual deadlines without requiring any particular timeout count. |
| License guard | Check the granted deadline on a virtual clock. Force a busy call before releasing the first query, verify recovery, and count all 40 calls. Keep real feed and socket tests. |
| Flood control | Close the suppression item in the earlier register. Wait for the workers, count all inputs and check source order and dedupe counters. The other open items remain open. |
| RBN retry | Keep real dial spacing. Compare a stopped supervisor to a running one at the virtual retry boundary. |

### Allocation measurements

Ubuntu 24.04, Go 1.27.1, isolated `go test -count=1` and `-race` runs.
Both unchanged tests passed in both builds. Separate temporary overlays
synchronized an unrelated goroutine allocating 8,192 bytes between the two
heap samples, or introduced a real defect in the measured operation.
These experiments show susceptibility. Neither case has been attributed
to a hosted failure in the reviewed runs.

| Test | Unrelated allocation (ordinary / race) | Deliberate defect (ordinary / race) |
|---|---|---|
| [Archive](../../archive/encoding_scratch_test.go) `TestEncodingScratchNoAllocations` | Failed with 1 / 2 allocations | One escaping byte in the 1,025th measured encoding failed with 1 / 1 |
| [PC92](../../peer/pc92_scratch_regression_test.go) `TestPC92ColonFloodRejectsBeforeTokenAllocation` | Failed with 8,320 / 8,320 bytes | Splitting the colon flood before rejecting it failed with 1,040,400 / 1,040,400 bytes |

On December 29 the [archive check](https://github.com/N2WQ/GoCluster/actions/runs/52556517234)
counted two allocations in Nightly Race. Their origin remains unknown.
Both tests now measure in a fresh copy of the saved test binary, preserving
the single sparse allocation check across 2,048 encodings and the 4,096-byte
scratch limit. This excludes activity from other tests. The runtime inside
the child can still allocate. See [TSR-0176](../troubleshooting/TSR-0176-isolated-allocation-tests.md)
for overlapping noise, injected defect and child lifetime checks.

The following peer tests also sample process-wide counters. Retain them
and investigate any failure against the corresponding independent evidence.
No equivalently strict replacement was established here.

- `pc92_scratch_regression_test.go` compares PC18 parsing with the frame
  charge and verifies the version and build.
- `reader_scratch_test.go` includes superseded slice generations in its
  128 KiB parser bound and checks the reply count and complete lease.
- `bounded_index_test.go` checks both growth and compaction against an
  envelope that includes overlapping pointer arrays.
- `dedupe_allocation_test.go` separately checks occupancy, key bytes,
  backing reuse and the size calculation for the complete cache.

## Stage 0 baseline at `6743cbd0`

The table counts tracked Go test **files**. A timing hit includes clock reads,
deadline settings, virtual time and scheduler yields. Direct waits cover sleeps,
timers, context and socket deadlines. The last column includes direct waits and
possible callers of test helpers across files in the same directory. It can
include callers with no direct timing hit. Counts measure review scope only.

| Source | Files | Timing hit | Direct wait | Including possible callers |
|---|---:|---:|---:|---:|
| `internal/cluster` | 236 | 174 | 84 | 160 |
| `telnet` | 209 | 109 | 68 | 170 |
| `peer` | 145 | 92 | 59 | 113 |
| `cmd/peerpoc` | 20 | 17 | 14 | 20 |
| Other root packages | 659 | 151 | 75 | 140 |
| SQLite including qualification | 34 | 5 | 5 | 9 |
| Paho including packets | 20 | 7 | 6 | 6 |
| **Total** | **1,323** | **555** | **311** | **618** |

The 3,187 matching lines include declarations, virtual sleeps and time used as
data. Of the 1,269 root files, 59 have positive `qualification`,
`sqlite3_qualification` or `dashboard_integration` build constraints, with
26 direct wait hits. OS selection, race tags and environment opt-ins overlap
these sets. Establish actual membership from the selected executable.

The non-Go screen covered 48 Python, 56 PowerShell, 11 JavaScript, four MJS,
two shell files and four GitHub workflows. These totals include runtime and
vendor files. Follow workflow invocations through wrappers to their tests,
including release qualification and PC92. Keep the Cloudflare worker and
support-search tests separate from Go and Python execution evidence.

## Failure history

The review of 120 main-branch workflow runs ending at `e501682f` found 36
failed runs across CI and nightly race, including unrelated configuration, lint,
map and fixture-input failures. Match the run, job and first failing operation
before attributing a failure to timing.

| Evidence | What it establishes | Check on recurrence |
|---|---|---|
| [Support basis](https://github.com/N2WQ/GoCluster/actions/runs/46798115477/job/143177186661) and [selective rescue](https://github.com/N2WQ/GoCluster/actions/runs/49805540619/job/153448543539) | Both hit the same three-second delivery login wait. The former reaches it via `acceptedLearningPathsFixture` and `familyAdmissionLogin`, the latter via `newAmbiguityDeliveryFixture`. Neither log identifies the expensive registration operation. | Isolate prompt, admission, greeting, command acknowledgement and cleanup. Preserve the actual downstream delivery verdict. |
| [Windows cluster package](https://github.com/N2WQ/GoCluster/actions/runs/48799469705/job/150033307541) | The package reached ten minutes with only one second reported for the active test. | Distinguish sustained completed cases from a silent process, output chatter or a blocked exit. |
| [Native admission](https://github.com/N2WQ/GoCluster/actions/runs/46696533163/job/142817971707) | Supervisor admission probe exceeded its deadline. | Distinguish cold startup and compilation from joining the intended job and retiring its actual members. |
| [RBN](https://github.com/N2WQ/GoCluster/actions/runs/49694985924), [upload](https://github.com/N2WQ/GoCluster/actions/runs/48798638719) and [path preflight](https://github.com/N2WQ/GoCluster/actions/runs/48919192498) | Existing controls separate monitor cadence, configuration ownership and worker overlap. | Exercise the snapshot before the first monitor tick, committed upload before GET, and measured role overlap in the [short preflight](../troubleshooting/TSR-0097-path-sharding-measurement-clock.md#short-runtime-preflight-scheduling-2026-12-13). Keep scored workloads unchanged. |
| [Benchmark lifecycle](https://github.com/N2WQ/GoCluster/actions/runs/48906778752) and [warmed allocations](https://github.com/N2WQ/GoCluster/actions/runs/48143730410) | The panic child returned the wrong refusal. The allocation child observed an allocation. Timing alone explains neither observation. | Keep the exact injected panic identity, child exit and allocation checks. A watchdog firing cannot satisfy an expected refusal. |

## Review register

These are dispositions at the baseline. A repair target needs both a passing
control and a deliberately broken control failing for its intended reason.
Record the changed source, exact checked cases, outcome and any gap in the
[troubleshooting record](../troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md).
The table itself grants no credit for implementation or execution.

| Disposition | Owner and search anchors | Required evidence |
|---|---|---|
| Repair | Cluster `correctionEvidenceLogin`, `archiveFanoutLogin`, `customSCPDeliveryAwaitLogin`, family, DEDUPE, SELF, bulletin, FCC and pacing clients | Slow valid admission succeeds. Expired login, wrong greeting, absent acknowledgement, stale sibling deadline and leaked ownership are distinguishable. Preserve sole-recipient and no-DIAG cases, exact TCP, peer, ring and reopened archive results. |
| Repair | `acceptRuntimeTestConnection`, human upstream start/stop, asynchronous recovery and shutdown | Accept, cancel and join on early failure. Force a held dependency, witness blocked shutdown, then release it. Refuse reuse when retirement is uncertain. |
| Repair | Cluster `main_test.go`, `prop_capture_test.go`, `prop_report_scheduler_test.go`, `stabilizer_test.go` | Require every vote including dissent before one decision, actual changed generation before shutdown, duplicate rejection while running and equal release deadlines before checking order. A heartbeat cannot substitute for the update. |
| Repair | `spot/cleanup_runner_test.go`, `internal/ratelimit`, `internal/propprior/feed` | Control ticks and interval boundaries. Verify quiescence after stop and zero disabled work after an actual scheduling opportunity. |
| Repair | `peer` scratch, response queue, handshake, replay, outbound gate and retry, `cmd/peerpoc`, `telnet` prelogin, writer and WebSocket tests | Force each disputed phase before cancellation or expiry. Reject reset deadlines, unrelated closure, early replay, bypassed admission and missing heartbeat handling. Retain real transports and operating limits. |
| Repair | Windows runner and diagnostic fixtures, Python command fault controls and `scripts/qualification/test_smoke.py` | Observe real child readiness, the precise injected fault, held pipe or fragmented prompt and final retirement. Prove missing cases and a clean premature exit cannot earn success. |
| Repair | Maintained Paho worker pool, custom connection and backoff tests | Observe a second handler while the first remains blocked, CONNECT pending without CONNACK, and the backoff reset boundary. Join workers on failure. |
| Measure | `TestCorrectionSNRDeliveredPresenceAndDomain` and `TestLegacyHistoryRuntimeDeliveredFloors` | Compare 11 and 9 original leaves with identical inputs, fresh connections, exclusive ownership and proven retirement. Abort before prompt must prohibit reuse. Retain the isolated path if reuse fails safety or cost checks. |
| Retain | `internal/netutil` controlled backoff, RBN cadence, resolver expiry, archive timestamps, release scheduling, FCC per-spot latency and the command HOLD countdown | Exercise the original clock boundary and both sides of it. Real deadline and latency tests still need real measurements. |
| Retain | Commands, UI, grid, replay, HTTP, storage, PSKR, reputation, ULS and toxicity helpers awaiting output, publication or shutdown | A bounded wait ends in the requested value, receipt or joined owner. Review any path that proceeds on expiry, inherits an old deadline or equates silence with completion. Preserve platform-specific lock and cancellation controls. |
| Retain | [Command supervisor](../decisions/ADR-0419-command-fixture-progress.md), [native diagnostic ownership](../decisions/ADR-0314-ordinary-fixture-paths-and-native-test-ownership.md), release and profiling wrappers | A bounded helper, live process or successful parent cannot replace full case and child receipts. Use each lane's real startup, cleanup and external job limits. |
| Open review | `internal/peerdiag/producer_test.go` status borrow, `dedup/secondary_frequency_test.go` forced pair, `floodcontrol/controller_test.go` suppression and `internal/clublog/storage_windows_test.go` cache reader | Brief quiet intervals can miss an operation that has yet to run. Check the existing state and release assertions against an intentionally late contender before deciding whether stronger witnesses are needed. No hosted attribution. |

## Execution boundaries

- Compare full package and subtest names, statuses, semantic inputs and reasons
  for skips against the pre-change run of each lane. Count distinct declarations,
  parent records and actual leaf executions separately. A missing, previously
  executed leaf requires investigation even when the package passes.
- Root Windows and Linux runs omit nested modules. Follow the
  [maintained dependency selections](../../.github/workflows/ci.yml) for SQLite,
  the four WAL qualification roots, Paho's six selected tests and packets under
  ordinary and race builds. Keep engine build evidence separate from tests.
- Verify the actual connected CustomSCP producer identity and both consumer
  outcomes. The private seed path cannot establish that handoff. Run the local
  FCC opt-in explicitly when reviewing its setup. Check the real 138 command
  objectives, both transports and all twelve child lifetimes independently of
  offline controls.
- Track opt-in and provisioned lanes separately, including broker FVT, live peers,
  flood capture, tagged dashboard integration, path campaigns and profiles,
  paced correction, PC92 and the Telnet blackhole exercise. Preserve durations,
  rates, memory limits and scoring rules. Report unexecuted lanes explicitly.

## Reproduce the source screen

Run this Python 3.8+ snippet from a checkout containing the baseline commit. For a
later comparison, change `rev` to the exact revision being audited. It reads
tracked bytes without executing any tests. The helper pass follows unqualified
function-name matches across same-directory test files. It can overcount
through comments, unrelated functions in a file or incompatible build tags.
Methods, aliases, cross-package helpers, embedded scripts and unbounded waits
need caller inspection even when a file has no matches.

```python
import re, subprocess, tarfile
from collections import defaultdict
from pathlib import PurePosixPath as Path

rev = "6743cbd0"
wait = r"\btime\.(Sleep|After|AfterFunc|NewTicker|NewTimer|Tick)\(|\b(WithTimeout|WithDeadline|DialTimeout|Set(Read|Write)?Deadline)\("
timing = re.compile(wait + r"|\btime\.(Now|Since|Until)\(|\b\w*([Tt]imeout|[Dd]eadline)\w*\s*[:=]|\bsynctest\.(Test|Wait)\(|\bruntime\.Gosched\(")
files, helpers = {}, defaultdict(set)
with subprocess.Popen(["git", "archive", rev, "--", "*_test.go"], stdout=subprocess.PIPE) as p:
    with tarfile.open(fileobj=p.stdout, mode="r|") as archive:
        for member in archive:
            if member.isfile():
                f = Path(member.name)
                files[f] = archive.extractfile(member).read().decode("utf-8-sig")
    assert p.wait() == 0
for f, source in files.items():
    for name in re.findall(r"^func (\w+)\(", source, re.M):
        if name != "init" and not name.startswith(("Test", "Benchmark", "Example", "Fuzz")):
            helpers[f.parent, name].add(f)
rows = [(f, line) for f, source in files.items() for line in source.splitlines()
        if timing.search(line.split("//", 1)[0])]
direct = {f for f, line in rows if re.search(wait, line.split("//", 1)[0])}
calls = {f: {g for n in re.findall(r"(?<![\w.])(\w+)\(", re.sub(r"(?m)^func \w+\(", "", s))
             for g in helpers[f.parent, n]} for f, s in files.items()}
seen = direct.copy()
while more := {f for f in files if calls[f] & seen} - seen:
    seen.update(more)
print(len(files), len({f for f, _ in rows}), len(rows), len(direct), len(seen))
```

For the non-Go inventory use `git ls-tree -r --name-only 6743cbd0` and select
`.py`, `.ps1`, `.js`, `.mjs`, `.sh` and `.github/workflows/`. Inspect deadlines,
waits, polling, process ownership, simulated clocks and outer job limits in
both the test and the helper it calls.
