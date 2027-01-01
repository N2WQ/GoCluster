---
title: GoCluster Scripts
description: Local build, validation, release, and operational tooling.
---

## Development And Launcher Validation

Use Go 1.27.1 and the analyzer pins in `docs/dev-runbook.md`. Run
`verify-agentic-tools.ps1` in the actual development shell; quiet mode still
runs version probes. Its fixtures are `test-agentic-tools.ps1` and the DXSpider
dependency preflight fixtures are `test-pc92-dxspider-preflight.ps1`.

From a Windows source checkout, `pwsh -NoProfile -File ./launch-cluster.ps1`
builds one Windows amd64 cluster executable and launches that exact executable.
`logs/cpu-*.pprof` selects the strict PGO route; an absent/empty profile set
selects `build-executable-pair.ps1` with `-pgo=off`. A malformed profile, failed
merge, or failed build is an error, with no launch or stale-binary fallback.
The standalone `consolidate-and-build-pgo.ps1` still requires profiles and the
matching root `gocluster.exe` that captured them.

Both routes publish a unique directory under `.tmp/ordinary` or `.tmp/pgo`
only after the build and hash manifest succeed. They return an object
with `Mode`, `OutputDirectory`, `ClusterPath`, and `ManifestPath`. The builder's
existing `build-executable-pair.ps1` name remains for callers. Prior builds and
root executables remain intact. The launcher
uses the repository's config directory and restores the caller's location and
configuration environment after the process exits. Build target settings
are restored too. This does not start a Linux server from WSL or qualify PGO
performance; matching capture provenance still matters.

Run `test-consolidate-and-build-pgo.ps1` and `test-launch-cluster.ps1` for
successful publication, build/merge failures, exact fresh-path handoff, and
caller-state preservation. These fixtures use controlled tool/process stubs;
they do not start a production cluster.

Tracked PowerShell scripts in this directory are operational tooling for local
builds, release packaging, profiling, console setup, workflow checks, and Codex
skill installation.

Release and PGO scripts stamp the UTC compile date as exactly `YYMMDD`, without
a prefix, commit suffix, or dirty suffix. Commit and build time are stamped
separately; GoCluster does not display or broadcast a dirty flag. Release
tags and names automatically use `YYMMDDrhhhh`, where `hhhh` is the last four
characters of the captured full Git commit hash, for example `261006r9abc`.
No release number is supplied or prompted for. `-PackageOnly` stamps an
intended tag without publishing it. Duplicate tags are rejected, including
same-day retries of the same commit; plain and PGO builds omit release-tag metadata. See [build notes](../README.md#build-and-service-notes).

Run `test-release-identity.ps1` for local parameter, stamping and package-only checks.
Run `test-release-safety.ps1` for disposable Git/native-command/filesystem
fixtures, failure ordering, output ownership, and caller-state restoration.

## Windows Tests With Stable Firewall Paths

See the [testing architecture runbook](../docs/runbooks/testing-architecture.md)
for supported nested modules, tags and exact `-RequireCases` identities. Required
subtests must actually RUN then PASS; a parent PASS or skip is insufficient.

Use PowerShell 7 and the native Windows Go toolchain from this checkout:

```powershell
# Build and list the paths to approve, without executing tests.
pwsh -NoProfile -File scripts/test-windows.ps1 -PrepareOnly
# Run all repository packages through those paths.
pwsh -NoProfile -File scripts/test-windows.ps1
# Targeted runs from PowerShell (arrays are passed directly to the script).
& ./scripts/test-windows.ps1 -Packages ./peer,./internal/cluster -Run 'TestPC92' -Timeout 180s
& ./scripts/test-windows.ps1 -Packages ./peer -Race
```

Pass package arrays directly from PowerShell as shown. A comma-separated
argument passed with `pwsh -File` can reach the runner as one package path.

For an optional full root run on an idle host, use
`./scripts/test-windows.ps1 -OverlapCluster` or add `-Race`.
The default stays serial. The supervised cluster package starts first and
the other packages run one at a time under the same lock. The cluster RUN
line and its output appear together after retirement. An active foreground
test may finish after a cluster failure. An observed failure stops new work.
For diagnosis keep the failed log and repeat serially on the same source.

Use the serial path for package or case selectors, required cases, timeouts,
tags, campaigns, alternate modules and preparation. Overlap accepts empty
GOFLAGS or `-buildvcs=false`. It refuses campaign variables including
GOCLUSTER, CCV2, DXSPIDER and DXC settings and the solar archive override.
See [ADR-0471](../docs/decisions/ADR-0471-windows-cluster-overlap.md).

Each package is compiled with `go test -c -o`, then its saved binary is run in
the package's source directory with `-test.count=1`. This avoids Go's temporary
execution paths and test-result caching. Go's unexpected `os.Exit(0)` safeguard
is retained. The default timeout is 10 minutes per package, with one
[cluster exception](#windows-cluster-package-deadlines). Packages without test
files are build-checked. A build or test failure stops the run. A failed
build cannot launch an old binary. The runner covers package selection,
test name filters, timeouts and race builds. Other Go test flags need a
separately selected command.

Executables live under `.tmp/windows-tests/<full-import-path>/package.test.exe`.
For any checkout, the listening test packages include these checkout-relative
paths. Preparation prints their actual absolute paths:

```text
.tmp\windows-tests\dxcluster\peer\package.test.exe
.tmp\windows-tests\dxcluster\internal\cluster\package.test.exe
.tmp\windows-tests\dxcluster\internal\cluster\main\gocluster.exe
```

Windows Firewall application rules use the **full executable path**. Approve
the needed paths printed by preparation, with the network scope appropriate to
your tests. The runner does not create rules or request elevation. Firewall
policy and successful tests must still be verified on the machine after setup;
stable paths do not resolve Windows Application Control denials. See
[Microsoft's application-rule guidance](https://learn.microsoft.com/en-us/windows/security/operating-system-security/network-security/windows-firewall/rules).

Ordinary and race builds replace the package binaries at the same paths, so they
share approvals for those paths. Selecting the first-party cluster package also
builds its separate real-main child, including during `-PrepareOnly` and filtered
runs. That child keeps its existing plain `go build` mode even under a race parent.
The existing runner lock covers preparation through child retirement. A failed
or two-minute-timed-out child build cannot launch an older saved image. Preparation
prints the absolute child path without starting its listeners. The Windows fixture
requires the runner's prepared-image handoff; direct unmanaged execution fails
instead of creating another temporary listening executable. Config/data/cwd stay
temporary, and both image/cwd must remain companion-free.

Relaunched test children retain their package paths too.
Moving the checkout changes the paths and requires corresponding rule updates.
See [TSR-0130](../docs/troubleshooting/TSR-0130-main-test-firewall-path.md) for the
separate real-main path diagnosis and initial-approval boundary. Private
`GOCLUSTER_TEST_MAIN_EXECUTABLE` metadata is computed and restored by the runner;
it is not a server setting or a supported arbitrary-image override.

Ordinary cluster fixtures require the exact saved executable in the current
checkout, not a historical developer path. Their artifact paths stay under
`.tmp/path-reliability-first-wave`; redirected ancestors are refused before
writes, including a missing destination beneath a junction. Opt-in controlled
campaign/profile/soak paths retain their separate qualification restrictions.

The runner privately forwards its actual PowerShell 7 image through
`GOCLUSTER_TEST_POWERSHELL`, then restores the prior variable state on every
exit path. This is test-only invocation metadata, not a server setting or an
alternate-image selector. PowerShell must be native to Windows; its architecture
is recorded separately from the Go host/target architecture. ARM64 PowerShell
and an amd64 Go toolchain are distinct identities, not a mismatch to hide by
selecting another PowerShell installation.

The diagnostic-wrapper fixture uses that actual image for its private native
supervisor and the unchanged copied `-File` wrapper. The parent owns the job and
supervisor; the supervisor creates wrapper PowerShell atomically into the job,
then retains its creation-returned handle through authenticated adoption.
Only standard handles inherit. A creation-local desktop-app policy prevents
packaged PowerShell's test descendants from breaking away; it changes no
machine policy or operator launch script. Live image, distinct process identity
and intended-job membership checks precede workload release. Unsupported
creation or unconfirmed retirement fails rather than falling back or skipping.
See [ADR-0314](../docs/decisions/ADR-0314-ordinary-fixture-paths-and-native-test-ownership.md)
and [TSR-0103](../docs/troubleshooting/TSR-0103-checkout-paths-and-native-test-containment.md).

One file lock protects all packages and preparation runs in this checkout.
An overlapping invocation is refused. The file
`.tmp/windows-tests/runner.lock` stays on disk. A nonempty lock after an
interruption requires [verified recovery](#recover-an-interrupted-windows-cluster-run).
Keep the output tree private to the runner. Manual launches of these binaries
and concurrent changes to junctions fall outside the lock.
Generated output is already ignored by `.tmp/`. The caller's location and PATH
are restored on success and failure; cross-compilation targets are refused.

Run `pwsh -NoProfile -File scripts/test-test-windows.ps1` for disposable,
network-free fixtures proving path reuse, child execution, working directories,
race execution, preparation, failure propagation, lock exclusion, and refusal
to replace binaries through junctions. See
[ADR-0265](../docs/decisions/ADR-0265-stable-windows-test-executables.md).

### Windows cluster package deadlines

In an ordinary or race run of the root module, the unfiltered, untagged
`dxcluster/internal/cluster` package can run past ten minutes while tests
pass. This applies whether the package was selected alone or with others.
Only the first PASS for each distinct named case with a matching RUN resets
the ten-minute clock. It starts at launch. Logging, starting more tests and
skipping cases do not reset it. At ten minutes without a qualifying pass,
or twenty minutes total, the run fails. The Go test alarm also caps the
package at twenty minutes. The runner buffers this package's output and
prints it after supervision ends. Look for the `Cluster progress guard active`
message before interpreting a quiet console.

An explicit `-Timeout` always selects the supplied Go timeout. For example,
`-Timeout 10m` requests the original ten-minute total and `-Timeout 0`
disables the Go alarm. Neither enables progress monitoring. Other packages,
nested modules, nonempty `-Run` filters, tagged builds (including `-tags` in
`GOFLAGS`) and opt-in campaigns retain the ten-minute default. Any nonempty
value of the following variables selects that original behavior.

- `CCV2_PACED_QUAL`, `GOCLUSTER_CUSTOMSCP_FIXTURE`, `GOCLUSTER_FCC_RUNTIME_PROFILE`
- `GOCLUSTER_PATH_SHARDING_CAMPAIGN`, `GOCLUSTER_PATH_SHARDING_PROFILE`,
  `GOCLUSTER_PATH_SHARDING_SOAK`
- `GOCLUSTER_PC92_Q4_PROFILE`, `GOCLUSTER_PC92_RUNTIME_PROFILE`,
  `GOCLUSTER_PSKR_ZERO_EXPORT`

Preparation executes no tests. Linux runs, the separate command fixture,
individual operation deadlines and external CI job limits remain unchanged.
See [ADR-0421](../docs/decisions/ADR-0421-windows-cluster-test-progress.md).

### Recover an interrupted Windows cluster run

If another run holds the lock, let it finish. If the runner reports
`Unconfirmed Windows test retirement`, the lock contains a launch marker.
The supervisor flushes that marker before launch and clears it only after
verifying that the process tree has retired. A crash can release the file
handle before Windows finishes terminating the job. Package tests,
preparation, the Python command fixture and the CustomSCP regression all
refuse a surviving marker.

Keep all runners stopped. Preserve the logs and the original lock. Do not
delete, replace or bypass it. On the same host, confirm a **Windows restart**
after the interrupted launch. From the affected checkout root in PowerShell 7,
use the following procedure only for an unchanged private output tree with
reliable timestamps. If the file, boot history or ownership is uncertain,
leave the marker in place and investigate.

```powershell
& {
    $ErrorActionPreference = 'Stop'
    $root = (Get-Location).ProviderPath
    if (-not (Test-Path -LiteralPath (Join-Path $root 'scripts/test-windows.ps1') -PathType Leaf)) {
        throw 'Run from the affected checkout root.'
    }
    $path = $root
    foreach ($part in '.tmp', 'windows-tests', 'runner.lock') {
        $path = Join-Path $path $part
        $item = Get-Item -LiteralPath $path -Force
        if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Redirected path: $path" }
    }
    if ($item -isnot [IO.FileInfo]) { throw 'Expected the original runner.lock file.' }
    $lock = [IO.File]::Open($path, 'Open', 'ReadWrite', 'None')
    try {
        if ($lock.Length -eq 0) { throw 'No unresolved launch marker.' }
        $boot = (Get-CimInstance Win32_OperatingSystem).LastBootUpTime.ToUniversalTime()
        $written = [IO.File]::GetLastWriteTimeUtc($lock.SafeFileHandle)
        if ($written -le [DateTime]::FromFileTimeUtc(0) -or $boot -le $written) {
            throw 'Cannot verify a restart after the marker was written.'
        }
        $lock.SetLength(0)
        $lock.Flush($true)
    } finally {
        $lock.Dispose()
    }
}
```

Recovery restores access to the runner. The interrupted run still failed.

## Custom SCP Storage Regression

`pwsh -NoProfile -File scripts/test-customscp-regression.ps1` connects a
deterministically scheduled cleanup refresh to raw persisted values, graceful
reopen and actual local telnet/buffer/archive output. `-Race` compiles both
stages with the race detector. `-Baseline` uses a producer-only overlay of
`4d711a4`; its consumer must fail because that fixture loses refreshed history.
Setup succeeds separately from the preservation verdict, so the consumer sees
the actual defective database.

The baseline producer uses that revision's matching private-API store tests and
benchmarks; incompatible newer tests are isolated by the overlay. The selected
producer checks and current consumer remain intact. Missing historical sources
stop the run before building or executing test binaries.

Each run keeps its manifest and logs under a fresh
`.tmp/customscp-regression/<run-id>/` directory. It shares the stable Windows
test paths and lock described above and restores fixture environment variables.
No firewall or production database changes occur. Run
`pwsh -NoProfile -File scripts/test-test-customscp-regression.ps1` for offline
runner failure fixtures. See the [regression runbook](../docs/runbooks/custom-scp-regression.md)
for evidence boundaries and interpretation.

## Release Preparation

Run `pwsh -NoProfile -File scripts/create-release.ps1 -PackageOnly` to
prepare a local Windows package. Omitting the switch stops the command.
Only [Automatic release](#automatic-release) publishes releases.

Install the Windows build of [dyff 1.12.0](https://github.com/homeport/dyff/releases/tag/v1.12.0)
on the maintainer's PATH for report generation. Baseline packages contain
`CHANGELOG.md` for GitHub, `UPGRADE.md` for operators and `CONFIG-DIFF.md` for
public YAML details. Agents review code-only impacts as well. A text change with no reported structural difference can be a
comment or formatting change; use the source comparison to see it.

Use `-PackageOnly -BaseReleaseTag 261016r429e` to rehearse a historical preview from
a clean checkout and locally available tag. Rehearsal uses the configured
remote URL for links without contacting GitHub. A plain `-PackageOnly` build
omits the report and still produces `data/config-bundle.json`.
`-PackageOnly -AllowDirty` marks a dirty bundle with `dirty_preview: true`.

`create-release.ps1` builds the cluster executable itself. A manual `go build` is not a
prerequisite. Normal releases require clean committed source and fresh module
files/code maps; a refusal includes the repository and offending Git paths.
`-AllowDirty` and `-SkipCodeMapCheck` remain package-only exceptions. Root
`go.mod` and `go.sum` use LF even with `core.autocrlf=true`; ordinary `go mod tidy`
can leave an otherwise tidy CRLF `go.sum` untouched, while `tidy -diff` rejects it.

Preparation uses one ignored `.tmp/release-<id>/` directory. Existing output
directories and ZIPs are replaced only when the private
`.gocluster-release-owner.json` manifest proves their origin and unchanged
contents. It records all staged files/directories and the ZIP hash, and is
written after archiving so it is excluded from the shipped ZIP. Legacy
`ready_to_run/` directories and ZIPs without this manifest are accepted without
manual migration. After the replacement is ready, their contents are preserved
under the reported `.tmp/release-<id>/previous-stage/` and
`previous-package.zip` paths. A lone legacy directory or ZIP is also preserved.
These backups are retained, never automatically deleted. Marked packages with
edited or missing contents or additional runtime files are still refused.
Keep a previously run package as a deployment directory, separate from build
outputs. The script does not delete legacy nested staging directories.

Custom `-PackageDirectoryName` and `-PackageName` are single Windows path
components; bracket-containing names are supported. Reserved device names,
traversal, aliases, Git/source collisions, and junction/symlink traversal are
refused. `-OutputDir` is relative to the repository root or a fully qualified
absolute directory; paths such as `C:`/`C:folder` and `\folder` are refused.
Default outputs remain repo-root `ready_to_run/` and `gocluster-windows-amd64.zip`.
Custom artifacts created by the current invocation are the only final source
check exclusions. Existing custom outputs must be ignored or moved aside to
satisfy the initial comprehensive clean-worktree gate; no ignore settings are
changed automatically.

For a local report, `-Remote` selects the repository URL for comparison links.
It grants no publishing authority.

Source and output directories must have no concurrent writers. Persistent HEAD
or source changes abort preparation. Rechecks cannot detect transient changes
that are reverted between checks. Caller location and `GOOS`/`GOARCH` are restored
on every exit. Go helper tools run with
`CGO_ENABLED=0`, restoring the caller setting on success and failure. Module
tidy and the local Windows executable build retain the caller CGO setting. This avoids
the observed CGO helper execution denial without changing shipped binaries;
other Windows Application Control denials still require policy diagnosis.
Local output promotion retains recoverable previous artifacts;
failed recovery or backup disposal preserves and reports the retained paths.
See [ADR-0242](../docs/decisions/ADR-0242-release-preparation-safety.md)
and [TSR-0040](../docs/troubleshooting/TSR-0040-release-preflight-and-output-safety.md).

### Four-target package rehearsal

Use a clean, trusted checkout with Git LFS, Go, PowerShell 7 and Python 3.12+
for independent inspection. Hydrate `data/fcc/allowlist.txt` and the five
files under `data/rbn/priors/` named `confusion_model.json`,
`spotter_reliability.txt`, `spotter_reliability_cw.txt`,
`spotter_reliability_cw_near_miss.txt` and `spotter_reliability_rtty.txt`. Run from the repository root.

```powershell
pwsh -NoProfile -File scripts/test-release-package.ps1 -TestLastFailure
```

Add `-BaseReleaseTag` with a local ancestor tag and dyff 1.12.0 on PATH to
exercise the upgrade report. Without a baseline, only the configuration
bundle is generated alongside the normal package contents. The optional
failure check builds a second set and interrupts the fourth archive. It
requires the first set to survive unchanged.

The shared helper `New-ReleasePackageSet` in `release-package.ps1` returns
the private workspace, release identity, baseline commit and archive SHA-256
values after checking the complete set. In `.tmp/packages-<id>/`, look for
`gocluster-windows-{amd64,arm64}.zip` and
`gocluster-linux-{amd64,arm64}.tar.gz`. Each contains `ready_to_run/`.
Only the executable, its manifest and platform README vary across targets.
All four use CGO disabled. The Linux binaries are static.

The independent test runs the matching host executable with `--version`.
Native startup still needs separate qualification. No tag, upload, release
or scheduling action occurs. Remove the private workspace after inspection.
See [ADR-0415](../docs/decisions/ADR-0415-shared-release-packaging.md).

### Release documents

Use Python 3.12+, Go and dyff for baseline reports. Follow the
[agent authoring contract](../docs/runbooks/release-impact.md) and
[activation and recovery instructions](../docs/runbooks/release-history.md).
All four release archives carry byte-identical copies of each report.
CHANGELOG.md is the GitHub description. UPGRADE.md covers node actions.
CONFIG-DIFF.md compares public settings. A local package without a baseline
does not claim upgrade coverage.

### Automatic release

[Automatic release](../.github/workflows/release.yml) has 16 opportunities
daily, hourly from 08:30 through 23:30 UTC. The first is 03:30 Eastern
standard time or 04:30 daylight time. The [Cloudflare Worker](../cloudflare/gocluster-scheduler/README.md)
and GitHub cron independently request a check at each slot. Both use the
same queue. Neither waits for the other to fail. If both miss every slot,
the next opportunity is the following day.

The first eligible run to start comparing its captured `main` commit with
Latest uses the day's attempt. A missing trigger or a confirmed skip before
that comparison lets the next hourly check take over. Once comparison
starts, later checks skip even if the commit is unchanged, tests fail, the
run is cancelled or a new commit arrives. A green hourly check alone does
not mean a release was published. See the check summary for the earlier
run and inspect that run's result.

If it matches Latest, only cleanup is needed. Otherwise the commit must descend
from Latest. Both CI and Nightly Race must pass afresh on that commit.
The independent race schedule continues. The Run workflow button is visible
because the App uses dispatch. A human request or rerun cannot publish,
run cleanup or use the daily attempt. Only a first attempt on the public
repository's exact main branch can write. The App sends the slot alone.
GitHub captures the commit, qualifies it and supplies the publication token.

All four native checks and the combined report must pass before a draft
can be created. The publisher checks the previous release again, uploads
four archives and `SHA256SUMS`, checks GitHub's digests and the draft,
then publishes a regular release as Latest. It verifies immutability, the
tag, assets and Latest after publication. There is no second nightly channel.

**Cutover.** Check the [workflow runs](https://github.com/N2WQ/GoCluster/actions/workflows/release.yml)
for queued or active runs using the previous workflow. Let them finish
and check the outcome before updating `main`. A run already admitted can
finish after midnight. If its release appeared today in UTC, today's next
comparison skips both publication and cleanup, even for a different commit.

**Activation checklist.** Before integrating this workflow, a repository
administrator must enable [immutable releases](https://docs.github.com/en/repositories/releasing-projects-on-github/immutable-releases)
and verify `gh api repos/N2WQ/GoCluster/immutable-releases` reports enabled.
Keep administrative credentials out of Actions. Reconfirm the last manual
release is `261215r44b5` (ID 482628968) and its tag still resolves to
`771d1b5740f7c5ccb05765bfe58b2a612a3044b5`. If it changed, review the
migration boundary before activation. Check for drafts and confirm only
this workflow manages releases, Latest and release tags. GitHub cannot
lock the interval between these checks and the next write.

**Recovery.** The read-only check examines up to 100 workflow runs and the
original job results for earlier GitHub and App runs today. Preserve these
records, including skipped checks and rehearsal pushes. Human dispatches
remain in the sequence but cannot consume the day. A rerun cannot erase
the original comparison. If the queue starts a later run first, it must
stand down until the earlier candidate is resolved.
Missing run numbers, ambiguous cancellations and API errors block the check.
Inspect the failing step, verify Actions read access and check prior runs,
drafts and release tags. Later checks can proceed when history is conclusive.
Never delete a run to force recovery. A new UTC day can proceed once the
check has a complete history back to a previous day or the first run.
See [ADR-0420](../docs/decisions/ADR-0420-release-schedule-recovery.md) and
[ADR-0424](../docs/decisions/ADR-0424-dual-release-scheduling.md).
For deployment and rollback follow the [scheduler runbook](../cloudflare/gocluster-scheduler/README.md).
Keep the history check that understands both sources after rollback.

Check the Actions run and actual GitHub state before intervening.
A failed run can leave a draft or even a published release if confirmation
failed. Stop automation if protection is missing. Inspect any conflicting
draft, tag or unexpected release with the owner. Never blindly retry a write.
If GitHub refuses the captured commit after a workflow change on main, keep
the token permissions unchanged and resolve any draft before the next schedule.

After successful publication or an unchanged day, remove up to 14 verified
automated releases strictly older than 14 days, oldest first. Keep Latest
and all historical manual releases. Each release is deleted before its tag.
If interrupted, inspect the reported tag and commit manually. Cleanup never
sweeps orphan tags. A backlog fails the job after the bounded batch. At 100
automated releases or 1,000 total entries, publication stops before draft
creation. Investigate failures and reconcile the inventory with the owner.
Unchanged runs can still prune at capacity.

### Hosted release rehearsal

Push trusted changes to `qualify-stage4` in the public N2WQ/GoCluster repository.
Start the branch at the checked main commit so CI has a previous commit for
the pushed range. This path exercises the publisher up to the first write.
It cannot prove write permissions, private draft visibility, immutable publication
or deletion. Neither publication nor cleanup runs on branch pushes.

**Downloading a test build.** Open the exact run in Actions. The
`candidate-<run ID>-<attempt>` artifact contains four archives and
`SHA256SUMS`. Extract the outer ZIP and check the desired archive against
both the checksum file and the report. For example, in PowerShell run
`Get-FileHash ./gocluster-windows-amd64.zip -Algorithm SHA256`.
The bundle and four qualification records are downloadable for one day
by signed-in readers. Existing CI retains its own command receipts separately.

**Interpreting results.** Artifacts appear before native testing. Require a
passing report and a successful workflow for the same commit and attempt.
Each native job verifies the downloaded contents and runs the packaged
executable under outbound network isolation. Version, data loading, listener
ownership, Telnet, shutdown and cleanup must pass. After the unique login
prompt, the probe signs in as `W6TEST-1`, waits for its callsign prompt and
checks `SHOW BUILD` against the expected product version, release tag and
Go version. It requires `BYE` to return `73!` and close the connection before
recording Telnet success. The H3 and
SQLite checks run separately on each native host.

For branch infrastructure failures, rerun **all jobs**. A partial rerun cannot
reuse previous evidence. For a code failure, fix the cause before a new
push. A failed attempt may still have downloadable archives. Treat all
these builds as unpublished test packages.

Run `python -B scripts/qualification/fixtures.py`,
`python -B scripts/qualification/release_checks.py` and
`pwsh -NoProfile -File scripts/qualification/test-rehearse.ps1` from the
checkout root for the local checks. Native isolation runs on disposable
hosted runners only.

## Pinned DXSpider Spot Interoperability

The peer reference tests use DXSpider revision
`3e9b3621d94dd45c68702e4a0f896aac33f2a91d`, selected with `DXSPIDER_ROOT`.
`DXSPIDER_PERL` selects an existing Perl runtime; both variables are required
for the externally configured tests. Optional `DXSPIDER_PERL_LIB` adds its
dependency search path. These harnesses are test tooling, not runtime peer
transports:

- `spot-dxspider-generate.pl` calls the pinned PC11, PC61 and PC26 generators
  with a controlled test clock in a separate process and temporary state.
  It retains the real `cldate` formatter; days 1-9 therefore have one leading
  ASCII space. Sender-generated cases cover days 1, 9, 10 and 31. PC26 emits
  no hop, so its native-input case establishes local admission and timestamp,
  while hop-bearing relay is tested separately.
- `spot-dxspider-interop.pl` sends production writer bytes through the pinned
  receiver and observes its own cache and disk storage. Receiver behavior such
  as trimming or rounding is separate from GoCluster's byte preservation.

The Go harness supplies `DXSPIDER_TEST_STATE`, `GOCLUSTER_ROOT` and the decimal
`DXSPIDER_TEST_AT` timestamp for each one-shot sender process. Optional
`DXSPIDER_TEST_COMMENT` and `DXSPIDER_TEST_IP` select test payloads; unchanged
defaults are `CQ TEST` and `203.0.113.7`. The Go default helper supplies those
values explicitly. The PC11/PC61 generators perform their own caret-to-tilde
replacement; PC26 receives literal comment tildes and emits no hop. Its stdout
is a
JSON object containing base64 PC11, PC61 and PC26 sentences; the actual modules
format those sentences. These test-only variables do not affect cluster runtime.

See [sender-date tests](../peer/spot_relay_date_test.go),
[sender-comment/native framing tests](../peer/spot_relay_framing_test.go),
[receiver tests](../peer/spot_relay_interop_test.go) and
[TSR-0039](../docs/troubleshooting/TSR-0039-peer-normalized-relay-and-telnet-iac.md)
for commands, actual results and claim boundaries. Standard suites skip
externally configured cases when the reference runtime is unavailable; those
skips do not establish interoperability. Literal comment preservation is checked
through native input, production writers and a second native reader; pinned
receiver storage is observed separately. Dotted IPv4 tails in legitimate IPv6
are accepted by GoCluster but rejected by the pinned receiver's narrower IP
predicate. Use a fresh fixture/key for each positive IP case because existing
dedupe identity excludes IP text.

## Local runtime profiling

After building `gocluster.exe` in the repository root, run:

```powershell
pwsh -NoProfile -File scripts/run-with-profiling.ps1
```

The launch window starts a separate visible profiling controller and can then
be closed. The controller owns the cluster launch and capture loop; keep its
window open while collecting profiles. Closing the controller stops profiling,
but the GoCluster console may remain running.

The controller log is `logs/profiling-run-<timestamp>.log`. It records startup,
capture success, and capture failures. Profiles and process samples are written
under `logs/` (`cpu-*.pprof`, `heap-*.pprof`, `allocs-*.pprof`, `block-*.pprof`,
`mutex-*.pprof`, `goroutine-*.txt`, `trace-*.out`, and `os-process-*.csv`). If
captures do not appear, check that the controller window is open, read its run
log, and verify that the configured local pprof port `localhost:6061` is
reachable. The runner uses the repository's `data/config` directory and
requires that port to be free before launch.

## Diagnostic startup wrapper

After building `gocluster.exe` in the repository root, run from that root:

```powershell
pwsh -NoProfile -File ./cmd/run-with-diag.ps1
```

The wrapper launches the normal cluster with its configured services and normal
configuration selection, including `DXC_CONFIG_PATH` when supplied. It sets
`DXC_PPROF_ADDR=localhost:6061`, the address read by the diagnostic HTTP startup
code. A startup request does not guarantee that the port can be bound.

The wrapper sets initial `GOGC=50`. A positive `go_runtime.gc_percent` loaded from
`runtime.yaml` overrides that value; zero retains it. The banner describes this
precedence rather than promising a final GC setting. The wrapper propagates the
executable's exit code and exits unsuccessfully when it cannot launch it.

The Windows regression fixture copies the wrapper and an owned test executable
to stable test paths. It checks inherited settings, the actual configuration
loader and GC consumer, native PowerShell exit propagation and child retirement.
It starts no cluster or diagnostic listener. See
[TSR-0076](../docs/troubleshooting/TSR-0076-diagnostic-wrapper-settings-and-status.md)
and checkpoint31 in the command-fix execution record for qualification and limits.

## Workflow Checkers

- `measure-codex-workflow-context.ps1` reports declared Codex instruction-path
  scenarios at immutable Git revisions using deterministic words, characters,
  and UTF-8 bytes. Results are informational context-footprint proxies, not
  adoption gates, model-token evidence, or quality proof.
- `test-measure-codex-workflow-context.ps1` exercises the measurement script in
  a disposable Git repository and proves dirty worktree bytes cannot alter a
  pinned candidate comparison.

- `check-workflow-contract.ps1` verifies mechanically representable Codex
  authority routes, positive and negative risk routing, retired Codex-only
  requirements, references, optional changed-path exclusions, and the
  repository's push-CI, Codex-contract-CI, nightly-race, conditional-check,
  workflow-permission, and Actionlint invariants. It explicitly disclaims
  conversational, hosted-run, and engineering proof.
- `test-workflow-contract.ps1` runs positive and named negative fixtures. Each
  negative case asserts its invariant-specific failure so an unrelated checker
  error cannot create a false green.
- `check-yaml-doc-rigor.ps1` checks first-party runtime YAML headers and
  comment-only YAML scope.
- `check-go-crawler-entry-comments.ps1` checks changed support-critical Go files
  for package/file entry comments. It is a mechanical review aid; source-aware
  review still decides whether comments explain useful intent and why.
- `update-code-maps.ps1` regenerates checked-in Markdown code maps from Go
  package metadata and ADR records.
- `check-code-maps.ps1` verifies checked-in Markdown code maps are fresh without
  modifying files. Use this in CI and release freshness gates.
- `check-troubleshooting-records.ps1` verifies troubleshooting-log rows and
  `docs/troubleshooting/TSR-*.md` records stay link-complete, status-aligned,
  ADR-linked, and readable through the required `RCA Summary` block.
- `check-support-agent.ps1` verifies the custom GPT support-agent deployment
  bundle, support-route contracts, bounded support search, routing docs, local
  Worker behavior, and optional deployed public Worker health without
  credentials.
- `evaluate-support-agent.ps1` runs the local support-agent eval harness against
  `docs/support-agent-eval-cases.json`, using the checked-in Worker and current
  workspace files to validate retrieval/source coverage and optionally score
  pasted or live-generated answers.
- `verify-agentic-tools.ps1` checks required repo workflow tools and required
  semantic/navigation helpers, then reports recommended or optional
  investigation helpers separately so missing optional tools do not block
  ordinary Go work. It also reports optional dependency-visualization helpers
  such as Graphviz `dot` and `goda`; summarize durable graph findings in
  `docs/code-maps/` when the custom GPT support agent should use them later.

## Call-correction study preparation

Call-correction study preparation reuses
`prepare-call-correction-v7-study.py`. Default version 1 freezes the original
sixteen-cell/68-capture grid. Explicit `--method-version 2` freezes four disabled
controls plus C/B on November 7/14: eight captures. Both require a clean
`call-correctionv2` checkout, exact native executable and frozen original streams,
and publish FREEZE last without executing predictions. `--selfcheck` exercises
both finite inventories. See the [replay contract](../docs/rbn_replay.md#selective-and-receiver-compatibility-development-v2).

## Header Standard

Every tracked first-party `.ps1` script should start with PowerShell
comment-based help before executable statements:

```powershell
<#
.SYNOPSIS
  One-line purpose.

.DESCRIPTION
  What the script does, when to use it, and what it changes.

.PARAMETER Name
  Parameter meaning and default.

.NOTES
  Prerequisites: required tools, auth, binaries, logs, or environment.
  Side effects: files created, processes started, releases published, or state changed.
  Safety: dirty-worktree behavior, secret handling, generated artifacts, or production cautions.
#>
```

Use the header as local context for operators, support agents, and developers.
The script body remains authoritative for actual behavior. Header-only updates
must not change parameters, commands, generated paths, process launch behavior,
release publishing behavior, profiling cadence, or local Codex skill state.
