# ADR-0421: Supervise the Windows cluster package by completed cases

- Status: Accepted
- Date: 2026-12-16
- Decision Origin: Troubleshooting chat

## Context

The Windows cluster package reached its ten-minute alarm while the active
test had run for one second. More cases and slower hosts can exhaust a
package budget during healthy execution. A hung test can also keep logging,
and a descendant can keep a pipe open after its parent exits.

## Decision

Apply the following policy only to the default unfiltered, untagged
`dxcluster/internal/cluster` package in the Windows root module, including
race builds. The [selection rules](../../scripts/README.md#windows-cluster-package-deadlines)
exclude explicit timeouts and opt-in campaigns. All other package timeout
rules remain in effect.

1. Run the saved binary once through marker-mode `go tool test2json`. Start
   a monotonic monitor at launch. Allow less than ten minutes to the first
   verified case pass and between passes. Only a new named PASS matched to a
   unique RUN in this package resets the gap. A skip, diagnostic, partial
   line or repeated event earns no time. Reaching a deadline is terminal.
2. Independently cap execution at twenty minutes and set the Go test alarm
   to twenty minutes. The earlier limit wins. Product deadlines, individual
   test budgets, compilation limits and external CI job limits still apply.
3. Reject malformed or incomplete streams, duplicate starts or results,
   failed tests and missing required passes. Require a named pass, completed
   cases, the Go harness package PASS frame, package pass, zero process exit,
   drained streams and no live job members. A converter can infer package
   success from a zero exit, so the harness frame is essential.
4. Launch the Go tool in a private kill-on-close Windows job at process
   creation, with only the intended standard handles inherited. Keep
   existing enclosing jobs and the diagnostic fixture's own containment.
   Refuse unsupported containment. Buffer bounded output until supervision
   ends so a slow console cannot hold up cancellation.
5. Under the exclusive runner lock, persist a launch marker before creation.
   Clear it only after verifying retirement. All three runner entry points
   refuse reuse of a nonempty lock, including preparation. An interrupted
   owner can release its file handle before its descendants finish exiting.
   Follow the [recovery procedure](../../scripts/README.md#recover-an-interrupted-windows-cluster-run)
   if the marker survives.

## Alternatives considered

1. A larger fixed timeout would move the same failure to a larger suite.
2. A heartbeat based on output would reward a stalled test printing logs.
3. An idle timer alone would allow an unbounded stream of distinct cases.
4. Repeating failed packages would hide the first failure and add work.

## Consequences

### Benefits

Completed work can carry the package past minute ten without restarting it,
splitting fixtures, reducing coverage or changing the stable executable paths.

### Risks

A single test without completed cases for ten minutes can still fail. The
runner trusts the checkout's Go toolchain and tests. Before the first
marked harness line, Go's converter can interpret ordinary text from package
initialization or TestMain as a test report. This monitor cannot authenticate
output from a hostile test binary. Observing all the
reported results cannot prove that an omitted subtest ever ran. Preserve
exact required identities and compare full inventories when changing tests.
The monitor also depends on the pinned Go event format and Windows job
support. Changes to either require the native controls to be exercised.

### Operational impact

Cluster output appears after supervision finishes. An unconfirmed shutdown
can block the checkout's Windows runners until verified recovery. No server
configuration, firewall policy, hosted workflow limit or Linux lane changes.

## Links

- Partially supersedes [ADR-0265](ADR-0265-stable-windows-test-executables.md)
  only for the Windows cluster package default described above.
- Preserves [required execution](ADR-0299-test-ownership-and-current-source-qualification.md),
  [native ownership](ADR-0314-ordinary-fixture-paths-and-native-test-ownership.md)
  and [real-main preparation](ADR-0346-stable-real-main-test-image.md).
- [Command fixture supervision](ADR-0419-command-fixture-progress.md) keeps
  its separate objective inventory and progress budget.
- [Runner](../../scripts/test-windows.ps1),
  [event validation](../../scripts/ClusterEvents.cs),
  [job ownership](../../scripts/ClusterJob.cs) and
  [runner fixtures](../../scripts/test-test-windows.ps1).
- [TSR-0135](../troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md)
  and [testing architecture](../runbooks/testing-architecture.md).
