# ADR-0419: Supervise checkout command fixtures by verified progress

- Status: Accepted
- Date: 2026-12-16
- Decision Origin: Troubleshooting chat

## Context

The Windows command fixture grew from ten to 138 objectives. Its first
race-instrumented servers expired during HOLD even though individual
commands were completing. The private Python suite allowed 120 or 240
seconds, the server waited 150 seconds for STOP and the Go process had
a 180-second test timeout. A driver blocked in a call can also retain
the exclusive Windows runner lock.

## Decision

The lock owner builds once and stages each serial profile. A short-lived
Python worker joins a Windows job and waits for parent authorization before
running the profile. Its two Go server generations share the profile root.
The parent witnesses actual process identity, exit and shutdown evidence
before allowing reuse. Each ordinary or race run still requires six
profiles and twelve retired servers.

Use 150 seconds as the maximum gap between verified milestones. The reviewed
worker owns application assertions. It reports finite, ordered table steps,
verified helper results, case outcomes and server lifecycle events. The
parent checks this bounded stream against its own inventory, process handles,
source and binary hashes, child evidence and final report. Output, partial
records, retries and repeated polls grant no time. A failure stays recorded
even when independent later checks succeed. Expiry is terminal.

Only this supervised checkout fixture loses its cumulative timers. Keep
the explicit STOP protocol, individual operation and product deadlines,
resource helper bounds, cleanup limits and the outer CI job limit.

## Alternatives considered

1. Increasing the fixed duration would repeat the failure as coverage grows.
2. Splitting profiles would add server startups and change shared state.
3. A live thread in a stalled worker could still emit heartbeats and leave
   the runner lock held.

## Consequences

### Benefits

A growing suite can keep making progress. A lost worker leaves a partial
record identifying which checks finished.

### Risks

A single operation that produces no verified milestone for 150 seconds
fails. Maintainers must keep progress checkpoints aligned with checked
work. Each profile adds one Python startup and a small amount of local
file I/O. The local worker and its oracles remain trusted.

### Operational impact

No deployed server or public client behavior changes. Controlled cancellation
must retire the job before continuing. Forced parent loss relies on Windows
kill-on-close for assigned members. It cannot guarantee ordering with OS lock
release or terminate an unassigned bootstrap. A bootstrap has no authorization
to run the fixture until assignment is verified.

## Links

- [Fixture supervisor](../../scripts/command_fixture_watch.py)
- [Regression controls](../../scripts/test_command_fixture_watch_test.py)
- [Testing architecture](../runbooks/testing-architecture.md#command-collection-and-fixture-isolation)
- [TSR-0135](../troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md)
- Supersession: none
