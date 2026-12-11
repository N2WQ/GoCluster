# ADR-0407 — RBN Feed Activity in the Console

- Status: Accepted
- Date: 2026-12-10
- Decision origin: December 10 daily audit, approved Scope Ledger v2.

## Context

The previous console rule used socket connectivity. A banner could keep its
read deadline fresh while no spot reached the receive queue. See
[TSR-0155](../troubleshooting/TSR-0155-rbn-socket-green-without-spots.md).

## Decision

A green built-in RBN feed has successfully handed a valid spot to its per-feed
receive queue on the current connection at most two minutes ago. An open
socket without such a handoff is amber. An enabled disconnected feed is red.
The family summary is green if any enabled feed is green, amber if none is
green and a socket is open, red if all enabled feeds are disconnected, and
Disabled if neither feed is enabled. The Connected count measures sockets.

The RBN client samples connection identity, the current published handoff,
and its observation time together. The two-minute rule measures elapsed time
with the process's monotonic clock. Log timestamps use UTC. The supervisor
clears the handoff when installing a replacement. Only a successful enqueue
records a new handoff, and a sample taken while that receipt is being published
can still see the preceding handoff. Retry
ownership, timing, and triggers follow the existing socket lifecycle.

The console and sampled health monitor use the same activity rule.
The monitor records its first observation and changes at its existing cadence.
Built-in transition records use the existing ingest destination, with stable
source IDs and UTC sample and handoff times. They bypass the ordinary
duplicate table after admission. The records describe sampled feed activity.
Replay uses captured arrival times for gaps in the covered observation stream.

## Alternatives considered

- A decoded spot timestamp would report green while a full queue drops every
  report. A downstream counter would mix successful source handoff with later
  validation, filtering, or delivery and would lose connection identity.
- New log or capture formats would widen the deployment and support surface.
  The ingest destination already provides bounded asynchronous delivery and
  retention, with ordinary retry and failure deduplication.

## Relationships

- Supersedes the console liveness clauses of [ADR-0181](ADR-0181-rbn-startup-retry-and-console-liveness.md).
- Refines ingest event deduplication under [ADR-0093](ADR-0093-file-only-connection-and-gate-event-logs.md).
- [Operator guide](../OPERATOR_GUIDE.md#rbn-feed-activity)
