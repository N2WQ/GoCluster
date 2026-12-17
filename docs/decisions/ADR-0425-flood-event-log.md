# ADR-0425: Bounded flood event summaries

- Status: Accepted
- Date: 2026-12-16
- Decision Origin: Troubleshooting chat

## Context

The aggregate suppression counter cannot identify which reports were
affected. Enforcement keeps only threshold plus one timestamps per actor.
That history cannot measure the size of a larger burst.

## Decision

Capture charged arrivals and actual decisions in controller lock order.
Use a monotonic elapsed clock for diagnostic windows. Keep policy time and
the existing action precedence intact. A single reporting worker prepares
summaries for the shared asynchronous daily file writer. Use the configured
flood log interval, including quiet periods, and submit a final partial
interval before retiring the file workers.

Two batches of 4,096 arrivals retain up to four 64-byte actor fields each.
Each active rule retains at most 16,384 actor/source rows and 65,536 rolling
timestamps. The worker expires history and releases inactive rows at
interval close. Pressure can reduce detail and must be visible. These limits
bound retained inputs and records, excluding Go runtime overhead.

## Alternatives considered

Per-arrival file records amplify a flood. Fixed time buckets can miscount
the inclusive cutoff. A second file writer would duplicate rotation,
collision checks and shutdown handling.

## Consequences

### Benefits

The operator can distinguish simultaneous rule breaches from the one action
credited for each arrival. No disk operations occur during admission.

### Risks

Reported IPs and callsigns require restricted log access. Diagnostic
overload can leave lower bounds and unattributed totals. The bounded file
queue can lose records and shutdown delivery is best effort.

### Operational impact

The shipped configuration enables this file. Older configurations that omit
the block keep it disabled. Disable the block and restart to roll back logging
without changing flood protection.

## Links

- [TSR-0160](../troubleshooting/TSR-0160-flood-log.md)
- [Operator settings](../../data/config/README.md#flood-event-log)
- [Flood policy](ADR-0410-shipped-flood-suppression.md)
- [Real-file tests](../../internal/cluster/flood_event_log_test.go)
