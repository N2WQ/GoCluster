# ADR-0410: Shipped flood suppression

- Status: Accepted
- Date: 2026-12-13
- Decision Origin: Design

## Context

Observation recorded excessive reporting while allowing the entire burst
into primary deduplication. The owner wants automatic containment and
recovery without manual holds or decisions about operator intent.

## Decision

Ship `suppress` for reporter, source node, reported spotter IP and DX target.
Use the [approved limits and tracking capacities](../../data/config/README.md#flood-configuration)
with separate source types, inclusive rolling minutes and the conservative
DX profile. Preserve the native reporter exemption, inactive profiles,
zero thresholds and the existing 300-second log interval.

## Alternatives considered

Observation alone leaves excess reports eligible. Reporter limits alone
miss aggregate bursts. The existing `drop` action would change reporting
and precedence without stopping additional reports.

## Consequences

### Benefits

Excess reports stop before primary deduplication and eligible peer relay.
Lower tracking caps reduce the number of keys each partition can retain.

### Risks

Duplicates, shared addresses and multi-band activity can suppress legitimate
reports. Suppressed arrivals continue to count. When a table fills, unseen
keys bypass that rule until space becomes available. These limits have no
production contest calibration or measured host capacity guarantee.

### Operational impact

Installing the shipped file and restarting activates enforcement. Private
policies remain operator-controlled. Verify delivery, suppression and overflow
after restart. Restoring the previous file and restarting reverses the policy
but cannot recover missed spots.

## Links

- Supersedes only the shipped settings in [ADR-0062](ADR-0062-shared-ingest-flood-control.md)
  and [ADR-0353](ADR-0353-native-reporter-quota-exemption.md).
- [Peer verdict](ADR-0354-peer-flood-verdict-and-retirement.md)
- [Policy tests](../../floodcontrol/shipped_policy_test.go)
- [Window cleanup](../troubleshooting/TSR-0120-flood-cleanup-live-history.md)
  and [configuration validation](../troubleshooting/TSR-0133-flood-configuration-contract.md)
