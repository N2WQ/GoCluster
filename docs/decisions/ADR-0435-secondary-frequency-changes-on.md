# ADR-0435: Enable secondary frequency changes in the shipped configuration

- Status: Accepted
- Date: 2026-12-19
- Decision Origin: Design

## Context

Historical secondary suppression can hide a reported move until the window
expires. The owner chose earlier visibility in the shipped configuration,
accepting that users may see more repeats.

## Decision

Ship `dedup.secondary_frequency_changes.state` as `"on"` in `dedupe.yaml`.
This supersedes only the shipped state in [ADR-0334](ADR-0334-frequency-change-aware-secondary-dedupe.md).
Keep its four tolerances, limit of two ordinary changes per live entry,
report exceptions and available states. The setting remains required.

## Alternatives considered

- `"off"` preserves historical suppression and can hide a reported change.
- `"shadow"` compares both policies while delivering historical output. It
  retains both caches and does not show users the additional reports.

## Consequences

### Benefits

FAST, MED and SLOW can admit reported frequency changes sooner and distinguish
skimmer modes. Human reports still share one entry across modes.

### Risks

Inaccurate reports can cause repeats. Separate skimmer mode entries can raise
memory use. Report renewal can delay some forwards. The earlier
[validation](../qsy-dedupe-v6-validation.md) did not establish that 80% of
added spots are useful or assess the harm of lost forwards. This selection
makes no claim about production quality or resource use.

### Operational impact

Nodes using the shipped directory pick up the change at startup. Private
configurations keep their explicit state. MED affects archive and peer
admission. Any enabled lane can add spots to ring history. Live DEDUPE tags
include the decision's mode and frequency anchor. To roll back, set the
state to `"off"` and restart.

## Links

- [Operator settings](../../data/config/README.md#secondary-frequency-change-policy)
- [Shipped policy test](../../config/secondary_frequency_changes_test.go)
- [Startup and delivery tests](../../internal/cluster/secondary_frequency_delivery_test.go)

## Release impact

```yaml
id: secondary-frequency-changes-on
title: Earlier visibility of reported frequency changes
audience: [server, configuration]
summary: The shipped configuration lets users see reported frequency changes and changes in skimmer mode sooner.
reason: Duplicate suppression could hide a move until the current window expired.
operator_action: optional
recommendation: Private configurations keep their current setting. To adopt the shipped policy, set the state to "on" and restart. To restore historical suppression, set it to "off" and restart.
impact: Users may see more repeats. Memory use and the volume of spots in history, archives and peer feeds may increase.
configuration:
  - file: dedupe.yaml
    setting: dedup.secondary_frequency_changes.state
    change: changed from "off" to "on"
    shipped: "on"
    omitted: startup fails
    activation: restart
references: [ADR-0334, ADR-0435]
```
