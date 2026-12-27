# ADR-0458: Filter preview window and arrival order

- Status: Accepted
- Date: 2026-12-27
- Decision Origin: Troubleshooting chat

## Context

The Rules meter estimates how many recent reports a filter would pass.
Reports can arrive out of timestamp order. A late report can expire
before reports already on screen.

## Decision

At each refresh, count only retained reports with a finite effective time
at or before the current instant and less than 15 minutes old. This matches
the band strip's time boundary in Live and Replay. Keep the existing Live
fallback to receipt time and [Replay receipt times](ADR-0452-generated-replay-and-pictures.md).

Choose the last 4,000 eligible arrivals and evaluate them in arrival order.
Show the limit only if another eligible report was omitted. The applied
count, draft count and rule cards use that same sample. Keep the
[warning for wider drafts](ADR-0440-quiet-console-machinery.md).

## Alternatives considered

Sorting by reported time would change which reports survive the limit.
Taking the last 4,000 arrivals before checking age would discard eligible
reports whenever a delayed report occupies a slot. An inclusive cutoff
would leave the meter and the band strip disagreeing at exactly 15 minutes.

## Consequences

### Benefits

An expired arrival cannot hide earlier reports still in the window.

### Risks

A refresh can inspect all 30,000 retained timestamps on an idle feed.
Rule evaluation remains limited to 4,000 reports. Draft edits can trigger
refreshes within the normal five-second interval.

### Operational impact

The change takes effect when the updated console is published and loaded.
No node configuration or restart is required.

## Links

- [Console guide](../../cloudflare/gocluster-pilot/README.md#toolbar-and-band-counts)
- [Regression tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [TSR-0171](../troubleshooting/TSR-0171-filter-preview-arrival-order.md)

## Release impact

```yaml
id: console-filter-preview-window
title: Delayed spots no longer hide recent filter matches
audience: [console]
summary: The Rules preview counts the latest 4,000 eligible arrivals and tells you when more qualify.
reason: One delayed spot could make recent matches disappear from the preview as soon as it expired.
operator_action: none
impact: Live and Replay exclude future spots and spots exactly 15 minutes old. The node still applies the same filters.
references: [ADR-0458, TSR-0171]
```
