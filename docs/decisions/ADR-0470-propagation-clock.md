# ADR-0470: Propagation clock on the spot card

- Status: Accepted
- Date: 2026-12-31
- Decision Origin: Design

## Context

The strip shows one band at a time. Operators want to compare openings
to the same station even on bands excluded from their spot feed. Existing
SHOW PROP already computes the outlook for every configured band.

## Decision

For a spot on a supported band, replace only the hourly strip with a
clock when the node advertises clock v1. Keep the current Path tile and
the rest of the spot card. Use the node's outlook bands, ordered from
longest wavelength inside to shortest outside. Include 60 m when configured.
Use the existing Path colours and distinguish unavailable hours from closed
paths. Select the spotted band and two-way view initially.

Use one paced JSON request with the ALL selector. The node resolves the
target once, normalizes the mode per band and uses one UTC reference time.
The three classifications use exactly the single-band rules. Each series
has 24 positions indexed by UTC hour. The window start and horizon remove
ambiguity across midnight. See the [wire guide](../../telnet/README.md#propagation-clock).

Keep one active request and only the newest pending selection. Within a
session and hello, reuse a complete answer for the same target, mode,
operating grid and receive noise across bands. Keep at most 64 entries.
Expire at the next half hour after request dispatch. Show an older snapshot
as such and mask elapsed hours. Do not poll. A changed profile or session
cannot supply a stale result to a later selection.

## Alternatives considered

- A request per ring would compete with other commands and could span
  several forecast windows.
- Reading the text grid would lose the directional information and depend
  on operator-configured glyphs.
- A shared server cache would add retention and invalidation responsibilities
  and risk interactions with live ratings.

## Consequences

### Benefits

Operators can inspect both directions and compare bands without changing
their filters or requesting another prediction.

### Risks

An uncached clock can ask for 240 hourly predictions. The existing server
command reader processes the bands sequentially. The clock response has a
1,466-byte upper bound including LF within the existing 4,096-byte limit.
A failed ring need not hide useful results on other bands.

### Operational impact

No configuration changes. Upgrade the server executable and console assets
to enable the clock. Either side can be rolled back independently. The
previous single-band protocol remains available. Expect more 160 m outlooks
in provider health counters. The browser uses the workstation clock for UTC.

## Links

- Supersedes the capable-node strip in [ADR-0427](ADR-0427-show-prop-grid-and-machine-record.md).
- [Colours](ADR-0443-path-colours-follow-voacap.md), [outlook bands](ADR-0465-sondaml-160m-outlook.md) and [live cache isolation](../troubleshooting/TSR-0153-sondaml-cache-interference.md).
- [Server tests](../../telnet/show_prop_clock_test.go), [delivery qualification](../../internal/cluster/prop_clock_qualification_test.go) and [browser tests](../../cloudflare/gocluster-pilot/test/prop.cjs).

## Release impact

```yaml
id: propagation-clock
title: Compare bands on the spot card
audience: [server, console, website]
summary: The propagation clock shows the next openings to a spotted station across all supported HF bands, even those hidden by your filters.
reason: The previous strip showed only the spotted band.
operator_action: optional
recommendation: Upgrade the node and console together to use the clock. No settings change is needed.
impact: One uncached selection can compute up to 240 hourly predictions. Older combinations retain the single-band strip when available.
references: [ADR-0470, ADR-0427, ADR-0443, ADR-0465]
```
