# ADR-0438: Show the best Club Log rank on band buttons

- Status: Accepted
- Date: 2026-12-19
- Decision Origin: Design

## Context

Club Log Most Wanted symbols appear in Spots and on the bandmap, so a rare
station is visible only after you open the right band. The band strip above
Spots already counts matching reports per band in the last 15 minutes.

## Decision

- Each band button shows the symbol of the best-ranked report among the
  reports its count includes, for ranks up to 100, in the existing Top 10,
  Top 50 and Top 100 shapes and the chosen symbol set. The All button shows
  none.
- The rank comes from the same pass as the count, so it follows the same
  rules, draft preview, replay, buffer and 15-minute window. Equal ranks
  prefer the World list, then the newer report.
- The symbol never keeps or brings back a band hidden by **Only with
  spots**, unlike the heard-you ear.
- Screen readers hear the rank once as part of the button name, after the
  ear's label; the symbol itself is hidden from them. The button tooltip
  gives the rank, tier and list.

## Alternatives considered

1. Count every received report, including those the rules hide. The symbol
   could then point to a station the band does not list.
2. Show only Top 10 or Top 50 ranks. Quieter, but most rare stations would
   not be flagged.
3. Let a ranked band stay visible like the ear. That would show bands with
   no counted spots.

## Consequences

### Benefits

Rare stations are visible from the band strip at a glance, consistent with
the symbols elsewhere in the console.

### Risks

The button holds more content; it was checked at narrow widths, larger text,
tight buttons and high contrast.

### Operational impact

Console only. No server, configuration or protocol change. Ranks appear only
when the node sends Club Log ranks.

## Links

- Related: [ADR-0437](ADR-0437-console-stretched-band-map.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: band-badge-club-log
title: Club Log symbols on band buttons
audience: [console]
summary: Each band button now shows the Club Log symbol of the best-ranked station among the spots it counts, for ranks up to 100.
reason: Rare stations were only visible after opening the right band.
operator_action: none
impact: The symbol follows your Show/Hide rules and the 15-minute window and never keeps a hidden band on the strip.
references: [ADR-0438, ADR-0437]
```
