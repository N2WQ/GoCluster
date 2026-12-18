# ADR-0429: Retire the standalone console Band Map

- Status: Accepted
- Date: 2026-12-17
- Decision Origin: Troubleshooting chat

## Context

The toolbar offers Spots, History and Openings. Older bookmarks still
opened a separate horizontal map with a ten-minute window and a 4,000-report
limit. Layout tests tried to reach that view from a missing toolbar link.

## Decision

Retire the horizontal view in the production console. Operators select one
band in Spots to open the vertical map. Treat `#bandmap` like any unrecognized
view. A fresh console starts on Spots and a running one keeps its current view.

The vertical map continues to use the newest 30,000 reports across bands.
Reports must be less than 15 minutes old. Apply the selected range and
mode before choosing the newest qualifying report for each callsign. On
10 m, 28.700 MHz belongs to Lower. Upper starts above it and includes
29.700 MHz. The same call can have a qualifying report in each range.

## Alternatives considered

Retaining a URL-only view or restoring the toolbar link would keep two maps
with different selection and age rules. The owner chose a single map.

## Consequences

The console no longer chooses a band automatically for a separate plot.
Existing bookmarks need a manual band selection. The vertical map retains
Who spots me indicators. The Openings grid, filter meter, saved preferences,
wire protocol and separate Filter Lab demo are unchanged.

## Links

- Supersedes [ADR-0397](ADR-0397-browser-band-map-visible-stations.md).
- Supersedes only the horizontal map indicator in
  [ADR-0428](ADR-0428-whospotsme-machine-record-and-console.md).
- [TSR-0161](../troubleshooting/TSR-0161-console-layout-tests.md)
- [Console guide](../../cloudflare/gocluster-pilot/README.md#read-the-band-map)
- [Browser tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
