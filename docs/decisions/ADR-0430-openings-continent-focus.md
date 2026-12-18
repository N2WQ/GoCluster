# ADR-0430: Keep the Openings continent across band changes

- Status: Accepted
- Date: 2026-12-18
- Decision Origin: Troubleshooting chat

## Context

Operators comparing activity toward a continent lost their selection each
time they changed bands. The original grid cell also lost its link to the
list of stations it counted.

## Decision

Within Spots, changing bands with the strip or bracket keys keeps the
continent chosen in the Openings grid or on a single-band continent card.
This includes All and toggling off a selected band. On other bands and All,
show ordinary Spots for that continent. On return, derive the station list
again from the original grid cell or card using current reports and filters.
A card uses the map's current range and modes. A grid cell covers its band.

Explicitly clearing the continent ends the restriction. A subsequent manual
band choice stands on its own. The Spots toolbar action still resets an
active Openings selection to All and clears the continent. Leaving the view
also clears that selection. Keep the current search and operator rules.

## Alternatives considered

Clearing the continent on each band change would require selecting it again.
Opening a new cell on each band would replace ordinary Spots with a list
limited to the stations counted in that cell.

## Consequences

A band may have a positive count and no rows for the selected continent.
The continent label remains available to clear it. No new preferences,
retained reports or node commands are needed.

## Links

- [TSR-0147](../troubleshooting/TSR-0147-openings-cell-focus.md) records the navigation checks.
- [ADR-0377](ADR-0377-browser-band-strip-filter-scope.md) still governs band eligibility and counts.
- [Operator guide](../../cloudflare/gocluster-pilot/README.md#read-the-openings-grid)
- [Browser tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- Supersedes no prior ADR.
