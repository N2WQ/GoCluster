# ADR-0397: Browser Band Map Visible Stations

- Status: Superseded
- Superseded by [ADR-0429](ADR-0429-console-band-map-retirement.md)
- Date: 2026-12-02
- Decision Origin: Troubleshooting chat

## Context

The browser Band Map could open a band with no drawable stations and could
leave a marker behind after a station moved or a report expired. The
operator needs a compact 10 m opening view and access up to 29.700 MHz.
See [TSR-0154](../troubleshooting/TSR-0154-browser-band-map-selection-and-stale-markers.md).

## Decision

Check each retained report's age against the inclusive window from ten
minutes ago through the browser's current time. Apply the map's working
filters and retain the newest passing report per exact DX callsign and
band by wire timestamp. Use browser arrival time when wire time is
unavailable and later arrival when timestamps are equal. A callsign
occupies one marker per band across modes. Re-evaluate age on redraw and
cache only individual filter decisions under the active filter context.

Apply the frequency window after choosing each station's report. With
**All** selected, rank supported bands by drawable station counts in their
opening windows. Break ties by each band's first eligible report in retained
arrival order. Use 20 m when every opening window is empty. A band selected
in the strip takes precedence.

10 m opens in **Lower** at 28.000–28.700 MHz, with 28.700 included.
Explicit 10 m selection offers **Upper** above 28.700 through 29.700 MHz.
Leaving 10 m or the map resets the range. Lower uses the existing
scale and Upper uses the same plot width over a 1 MHz span. All ranks
10 m using Lower. Strip eligibility follows
[ADR-0377](ADR-0377-browser-band-strip-filter-scope.md).

## Alternatives considered

- A full-band opening view would expose the entire band in one plot and
  compress markers in the existing 700 kHz opening span.
- A continuous scrollable plot could preserve frequency spacing throughout
  10 m with a wider canvas and rules for the opening scroll position.

## Consequences

The opening band reflects drawable stations. When the 10 m tab is
available, select it and choose Upper to reach upper-band reports. Rollout
follows the console release process and
[ADR-0390](ADR-0390-sixteen-go-filter-slots.md) for compatibility.

## Links

- [Console guide](../../cloudflare/gocluster-pilot/README.md#read-the-band-map)
- [Browser regressions](../../cloudflare/gocluster-pilot/test/filters.cjs)
