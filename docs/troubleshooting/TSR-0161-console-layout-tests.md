# TSR-0161 - Console layout tests targeting retired controls

Status: Monitoring
Date Opened: 2026-12-17
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Browser console
Trigger Source: Chat request
Led To ADR(s): ADR-0429
Tags: browser-console, responsive, band-map

## RCA Summary

- Seven responsive tests failed during release verification at 22a5cc0a.
- Root cause: Tests still expected an age label, plain Club Log text, a
  resizable frequency column and a fourth view link. The horizontal view
  remained reachable by URL after its toolbar link disappeared.
- The owner chose to retire the standalone view. The revised checks exercise
  actual controls and the vertical map through Spots.

## Triggering Request

On 2026-12-17 the owner requested a review of the layout failures after the
Who spots me release and selected retirement of the horizontal view.

## Hypotheses and Tests

- A new toolbar wrap or density regression in the release. The same seven
  cases failed at e141d9e2. Edge measured six 38 px controls on one line at
  nine desktop widths. Small rows measured 28 px and History retained its
  44 or 32 px density. These observations did not support the hypothesis.
- Stale expectations. The DX separator moved 24 px in a browser drag while
  kHz had no separator. The UTC timestamp and accessible Club Log symbol
  were present. The old URL displayed markers without a toolbar link.

## Decision Linkage

[ADR-0429](../decisions/ADR-0429-console-band-map-retirement.md) retires the
standalone view. [TSR-0154](TSR-0154-browser-band-map-selection-and-stale-markers.md)
describes the earlier selection problem.

## Verification and Monitoring

Run [responsive tests](../../cloudflare/gocluster-pilot/test/responsive.cjs)
and [filter tests](../../cloudflare/gocluster-pilot/test/filters.cjs) with the
[console procedure](../../cloudflare/gocluster-pilot/PRODUCTION.md).
Verify direct bookmarks and in-session navigation separately. Select a band
in Spots to inspect the map. Check the same station on either side of the
10 m split. Keep the contrast and density thresholds when controls change.

A failed navigation step can mask later failures. Once the horizontal step
was removed, the dark high-contrast Openings tag for HIGH measured 6.35:1
against a 7:1 test minimum, including with the 22a5cc0a assets. Track this
separately from map retirement.

On 2026-12-18 the HIGH fill in dark high-contrast mode changed from
`#b8222d` to `#9e1b24`. White text now measures 7.97:1. The four-theme
Edge check passed with the same text and shape thresholds. The HIGH rating
and the dark theme's light border stay unchanged.
