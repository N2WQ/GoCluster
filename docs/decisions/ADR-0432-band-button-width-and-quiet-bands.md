# ADR-0432: Equal band-button widths and optional quiet-band hiding

- Status: Accepted
- Date: 2026-12-18
- Decision Origin: Design

## Context

In the browser console's Tight Spots header, each band button was as wide as
its own text, so the strip looked uneven. The **All** button showed its count
window as `15m`, which reads like the 15m band. Some operators want the strip
to show only bands that currently have spots. [ADR-0377](ADR-0377-browser-band-strip-filter-scope.md)
keeps quiet bands visible and rejected count-based hiding because it would hide
eligible bands during quiet periods.

## Decision

Amend ADR-0377 with an opt-in exception and two display rules:

- In the desktop Tight Spots header (wider than 760 px, fine pointer), band
  buttons share one width, the widest natural button width plus 1 px, with
  counts at the right edge. **All** keeps its own width. Equal widths apply
  only when every visible band button fits; otherwise the buttons keep their
  own widths. Leaving equal widths is immediate. Returning needs 24 px to
  spare: after a content change (counts, ears, the **All** rate) it must also
  hold for 30 s; after a strip resize, entering the Tight Spots header, the
  band-buttons setting, or a change of eligible bands it applies at once. Standard, touch and narrow
  layouts are unchanged.
- **All** no longer shows the count window. It shows `N min` only while the
  browser buffer covers less than 15 minutes.
- **Settings → Readability → Band buttons** offers **All bands** (default) and
  **Only with spots**. The latter removes bands with no matching reports in
  the counted window (normally 15 minutes), except the selected band and bands
  showing the heard-you ear.
  It shows every eligible band when counts are unavailable. If a focused band
  button is removed, focus moves to **All**. Openings, counts, tooltips and
  the `[`/`]` shortcut are unchanged.

## Alternatives considered

1. One fixed width sized for `160m 9999`: stable, but the strip overflows on
   ordinary desktop widths with 12 bands.
2. Always equal widths with sideways scrolling: the strip hides its scrollbar,
   so the right-hand bands would go off-screen unnoticed.
3. Equal widths on phones too: quiet 58 px buttons would grow to the busiest
   band's width and roughly double sideways scrolling.
4. Count-based hiding by default: rejected again for the ADR-0377 reason; the
   choice stays with the operator.

## Consequences

### Benefits
- An even Tight strip when it fits, with counts in a column.
- No `15m` confusion on **All**; the shorter-window warning remains.
- Operators can drop quiet bands without losing the selected band or the
  heard-you signal.

### Risks
- With equal widths on, every button resizes together when the widest content
  changes. With hiding on, buttons shift as bands go quiet or return.
- About 1 s of overflow is possible after a late web-font load, until the next
  refresh re-measures.

### Operational impact
- Browser assets only. No node, protocol, filter or Go change.

## Links
- Related tests: [Browser filter regressions](../../cloudflare/gocluster-pilot/test/filters.cjs), [responsive checks](../../cloudflare/gocluster-pilot/test/responsive.cjs)
- Related docs: [Browser console guide](../../cloudflare/gocluster-pilot/README.md#toolbar-and-band-counts)
- Related TSRs: none
- Supersedes / superseded by: amends [ADR-0377](ADR-0377-browser-band-strip-filter-scope.md); supersedes nothing
