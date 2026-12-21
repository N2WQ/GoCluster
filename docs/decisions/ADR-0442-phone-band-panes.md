# ADR-0442: Phone band panes and two-row header

- Status: Accepted
- Date: 2026-12-20
- Decision Origin: Design

## Context

On screens 760 CSS px wide and narrower, the console stacked the Openings
rail, the bandmap and the Spots list when a band was focused. Each rail was
capped at 220 px, so on a 375×812 phone the first spot started 708 px down,
below the fold. With All bands it started at 268 px. The header took three
rows (162 px), because search had its own row.

The UX review's Slice 3 proposed bottom tabs, a one-row header and one pane at
a time below 760 px. The owner chose these instead:

- **Band panes:** "Switch above list". A Spots / Bandmap / Openings switch sits
  under the band buttons and one pane shows at a time. The top view buttons
  stay; there is no bottom tab bar.
- **Header:** "Two rows". Search moves up beside the view buttons. Nothing is
  hidden and there is no More menu.
- **Continent card tap:** "Jump to Spots".
- **Remember the pane:** "Remember in browser", cleared by "Forget this
  browser's display settings".
- **Other ways in:** "Follow the control". Each control that opens a band shows
  the pane it names; band strip taps and the `[` `]` keys keep the saved pane.

ADR-0440 also recorded that the Heard-in chip showed no count at 1100 px and
narrower, because a later rule hid the short count.

## Decision

1. **One pane at a time.** At 760 px and narrower, with a band focused in
   Spots, a radio group named "Band pane" (Spots · Bandmap · Openings) sits
   under the band strip. The three panes share one box with the Spots list's
   height, `clamp(10rem, 43dvh, 28rem)` growing to fill; the 220 px caps no
   longer apply. The first spot starts at 270 px on a 375×812 phone.
2. **Hidden panes stay laid out.** Inactive panes take `visibility: hidden`
   at full size, absolutely positioned in the box, which clips them. They are
   not shown, focused or read, but keep their geometry. `display: none` was
   rejected: it broke three ADR-0437 behaviours (the first-row landing after
   a band change, the top row staying put as rows arrive, and crowded-band
   paging). With `visibility: hidden` all three match the always-visible
   map, and the list keeps its pause and scroll offset.
3. **The saved pane.** The display preference `phonePane` is `"spots"`,
   `"bandmap"` or `"openings"`; any other value means Spots. At 760 px and
   narrower:
   - the switch sets it;
   - a continent card tap that selects a continent sets Spots (a tap that
     clears the active continent stays on Openings);
   - an Openings-view grid cell sets Spots;
   - the Openings-view band button and Heard-in rows set Bandmap;
   - band strip taps and `[` `]` keep it.

   Above 760 px none of these touch it.
4. **Openings on phones.** The rail is always expanded and has no ‹ button.
   The saved `opCollapsed` and the collapse while a drawer is open apply only
   above 760 px and are not changed. When you are heard on the focused band,
   the Openings segment shows the ear and is named "Openings, heard on 20m".
   This supersedes ADR-0428's narrow collapsed-rail row, which can no longer
   appear.
5. **Pause cue.** The list publishes its own pause as `listPaused`, from its
   scroll-pause state, and clears it when it unmounts. While it is set the
   Spots segment shows a dot and is named "Spots, paused". `S.freezeId` is
   not used, because it outlives a rebuilt list.
6. **Focus.** A continent tap that changes the pane moves focus to the Spots
   segment in the same handler. An Openings-grid tap opens the band view, and
   the Spots segment takes focus once it is shown. When the screen narrows to
   760 px, focus that was in a pane that becomes hidden, or on an Openings
   collapse control that phones remove, moves to the checked segment. Edge
   moves focus to the page body at once, so the last focused element and its
   pane are recorded when focus arrives.
7. **Two-row header.** At 760 px and narrower, search follows the view buttons
   with a 150 px flex basis; the tool buttons and the chip take row 2. The
   header's side padding is 8 px and the chip's 6 px with a 4 px gap. Below
   349 px search stays on its own last row. Measured header heights, with the
   chip, before → after:

   | Width | 0 countries | 7 | 25 | 123 |
   |---|---|---|---|---|
   | 320 | 202 → 202 | 202 → 202 | 202 → 202 | 202 → 202 |
   | 340 | 202 → 162 | 202 → 202 | 202 → 202 | 202 → 202 |
   | 350 | 162 → 116 | 162 → 116 | 162 → 156 | 162 → 156 |
   | 360 | 162 → 116 | 162 → 116 | 162 → 116 | 162 → 156 |
   | 375 | 162 → 116 | 162 → 116 | 162 → 116 | 162 → 116 |

8. **Heard-in chip.** At 1100 px and narrower the short count shows, and the
   waiting chip shows "—". At zero the chip stays the ear alone (ADR-0440).
   This fixes the observation ADR-0440 recorded.

Above 760 px the layout is unchanged; desktop screenshots are pixel-identical.

## Alternatives considered

1. A bottom tab bar (UX review). It adds a second navigation row and moves the
   view buttons away from where wider screens keep them; the owner declined it.
2. Folding the rails to one row each above the list. The first spot would
   still sit below about 350 px and every rail would stay cramped.
3. A one-row header with a More menu. It hides tool buttons behind a menu; the
   owner declined it.
4. Always opening the saved pane, whatever control was used. A Heard-in row
   named "Open the 20m band map" would then open the list.

## Consequences

### Benefits

On a phone the list starts at 270 px instead of 708 px with a band focused,
and the header is two rows (116 px) at 350 px and wider for most counts. The
bandmap and the rail each get the full pane height instead of 220 px.

### Risks

- The bandmap no longer appears on a band tap until Bandmap is chosen once.
- Hidden panes keep rendering and updating, so phone CPU use does not drop.
- With 100 or more countries at 350–360 px, or 25 or more at 350 px, the
  header is three rows (156 px). At 320–340 px with the chip it stays at 202
  px. The extra row is the price of showing the count.
- The breakpoints are measured on today's controls; a change to the toolbar
  moves them. Tests pin 320, 360 and 375 px.
- Screens wider than 760 px keep two known defects: on touch screens a focused
  band grows to about 1,860 px tall, and at 768 px the list scrolls sideways.

### Operational Impact

None for operators. Phone users choose Bandmap or Openings with the switch
under the band buttons; the choice is remembered in the browser.

## Links

- [ADR-0428](ADR-0428-whospotsme-machine-record-and-console.md)
- [ADR-0437](ADR-0437-console-stretched-band-map.md)
- [ADR-0440](ADR-0440-quiet-console-machinery.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/responsive.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: phone-band-panes
title: Phones show one band pane at a time
audience: [console, website]
summary: On screens 760px wide and narrower, a focused band shows Spots, Bandmap or Openings one at a time; search moves up beside the view buttons; the Heard-in chip shows its count on narrow screens.
reason: The first spot started about 700px down a phone screen with a band focused.
operator_action: none
impact: On phones, choose Bandmap or Openings with the switch under the band buttons; the choice is remembered in this browser.
references: [ADR-0442, ADR-0428, ADR-0440]
```
