# ADR-0449: Spot columns fit the list

- Status: Accepted
- Date: 2026-12-22
- Decision Origin: Design

## Context

The default Spots columns need 949 px (989 px with Where's new minimum). With
a band focused, the list gets 896 px in a 1440 px window, 634 px with the
details open too, and 286 px at 768 px, so it scrolled sideways. The
2026-12-13 console refresh had switched off hiding columns in Spots without a
recorded reason. History still hid them by a separate width per column, and
the public guide still said columns hide.

Three related defects:

- Below 900 px a leftover rule hid Comment's cells but not its heading, so
  later cells sat under the wrong headings.
- One column drag saved every resizable column's current width, and at larger
  text sizes the edge ran ahead of the pointer.
- On touch screens wider than 760 px, and in windows up to 680 px tall, the
  rails stretched a focused band's list to about 1,900 px. ADR-0442 recorded
  this and the sideways scroll at 768 px as known defects.

The owner chose, on 2026-12-22:

- **Hide order:** "Club Log first": Comment, Distance, Club Log, Via, Azimuth,
  Spotter, SNR, Time, Where, Conf, Mode, Path. DX and kHz always stay.
- **Widened columns:** "Shrink, then hide".
- **Spot details, 1181 to 1599 px:** "Beside the list". The UX review had
  proposed opening them over it.
- **Tablets:** "Leave the rails alone".

## Decision

1. **One fitting rule.** Above 760 px, Spots and History drop columns in the
   order above until the minimum widths fit the list's inner width, which
   leaves out the scrollbar. The columns return when there is room. If DX and
   kHz alone do not fit, the list scrolls sideways. At 760 px and narrower the
   stacked rows keep every chosen column.
2. **Where needs 180 px,** up from 140 px, where about half of "United States"
   showed beside the continent, grid and sun icon.
3. **Saved widths are a wish.** When they do not fit they shrink toward each
   column's minimum in the hide order, DX last. Fitting never rewrites them. A
   column saved narrower than its minimum keeps its saved width.
4. **Dragging** saves only the dragged column. The edge follows the pointer at
   every text size. If the set of columns changes during a drag, or the browser
   takes the pointer away, the drag is cancelled and nothing is saved.
5. **Expanded repeat groups.** While Spotter is not shown, each report's
   spotter appears in the DX cell without the "watch" and "you" tags; the
   group's row keeps them. The tags had pushed the spotter out of view. This
   includes phones and lists where the operator turned Spotter off.
6. **Rail height.** Above 760 px, on touch screens and in windows up to 680 px
   tall, the Openings rail and bandmap use `contain: size`, so the list sets
   the height and they scroll inside it.

## Alternatives considered

1. Keep scrolling sideways. The last columns are out of sight anyway, and the
   operator has to move the list to read a row.
2. Open details over the list below 1600 px. The columns would not change, but
   the panel would cover the newest rows; the owner declined it.
3. Fold or stack the rails on tablets to give the list more room. Declined by
   the owner; Openings can be folded by hand.
4. `height: 0; min-height: 100%` for the rails. It depends on browsers
   resolving a percentage height the same way.

## Consequences

### Benefits

At Normal text size nothing scrolls sideways at the widths tested from 768 to
1600 px, except by up to 14 px from 1181 to 1194 px with a band focused and
Filters open. A
focused band's list on a 768×1024 touch screen is 720 px tall, not 1,899.

### Risks

- A column the operator turns on may not appear. Only the Settings text says
  why.
- Opening details changes which columns show.
- At Extra large text with a band focused, many windows show few columns, and
  some still scroll sideways with a side panel open.
- Long callsigns in the DX column are cut when Spotter is hidden. The tooltip
  and details have the full call.
- On landscape phones wider than 760 px the focused band's panes are as short
  as the list, 168 px at 844×390. With Openings folded and a continent
  selected, the bottom of the strip's label and its marks are cut off.
- At 1024 px with all bands, Club Log fits only until the list needs a
  scrollbar.
- Widening a column can itself bring in a scrollbar. When the list is within
  about 10 px of a column's limit, that hides a column and cancels the drag.
- Keyboard focus on a repeat count is lost if a resize hides Spotter, because
  the count moves to the DX cell.
- The touch layout was tested in Edge only. Check a focused band on an iPad
  before deployment.

### Operational Impact

None for operators.

## Links

- [ADR-0439](ADR-0439-console-colour-roles.md)
- [ADR-0442](ADR-0442-phone-band-panes.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/responsive.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: fitted-spot-columns
title: Spot columns fit the list
audience: [console, website]
summary: Spots and History hide the columns that do not fit and bring them back when there is room; widened columns shrink first; a focused band keeps a normal-height list on touch screens.
reason: With a band focused, the spot list scrolled sideways in a 1440px window.
operator_action: none
impact: On narrower lists some columns are hidden, Comment first. DX and kHz always stay. Close a side panel or fold Openings to see more columns.
references: [ADR-0449, ADR-0442]
```
