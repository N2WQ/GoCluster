# ADR-0437: Stretch busy stretches of the console bandmap

- Status: Accepted
- Date: 2026-12-19
- Decision Origin: Troubleshooting chat

## Context

The vertical bandmap in Spots used a linear frequency scale. Labels were
placed below the previous label whenever they would overlap. On a busy CW
segment every later label moved down, so RTTY and SSB stations were drawn
hundreds or thousands of pixels below their frequencies. With CW on, RTTY
appeared to be missing. RTTY rows also took two lines because the mode did
not fit beside a bearing. The segment bars, the legend, the Openings footer
and the routine Spots footer added little.

## Decision

- Stretch the scale where stations need room and shorten empty stretches.
  Each gap between neighbouring station frequencies gets the larger of the
  room its rows need and its linear height. Linear height is capped at 40 px
  times the zoom level. Rows always stay at their own frequencies. Tick
  spacing changes with the stretch, and a "≈" mark shows each shortened gap.
  Without stations the scale stays linear. Zoom keeps the center frequency.
- When rows arrive, leave or change height, the row at the top of the view
  stays put. If it leaves, the next row that was in view stays put. A view
  at the top stays at the top. Wheel glides keep their distance.
- Use flat 20 px rows (38 px for two lines) with a divider, or 24/46 px on
  touch screens and narrow windows, by the rule the Spots list uses for its
  small rows. Widen the rail so a four-letter mode such as RTTY fits on
  one line. Rows have no mode color.
- Add a 14 px whole-band overview beside the map. It shows station density
  on an even scale and a box for the visible range. Click, drag or use the
  keyboard to move through the band.
- Remove the bandmap segment bars, its legend and the Openings rail footer.
  Show the Spots footer only for an Openings cell or a rules preview.

## Alternatives considered

1. Keep the linear scale and push labels down. This was the cause of the bug.
2. Show leader lines to frequencies further away. Readers would still need
   to trace each label back to its frequency.
3. Fixed zoom presets. Busy and quiet segments need different scales at the
   same time.

## Consequences

### Benefits

Every station is drawn at its frequency whatever else is enabled. More
stations fit on screen, and the overview shows the whole band at once.

### Risks

Distances between frequencies are no longer uniform; the tick labels and
"≈" marks tell readers this. On a crowded band the layout is recomputed
when stations change. The browser still only draws rows near the view.

### Operational impact

This affects the console only. No server, configuration or protocol changes.

## Links

- Related: [ADR-0429](ADR-0429-console-band-map-retirement.md) retired the horizontal map and made this vertical map the band view.
- [Console bundle](../../cloudflare/gocluster-pilot/site/assets/) and [console tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md#read-the-band-map)

## Release impact

```yaml
id: console-stretched-band-map
title: Bandmap shows every station at its frequency
audience: [console]
summary: The bandmap now gives busy frequency stretches more room and shortens empty ones, so CW, RTTY and SSB stations all appear at their own frequencies.
reason: On busy bands later stations were pushed far below their frequencies, so RTTY looked missing while CW was on.
operator_action: none
impact: Bandmap rows are flatter and RTTY fits on one line. A whole-band overview strip lets you jump around the band. The segment colors, legend, Openings footer line and routine Spots footer are gone.
references: [ADR-0437, ADR-0429]
```
