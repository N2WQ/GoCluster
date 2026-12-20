# ADR-0439: Console colour roles

- Status: Accepted
- Date: 2026-12-19
- Decision Origin: Design

## Context

The console used the same red for a Favorable path tile and for the `?`
(Unconfirmed) and `B` (Busted?) confidence badges, so red meant both "best"
and "fault". The path tiles used a blue-to-red diverging scale, where Closed
was the most saturated blue and looked as strong as Favorable. Every spot row
started with a band-coloured bar and a band-tinted hover, and every mode label
sat in a box. The result was a list where colour carried several unrelated
meanings at once. Windows high-contrast mode had no rules.

## Decision

- Path colours rise with openness in every theme. Favorable is the strongest
  warm tone, then Workable, Weak and Poor. Each level stands out from its
  background by at least 1.10 times more contrast than the level below it,
  and no rated path uses a red hue. Dark and high-contrast themes are ordered
  by contrast against their own background, so Favorable is pale orange on
  dark and dark orange with white text in high-contrast light.
- Closed is an outline only: no fill and a dashed edge in the `--soft`
  neutral. Not rated stays a lighter dotted outline. This applies to the path
  tile, Openings tags, the Openings legend and the 24-hour strip. The wide-gamut
  (P3) dark override no longer changes path colours.
- Red is reserved for faults. `B` keeps its red fill. `?` is a quiet outline:
  no fill, a dashed neutral edge and normal text. `V`, `P`, `S` and `C` are
  unchanged.
- Spot rows carry no band colour: no leading bar and one neutral hover in
  every band, in Spots, History and phone cards. Band colours stay on band
  buttons, filter band chips, the bandmap title dot and the spot-card header.
- Mode is plain text in the normal text colour, with no box, in the Mode
  column, phone cards and spot details. No mode keeps its em dash in `--soft`.
- In Windows high-contrast mode the path tile keeps its bars visible, with
  filled bars in the text colour and empty bars in the grey-text colour, so
  the level reads by bar count. Closed and `?` keep their dashed edges.

## Alternatives considered

1. Keep the blue-to-red scale and change only `?`. Red would still mean
   "best" on the path tile.
2. Give `?` its own colour instead of an outline. That adds another hue to a
   row that already carries path colour.
3. Keep the band bar and drop only the tinted hover. The bar repeats the band
   that the band strip, column and bandmap already show.

## Consequences

### Benefits

Each colour in the list carries one meaning: warmer and fuller means a more
open path, red means something failed, and the accent marks selection.
Closed no longer looks like a strong result.

### Risks

- Operators used to red meaning "best" will misread the tiles for a while.
- Light-mode Poor is nearly white; Poor and Closed differ mainly by solid
  versus dashed edge and one bar versus none.
- On standard-resolution screens Chromium draws the 1.5px Not rated edge at
  1px, so Closed and Not rated differ by dashed versus dotted and by colour,
  and also by width only on high-resolution screens.
- In Windows high-contrast mode, Openings tags, legend swatches and strip
  cells do not show the level by colour; their labels and tooltips name it.

### Operational impact

Console only. No server, configuration or protocol change.

## Links

- [Console tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [24-hour strip tests](../../cloudflare/gocluster-pilot/test/prop.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: console-colour-roles
title: One meaning per colour in the console
audience: [console]
summary: Path tiles now get warmer and fuller as a path opens, Closed is a dashed outline, ? is a quiet outline while B stays red, spot rows drop the band bar and mode shows as plain text.
reason: Red meant both the best path and a busted call, and band bars and mode boxes added colour with no new meaning.
operator_action: none
impact: Favorable is now orange instead of red, and Closed is no longer solid blue. Windows high-contrast mode keeps path levels readable.
references: [ADR-0439]
```
