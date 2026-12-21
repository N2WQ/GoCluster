# ADR-0443: Path colours follow VOACAP

- Status: Accepted
- Date: 2026-12-20
- Decision Origin: Design

## Context

ADR-0439 made path colours a warm ramp that gains ink as the path opens, and
ADR-0441 spread its Weak and Workable steps. The owner was not satisfied:
"they are inconsistent with how other tools visualize paths". They pointed to
VOACAP's reliability scale, which runs from white at 0% through pale cyan and
blues to green, yellow, amber, orange and red at 100%.

The four rated levels are signal-strength tiers relative to each mode
(`pathreliability` thresholds), not reliability percentages. So the console
can borrow VOACAP's colour order, but not its numbers.

The owner chose:

- **Closed:** "0% with dashes", which is the existing dashed outline.
- **Levels:** "Weak cannot be green. … pale blue, blue, green, orange", for
  Poor, Weak, Workable and Favorable.
- **High contrast:** the same colours.
- **The `C` corrected-call badge:** left blue.

## Decision

1. **Fills.** The shared path tokens `--path-{unlikely,low,medium,high}` and
   their `-ink` and `-edge` partners take these values (fill / text / edge).
   Every surface that reads them changes together: the Spots path tile, the
   Spot details tile, the filter PATH chips, the Openings tags and legend, the
   24-hour strip and the bandmap pills.

   | Theme | Poor | Weak | Workable | Favorable |
   |---|---|---|---|---|
   | Light | `#bdeeff` / `#0b2a40` / `#2d7aa6` | `#0099ff` / `#001a33` / `#0062a8` | `#22bb33` / `#001f08` / `#137a20` | `#ff7700` / `#1f0b00` / `#a84f00` |
   | Dark | `#2e6b7a` / `#e6f6ff` / `#8fd0e6` | `#0099ff` / `#001a33` / `#7cc4ff` | `#22bb33` / `#001f08` / `#7ee08a` | `#ff7700` / `#1f0b00` / `#ffb27a` |
   | High contrast light | `#bdeeff` / `#000000` / `#3c4555` | `#33adff` / `#000000` / `#000000` | `#22bb33` / `#000000` / `#000000` | `#ff7700` / `#000000` / `#000000` |
   | High contrast dark | `#1e5050` / `#ffffff` / `#aab4c6` | `#33adff` / `#000000` / `#ffffff` | `#22bb33` / `#000000` / `#ffffff` | `#ff7700` / `#000000` / `#ffffff` |

   Closed stays a dashed outline with no fill and Not rated stays dotted.
   Windows forced colours keep showing the level by bar count.
2. **Departures from VOACAP's exact shades.** Dark Poor is a muted pale blue
   (`#2e6b7a`), so the weakest level is not the brightest tag on a dark
   screen. High contrast lightens Weak to `#33adff` so black text reaches 7:1.
   High-contrast dark Poor is a dark teal (`#1e5050`), so white text reaches
   9.1:1 and it sits 24.3 CIEDE2000 from that theme's `C` badge blue.
3. **Rules.** The retired rule is ADR-0439's: each level had to show at least
   1.10 times more contrast against the card than the one below ("more ink
   means more open"). VOACAP tells levels apart by hue, not lightness; light
   Workable (2.55:1 against the card) is below Weak (3.00:1). These rules
   stay:
   - no rated path is red;
   - Closed is dashed and Not rated dotted;
   - shape contrast at least 3.0 on every row state, chip, tag and bandmap
     pill, and text at least 4.5:1 (7:1 in high contrast);
   - ADR-0441's three measured rules in light and dark (neighbours at least 20
     CIEDE2000 apart; from Weak up, chroma never falls and the hue angle never
     rises; at least 24.5 from the fault reds).

   One rule is new: in every theme each rated fill sits at least 15 CIEDE2000
   from that theme's `--conf-corrected-fill`, so the blue `C` badge and the
   blue levels cannot drift together.
4. **Measured.**

   | Measure | Light | Dark |
   |---|---|---|
   | Neighbouring levels, CIEDE2000 | 26.8, 59.1, 59.3 | 26.1, 59.1, 59.3 |
   | Tag text contrast | 11.9, 5.9, 6.9, 7.1 | 5.4, 5.9, 6.9, 7.1 |
   | Nearest fault red | 32.6 (Favorable) | 27.9 (Favorable) |
   | Nearest `C` badge blue (`#185aaf`) | 24.5 (Weak) | 17.8 (Poor) |
   | Fill contrast against the card | 1.25, 3.00, 2.55, 2.66 | 3.24, 6.48, 7.61, 7.30 |

   From Weak to Favorable, chroma rises (60, 84, 87) and the hue angle falls
   (273°, 139°, 57°). In high contrast, text is at least 8.5:1, neighbours are
   21.8 / 56.5 / 59.3 apart in light and at least 43 / 56.5 / 59.3 in dark, and
   the nearest `C` badge blue is 37.6 (light) and 24.3 (dark).

This supersedes ADR-0439's step rule and ADR-0441's colour table. Their other
decisions stand.

## Alternatives considered

1. The full VOACAP scale with a red Favorable, and a purple `B` badge to free
   red. Red would then mean both the best path and a fault until the badge
   changed, and the owner kept red for faults.
2. The ADR-0441 warm ramp. The owner found it inconsistent with other tools.
3. A green Weak, nearer VOACAP's 50%. The owner ruled it out: "Weak cannot be
   green".

## Consequences

### Benefits

Operators who read VOACAP or similar tools see the same colour order: cool
for poor, warm for favourable. Every level now has its own hue, and the
neighbours are far apart.

### Risks

- Workable green and Favorable orange have almost the same lightness (L* 67
  and 65). With simulated deuteranopia they are 7.0 CIEDE2000 apart and with
  protanopia 9.5; that is better than ADR-0441's light Workable and
  Favorable (3.8) but still close. The Spots path tile still shows the level by
  bar count; Openings tags rely on colour and the legend.
- In dark, Weak, Workable and Favorable have similar contrast against the card
  (6.5, 7.6, 7.3), so they differ by hue alone.
- Blue now means both the corrected-call badge and the two weakest levels. A
  test keeps them at least 15 CIEDE2000 apart in every theme; the closest pair
  is dark Poor at 17.8.
- Docs-site screenshots show the previous colours until they are regenerated.

### Operational Impact

None for operators. Console users see the new path colours everywhere,
including the high-contrast themes.

## Links

- [ADR-0439](ADR-0439-console-colour-roles.md)
- [ADR-0441](ADR-0441-path-rating-levels-distinct.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: path-colours-voacap
title: Path colours follow the VOACAP scale
audience: [console]
summary: Poor is pale blue, Weak blue, Workable green and Favorable orange, in the order of VOACAP's reliability scale; Closed stays a dashed outline.
reason: The previous colours did not match how other propagation tools show paths.
operator_action: none
impact: Path colours change everywhere they appear, including the high-contrast themes.
references: [ADR-0443, ADR-0439, ADR-0441]
supersedes: [path-rating-steps]
```
