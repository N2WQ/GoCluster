# ADR-0441: Path rating levels stay distinct

- Status: Accepted
- Date: 2026-12-20
- Decision Origin: Design

## Context

ADR-0439 made path colours a warm ramp that rises with openness: Poor,
Weak, Workable and Favorable, the same ramp on the Spots path tile, filter
PATH chips, Openings tags and legend, and the 24-hour strip. The owner found
the levels hard to tell apart.

Measured as CIEDE2000 colour difference between neighbouring levels, the
ADR-0439 light ramp was 26.2, 15.7 and 22.2, with Weak and Workable two
similar ambers. The dark ramp was 32.7, 29.3 and 17.6, with Workable and
Favorable two similar oranges.

The owner chose to keep Favorable as it was, to separate the levels from
each other rather than make tags stand out more from their card, and to leave
the high-contrast themes for now.

## Decision

- In the normal light and dark themes only Weak and Workable change:

  | Theme | Level | Fill | Text | Edge |
  |---|---|---|---|---|
  | Light | Weak | `#f5daa3` | `#3d2e00` | `#8f7414` |
  | Light | Workable | `#c2970a` | `#1f0b00` | `#7a5e00` |
  | Dark | Weak | `#393518` | `#f6e7ad` | `#b39a3c` |
  | Dark | Workable | `#936e10` | `#ffffff` | `#e3a94a` |

  Favorable, Poor, Closed, Not rated, the high-contrast themes and Windows
  forced colours are unchanged.
- The normal light and dark ramps keep three measured rules, in addition to
  ADR-0439's:
  - neighbouring rated levels differ by at least 20 CIEDE2000 (now light
    22.7, 20.4 and 24.7; dark 28.4, 26.5 and 26.4);
  - from Weak to Workable to Favorable, LCh chroma never falls and the hue
    angle never rises, which is how "warmer and fuller as the path opens" is
    measured;
  - no rated fill is closer than 24.5 CIEDE2000 to the fault reds
    `--conf-red-fill` and `--reject`. Favorable sits at 25.0 in light and
    25.3 in dark, as before.
- The thresholds are design choices. 20 sits just below what these values
  reach and above the old weakest pairs; 24.5 keeps Favorable as far from the
  fault reds as ADR-0439 left it.

This extends ADR-0439. Each of its decisions still holds: the ramp rises with
openness by at least 1.10 times per level, Favorable is the strongest warm
tone, no rated path is red, and Closed is a dashed outline.

## Alternatives considered

1. A darker rust Favorable on light. Neighbouring steps reach about 28 to 30,
   but light Favorable comes within 15.1 of the red `B` badge, the confusion
   ADR-0439 removed, and Favorable becomes less colourful than Workable.
2. Making tags stand out more from their card. Poor and Weak would need
   stronger fills, which ADR-0439 kept quiet on purpose, and the owner meant
   the levels, not the card.
3. Including the high-contrast themes, whose tight pairs are 17.3 (light Weak
   to Workable) and 17.0 (dark Workable to Favorable). They have stricter text
   rules and were left for separate tuning.
4. A traffic-light scale. Red is reserved for faults and green or teal
   already mean other things.

## Consequences

### Benefits

Each level reads as its own step in both normal themes, most clearly on dark.
Favorable looks as before, so the best level needs no relearning.

### Risks

- Light improves less than dark: the weakest light pair is 20.4. A white
  card, a near-white Poor and a Favorable kept clear of red leave little room.
- The spacing is spread more evenly, not added everywhere. Light Poor to Weak
  narrows from 26.2 to 22.7, dark Poor to Weak from 32.7 to 28.4 and dark
  Weak to Workable from 29.3 to 26.5.
- Dark Weak stands out less from its card, 1.57:1 against 1.86:1 before.
- Dark Workable text is 4.69:1, a thin margin over 4.5:1, and the lit and
  unlit bars of its path tile are 2.74:1 apart, which no test covers.
- Light Weak and Workable have almost the same hue and differ by lightness and
  colourfulness, which also holds for most colour-vision deficiencies.
- The high-contrast themes keep their tight pairs.

### Operational Impact

None for operators. Console users see a paler or darker Weak and a deeper
gold Workable.

## Links

- [ADR-0439](ADR-0439-console-colour-roles.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: path-rating-steps
title: Path rating levels are easier to tell apart
audience: [console]
summary: Weak and Workable path colours move further apart in the light and dark themes; Favorable and Poor are unchanged.
reason: The levels were too alike to tell apart at a glance.
operator_action: none
impact: Workable is a deeper gold, and Weak is paler on light and darker on dark.
references: [ADR-0441, ADR-0439]
```
