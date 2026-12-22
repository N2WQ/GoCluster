# ADR-0451: One type and corner scale and named console colours

- Status: Accepted
- Date: 2026-12-22
- Decision Origin: Design

## Context

The console stylesheet had 19 literal text sizes, some half a pixel apart, 11
corner radii larger than 3.5 px, and more than 60 colours written out where
they were used. Each new panel added its own.

## Decision

1. **Text** uses six sizes: 12, 13, 14, 16, 20 and 28 px (`--fs-xs` to
   `--fs-xxl`). Each old size moved up to the next step, so no text shrinks
   except the frequency and callsign in spot details, from 30 and 32 px to 28. Row data keeps `--data-size`,
   14 px. Phone inputs keep their 16 px minimum.
2. **Corners** use 4, 8 and 12 px (`--r-xs`, `--r-sm`, `--r`). Circles, pills,
   square corners and small marks of 3.5 px or less keep their shape.
3. **Colours** that do not change with the theme have names in one block at
   the top of the stylesheet, with the values they had. No rendered colour
   changes. Colours the script sets, such as bands, are not included.
4. **Guard.** `test/stylesheet.test.cjs` fails on a size, corner or colour
   written outside a custom property. It covers the usual CSS forms, not every
   exotic one. Apart from tokens it allows only 0, 50%, 999px, marks up
   to 3.5 px, `max(16px, 1em)`, `inherit`, `transparent`, `currentColor` and
   system colours.

## Alternatives considered

1. Rounding to the nearest step. Closer to the old look, but some small text
   would shrink.
2. Merging near-identical colours. It would change what operators see, and
   contrast would have to be checked again.
3. A written convention with no test. The old values show how that ends.

## Consequences

### Benefits

New panels choose from a short list, and a one-off value fails a fast test.

### Risks

- Small labels grow by half a pixel to two pixels, so long ones wrap sooner.
  Base text grows from 15 to 16 px and Activity's figures from 24 to 28 px.
- Names for fixed colours describe the colour or the place it is used, not a
  theme role. New theme-aware colours still belong in the theme blocks.

### Operational Impact

None for operators.

## Links

- [ADR-0439](ADR-0439-console-colour-roles.md)
- [ADR-0443](ADR-0443-path-colours-follow-voacap.md)
- [Stylesheet test](../../cloudflare/gocluster-pilot/test/stylesheet.test.cjs)

## Release impact

```yaml
id: console-style-scale
title: Console text and corners use one consistent scale
audience: [console]
summary: Console text uses six sizes and corners use three; small labels are slightly larger and colours are unchanged.
reason: Dozens of one-off sizes and corners made panels look slightly different from each other.
operator_action: none
impact: Small labels are up to two pixels larger, Activity figures four, and some long labels wrap sooner.
references: [ADR-0451]
```
