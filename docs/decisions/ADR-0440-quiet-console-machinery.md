# ADR-0440: Quiet console machinery and an honest filter preview

- Status: Accepted
- Supersedes [ADR-0428](ADR-0428-whospotsme-machine-record-and-console.md) D8 only at zero countries.
- Date: 2026-12-20
- Decision Origin: Design

## Context

The console showed internal machinery in places operators look. The folded
console bar repeated the latest console line, which was usually an automatic
request such as `WHOSPOTSME ID W-…` or `GET YAML CONFIG SCHEMA 7 ID …`. The
Filters header ended with the profile's revision code. The node's schema 7
readback carries no saved time, so there was no human time to show instead.

The filter preview meter counts only spots in the browser. On a live
connection those are spots the applied filters already let through, so a
draft that lets in more, such as adding Skimmers, showed "+0 vs applied".

ADR-0428 D8 set the Who-spots-me chip text "Heard in N countries · K bands".
At zero it read "Heard in 0 countries", one of the widest toolbar items, which
looks like a fault to anyone who is not transmitting.

The vertical bandmap drew a heat trace, a 15-px band beside the leader lines
showing spot density per 1–3 kHz. Since ADR-0437 the stretched scale already
gives busy stretches more height and more rows. The trace drew from the same
spots, saturated across a busy segment, shared the strip with the leader
lines, and faded from cyan to orange, which ADR-0439 now reserves for path
openness.

## Decision

- The folded console bar shows no latest line. The open log, quick buttons
  and command history are unchanged.
- The Filters header reads "Applied on {node} for {login}" and keeps
  "Revision {code}" in its hover text. The stale-draft warning says "the
  latest version". The Settings backup hint and the opt-in "What the console
  sends" view keep the revision because they describe raw YAML.
- In a live session, connected or dropped, when a changed, valid draft can let in spots the applied
  filters block, the meter hides its "vs applied" change, relabels the count
  as spots you already receive that would still reach you, and adds a note
  that those spots can't be counted until you apply. The check is sound in
  one direction: it never reports "only narrows" for a draft that can let in
  more. A draft can let in more when any of these hold:
  - the profile is not loaded, the active dialect is not GO, or an applied
    rule does not compile in the browser;
  - beacon, toxic or self is on in the draft and off in the applied set;
  - the applied set has a Show rule and the draft has none, or a draft Show
    rule is not covered by an applied Show rule;
  - an applied Hide rule is not covered by a draft Hide rule.

  Rules are compared in the browser's canonical form. One rule covers another
  when the text is equal, or when the canonical forms of both are made only of
  `=` conditions and plain predicates and every condition of the wider rule is
  implied by a condition of the narrower one on the same field with a subset
  of its values. Replay has no applied profile and keeps today's meter.
- At zero countries the chip shows the ear alone, in the grey used for "no
  reply", at every width. Its accessible name, tooltip and popover keep the
  words. This amends ADR-0428 D8 for zero only.
- The bandmap heat trace, its Heat button and the footer that held it are
  removed. The stretched scale, ticks, leader lines and overview strip are
  unchanged.

## Alternatives considered

1. Status text in the folded bar ("Live", "Reconnecting"). It repeats the
   All-band rate and the reconnect banner.
2. Only the operator's own commands in the folded bar. It needs every sent
   line tagged and still shows node notices out of context.
3. A note on every Live preview, without detection. "+0" would still mislead.
4. Exact text comparison of rules. Ordinary narrowing edits, such as removing
   a band from a Show rule or "Hide <country>" from a spot card, would show
   the note.
5. Keeping the heat trace off by default. It keeps the colour clash and code
   that would rarely be used.

## Consequences

### Benefits

Operators see their own state, not request identifiers. The preview no
longer claims a wider draft adds nothing. The toolbar is quieter for anyone
not being heard, and the bandmap leader strip carries one thing.

### Risks

- Node notices that are not refusals, including "Live profile has unsaved
  changes" and "GO is active but unsaved", appear only when the console is
  open.
- An equivalent rewrite of a group, alternative or expert rule may show the
  note. It never hides the main count.
- Per-rule counts on rule cards, the band strip, Openings and the dimmed
  Spots preview still count only received spots and undercount wider drafts.
- The docs-site Filters screenshot still shows the old header until the
  guide images are regenerated.
- At 1100px and below the chip already shows no count at any value, because
  a later rule hides the short count. Zero and non-zero chips there differ by
  ear colour only.

### Operational impact

Console only. No server, configuration or protocol change.

## Links

- [ADR-0428](ADR-0428-whospotsme-machine-record-and-console.md)
- [ADR-0437](ADR-0437-console-stretched-band-map.md)
- [ADR-0439](ADR-0439-console-colour-roles.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [Who spots me tests](../../cloudflare/gocluster-pilot/test/whospotsme.cjs)
- [Widen check unit test](../../cloudflare/gocluster-pilot/test/wording-and-groups.test.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: console-quiet-machinery
title: Quieter console status and an honest filter preview
audience: [console]
summary: The folded console bar no longer shows request IDs, the Filters header drops its revision code, the filter preview says when a draft can let in spots it cannot count, a zero "Heard in" chip shows just a grey ear, and the bandmap heat trace and its Heat button are gone.
reason: Request IDs and revision codes are internal, the preview showed "+0" for drafts that let in more, the zero chip looked like a fault, and the heat trace repeated the stretched bandmap in a colour that now means path openness.
operator_action: none
impact: Drafts that only narrow keep the "vs applied" change; wider drafts show a note until applied. The open console still lists every request and notice.
references: [ADR-0440, ADR-0428]
```
