# ADR-0450: Spot ages and History band search

- Status: Accepted
- Date: 2026-12-22
- Decision Origin: Design

## Context

At about 420 spots a minute every row on screen shows the same UTC minute, so
the Time column says nothing. History ignored the band selected in the band
strip and listed every band.

The owner chose, on 2026-12-22:

- **Time column:** "Age, then UTC". Ages for the first 10 minutes, then the UTC
  time; a thin line at each new UTC minute; History keeps UTC.
- **History:** "Search that band". All searches every band, and the results say
  which band was searched.

## Decision

1. **Ages.** In Spots a time under 10 minutes old shows as whole seconds or
   minutes, rounded down and never negative. Older times show the clock time
   in the chosen time mode. The tooltip stays full UTC.
2. **Time base.** Each row keeps the time it already used: arrival in this
   browser for rows that can group, the report's own time for other rows and
   for the reports inside an open group.
3. **Tick.** Ages advance on the redraw the console already does once a
   second. No timer is added.
4. **Minute line.** A row whose arrival minute differs from the row above draws
   a 1 px line over the border between them. Arrival is the list's order, so
   lines never interleave. Row heights do not change.
5. **History band.** With a band selected, a search sends
   `SH DX [call] <count> BAND <band>`. The status line names the band of the
   results shown, even after a later search fails. The startup search and the spot details search stay
   all-band. Selecting a band button in History still opens Spots.

## Alternatives considered

1. UTC with seconds. Easier to match with a log, but the operator has to work
   out the age.
2. Ages from arrival on every row. A report delayed at its source would look
   new when grouping is off.
3. Lines from the report time. Late reports would scatter lines through the
   list.
4. Keeping band buttons inside History. It changes what they do elsewhere.

## Consequences

### Benefits

The column separates spots within a busy minute, and History answers "what was
on 40m" without a filter change.

### Risks

- A group's row can say `4s` and open to reports that say `3m`.
- Ages from report time follow this computer's clock. A fast clock shows spots
  as older than they are.
- A quiet list can have a line above almost every row.
- With grouping off, a line can sit away from where the printed minute changes.
- A node without band search answers in plain text, and History then keeps
  saying "Searching…" until the operator reconnects. GoCluster nodes have had
  it since 2026-10-08.

### Operational Impact

None for operators.

## Links

- [ADR-0449](ADR-0449-fitted-spot-columns.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/responsive.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: spot-ages-history-band
title: Spots show their age and History searches the selected band
audience: [console, website]
summary: Spots shows ages such as 38s for ten minutes, then UTC, with a thin line at each new minute; a History search covers only the band selected in the band strip.
reason: On a busy feed every row showed the same minute, and History ignored the selected band.
operator_action: none
impact: Hover over a time for full UTC. To search every band in History, select All first.
references: [ADR-0450]
```
