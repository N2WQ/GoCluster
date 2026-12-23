# ADR-0454: Active stations on the bandmap

- Status: Accepted
- Date: 2026-12-23
- Decision Origin: Design
- Superseded in part by: [ADR-0455](ADR-0455-bandmap-fade-replaces-bolts.md) for the bolt, the dark leader line and fading by report time.

## Context

The vertical bandmap plots every station reported in the last 15 minutes. It
did not say which of them are being spotted now. The owner asked to see the
stations "currently or in the past 60 sec calling CQ" and explained that "cq
means they are being spotted".

A node holds repeats from the same area for about 3, 6 or 8 minutes, and 8 is
the default. In recorded RBN CW, with the default hold simulated, a station
calling steadily had a report in the last 60 seconds 59% of the time in a
contest and 37% on an ordinary day. For 3 minutes it was 86% and 70%. The owner
chose "3 minutes, console only" and a lightning bolt as the mark.

## Decision

1. **Rule.** A plotted station is active until 3 minutes after its plotted
   report arrived in this browser. The plotted report is still the latest one by
   report time. Mode and number of spotters do not matter.
2. **Time base.** Age here counts from arrival. RBN and human reports carry only
   hours and minutes, so their time can be almost a minute old on arrival and
   would end a bolt that much early. ADR-0450 rejected arrival time for every
   Spots row because a report delayed at its source would look new. That is
   accepted here: a late bolt costs less than a missing one. Rows still fade by
   report time.
3. **Look.** An active row has a bolt in the text colour left of the call, a bold
   call and a dark leader line. Other calls have normal weight. Nothing moves
   or blinks.
4. **Button.** "18 of 43 active" replaces the station count in the header and
   shows only active stations while pressed. It stays on across bands and is off
   after leaving the band view. The frequency range shows only when it fits.
5. **Hover text** says when the last report arrived and keeps counting. Bandmap
   rows are keyed by call, so a new report keeps the row's focus and hover text.

No timer, request or stored setting is added.

## Alternatives considered

1. 60 seconds. Many stations that are still calling would look gone.
2. 60 seconds with a new message from the node. Even without any repeat hold a
   steady caller had a report in the last minute only 74% and 50% of the time.
3. A dot. The owner preferred the bolt after seeing both.

## Consequences

### Benefits

The operator can see at a glance, or filter to, the stations on the air now.

### Risks

- A bolt can stay up to 3 minutes after a station leaves, and a station still
  calling can lose it. Stations heard by fewer than 10 skimmers show it only
  about half the time.
- Only CW was measured.
- All bolts go out within 3 minutes when the feed stops or is paused.
- When minute and second stamps mix, a new report can lose to an earlier one and
  not renew the bolt.

### Operational Impact

None for operators.

## Links

- [ADR-0437](ADR-0437-console-stretched-band-map.md)
- [ADR-0450](ADR-0450-spot-ages-history-band.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: active-station-bolts
title: The bandmap marks stations spotted in the last 3 minutes
audience: [console, website]
summary: A lightning bolt and a bold call mark bandmap stations spotted in the last 3 minutes, and a button shows only those.
reason: The bandmap kept stations for 15 minutes without saying which were still being spotted.
operator_action: none
impact: The header reads, for example, 18 of 43 active in place of the station count. The frequency range is left out where it does not fit.
references: [ADR-0454]
```
