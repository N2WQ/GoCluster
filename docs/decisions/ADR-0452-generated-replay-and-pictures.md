# ADR-0452: Generated Replay traffic and guide pictures

- Status: Accepted
- Date: 2026-12-22
- Decision Origin: Design

## Context

"Replay the pilot capture" played two spots. They were dated by their recording,
so band counts, Openings and the bandmap stayed empty. The guide's pictures
showed an older console, and some showed a real node name and real callsigns.

The owner chose "Generated traffic" on 2026-12-22: a script makes realistic
spots with made-up callsigns, is repeatable, publishes no real activity and
needs no login.

## Decision

1. **Generator.** `scripts/generate-replay.mjs` writes the capture from a fixed
   seed: 360 spots over 11 bands with CW, SSB, FT8 and RTTY, every path and
   confidence level, and a page of history. It plays in a little over two minutes.
2. **Callsigns** end in QRA to QUZ. Administrations do not normally issue those
   suffixes, because the letters are Q codes. Countries, zones and grids are
   real places; Club Log ranks and all activity are illustrative.
3. **Replay time.** While Replay plays, a spot's time is the moment it arrives
   in the browser. This happens where spots enter the console, so every view
   agrees. The recorded time stays in the
   spot's details, as raw nanoseconds in the Time tooltip. Live keeps reported
   times. Going from Replay to Live clears Replay's spots, including any still
   waiting to be shown.
   The banner says "generated spots" for the bundled capture and "recorded data"
   for a file someone loads.
4. **Pictures.** `scripts/guide-pictures.cjs` takes the 16 guide and 2 home page
   pictures from the shipped console with the same traffic and a simulated node.
   It uses a fresh browser profile and blocks the network.
5. **Test capture.** The earlier two-spot file is now `test/fixtures/session.jsonl`.

## Alternatives considered

1. Recording real traffic. More natural, but it publishes other operators'
   activity and needs a live login.
2. Rewriting dates in the file as it plays. The same result with more parsing.
3. Counting Replay spots in the band strip only. Openings and the bandmap would
   still be empty beside busy band buttons.

## Consequences

### Benefits

Someone without a callsign can see a working console, and the guide's pictures
can be retaken with one command.

### Risks

- A capture an operator loads from a file also plays with today's times.
- A made-up call could one day be issued.
- The pictures still have to be looked at after each retake.
- Older pictures that no page uses are still in the site's folder and can be
  opened by address.

### Operational Impact

None for operators.

## Links

- [ADR-0450](ADR-0450-spot-ages-history-band.md)
- [Replay test](../../cloudflare/gocluster-pilot/test/replay.cjs)
- [Console guide](../../cloudflare/gocluster-site/site/start/web-console/index.html)

## Release impact

```yaml
id: generated-replay-pictures
title: Replay shows a busy band and the guide has current pictures
audience: [console, website]
summary: Replay plays about two minutes of made-up spots that fill the band counts, Openings and bandmap; the guide and home page show the current console.
reason: Replay held two old spots, and the guide's pictures showed an earlier console.
operator_action: none
impact: Anyone can try the console without a callsign. Every station shown in Replay is made up.
references: [ADR-0452]
```
