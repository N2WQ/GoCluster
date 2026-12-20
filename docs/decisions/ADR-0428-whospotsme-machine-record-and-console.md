# ADR-0428: WHOSPOTSME machine record and web console display

- Status: Accepted
- [ADR-0429](ADR-0429-console-band-map-retirement.md) supersedes only the horizontal map indicator.
- [ADR-0440](ADR-0440-quiet-console-machinery.md) supersedes D8 only at zero countries: the chip shows the ear alone.
- Date: 2026-12-17
- Decision Origin: Design

## Context

`WHOSPOTSME [band]` shows which countries reported the operator's baseline call
in the node's rolling window ([ADR-0071](ADR-0071-whospotsme-rolling-country-summary.md),
[ADR-0079](ADR-0079-whospotsme-optional-band-compact-output.md)). The reply is
text. The web console could only run the command and show the text in its
console dock, because [ADR-0374](ADR-0374-session-json-output.md) rejects
parsing text replies.

The owner chose, with mockups, how the console shows this summary:

- D1: a toolbar chip with a per-band popover, and a "Heard me" block.
- D2: an ear on a DX call means that the DX station's DXCC entity reported the
  owner's call on the same band within the window.
- D3: one report is enough for an ear.
- D4: counts are reports, not distinct spotters.
- D5: the console refreshes every 60 seconds while the page is visible.
- D6: ears appear on live views only, never on History.
- D7: the Activity drawer's "Who hears" section and its WHOSPOTSME button are
  removed.
- D8: the chip reads "Heard in N countries · K bands".
- D9: rows from the owner's own country keep their ear.
- D10: the Heard me block sits in the single-band Openings rail, below the
  continent cards. The bandmap rail is unchanged.
- D11: the Heard me block has a Hide button that folds it to one row. The
  choice is a per-browser display preference for all bands.
- D12: the Openings section of the same rail gets the same Hide button.

## Decision

### Telnet

JSON sessions can send `WHOSPOTSME ID <id>`:

- The form applies when there are at least two arguments after the verb and
  the second-to-last is `ID`. Bare `WHOSPOTSME ID` stays on the text path.
- A malformed ID (not 1-32 letters, digits or hyphens) gives
  `["whospotsme",null,null,{"code":"bad_id",...}]`, checked first. Any argument
  before `ID` gives a `usage` error record. A session without a login call
  gives `no_call`; a node without the store gives `unavailable`. No error ends
  the session.
- A text session gets "ID form requires JSON output."
- The reply is one record, echoing the ID after command uppercasing:

```jsonl
["whospotsme","W-1",{"call":"N2WQ","window":600,"bands":[{"band":"20m","c":[[230,"EU",14],[291,"NA",18]]}],"labels":{"230":"DL","291":"K"}}]
```

- `window` is in seconds. `bands` lists only bands with data, in the node's
  band order. Each `c` entry is `[ADIF, spotter continent, reports]`, ordered
  by continent, then reports descending, label, ADIF. `labels` maps each ADIF to
  its CTY primary prefix, in ascending ADIF order.
- Bounds: ADIFs outside 1..999 are omitted; a label that is not 1-16 of
  `A-Z`, `0-9` or `/` becomes `ADIF<n>`, so no escaping is needed; reports are
  clamped to 9,999,999. The worst case is about 124 KB. A record above
  160 KiB becomes an `unavailable` error record.
- Delivery: a new raw control kind. The command reader puts the record in its
  one control-queue slot and waits until the writer has flushed it, as large
  JSON machine replies do. A client never holds more than one record. Command
  pacing applies.
- `hello` carries `"whospotsme":true` when the node has the store.
- The text renderer now reads the same summary. Its output is unchanged; text
  still shows at most five countries per continent.

### Web console

- With the flag, on a live JSON connection, the console asks on connect and
  then every 60 seconds. One request is in flight, one timer exists, and both
  belong to the current session. No requests are sent while the page is
  hidden; on return the console asks if the last request is a minute old. A
  failed poll keeps the last summary until it is two minutes old, then the
  chip shows "Heard in —" and ears disappear.
- Ears appear on live spot rows, both band maps, band-strip tiles and the live
  spot card, never on History rows or the owner's own call. Their tooltip and
  accessible name read "DL heard you 14 times on 20m in the last 10 minutes".
- The chip popover lists bands with data and opens a band's single-band view.
- The Heard me block shows continent pills, the top five countries of the
  selected continent with "+N" for the rest, and a drill-in that lists spotters
  only from spots this browser received, footed "k of n reports shown".
  Selection in the block never changes the rail's continent focus or the spot
  list.
- Hide and Show for the Heard me block and the Openings section are compact
  icon buttons named "Hide Heard me section" and so on. The choices are stored
  as `heardMeHidden` and `openingsRailHidden`, read only when exactly `true`,
  apply to every band, and are cleared by "Forget this browser's display
  settings". They are independent of each other and of the rail collapse. A
  hidden Openings section keeps any continent focus and shows its cue; its
  station count is the sum of every continent card, as if no focus were set.
  The collapsed rail shows an ear when the band has data.
- On screens 760 px wide and narrower, the collapsed Openings rail is now a
  horizontal 36 px row; before, its vertical label overflowed onto the band
  map.

## Alternatives considered

- Console parsing of the text reply: rejected by ADR-0374, and text shows only
  five countries per continent.
- A `GET` or schema 7 YAML resource: machine YAML errors are terminal input
  errors, and the configuration envelope does not fit.
- A pushed record on every change: unbounded traffic for one display.
- A Heard me strip above the bandmap: the owner keeps that space for the
  bandmap (D10).
- Text Hide and Show buttons: the folded rows did not fit the 176 px and
  204 px rails.

## Consequences

### Benefits

The operator sees where they are heard while operating, on the call, band and
rail they already watch, without typing a command.

### Risks

- The record and the `whospotsme` hello flag are new public protocol surface.
- Each open console uses one paced command per minute. Ears can lag by up to a
  minute and track the latest summary, so an older row shows current hearing.
- The ear is a country-level hint, not proof that this station heard you.
- A request waits behind a queued JSON history page, as YAML replies do.

### Operational impact

No configuration change. Older nodes send no flag, so the console shows no
chip, block or ears and sends no requests. Older consoles ignore the flag.

## Links

- [ADR-0071](ADR-0071-whospotsme-rolling-country-summary.md)
- [ADR-0079](ADR-0079-whospotsme-optional-band-compact-output.md)
- [ADR-0374](ADR-0374-session-json-output.md)
- [ADR-0427](ADR-0427-show-prop-grid-and-machine-record.md)
- [Shared summary](../../commands/who_spots_me_summary.go)
- [Telnet record](../../telnet/whospotsme.go)
- [Tests](../../telnet/whospotsme_test.go)
- [Shared golden record](../../telnet/testdata/whospotsme_record.golden.json)
- [Console tests](../../cloudflare/gocluster-pilot/test/whospotsme.cjs)
