# ADR-0427: SHOW PROP grid output and machine outlook record

- Status: Accepted
- Date: 2026-12-17
- Decision Origin: Design
- Spot-card strip superseded on clock-capable nodes by [ADR-0470](ADR-0470-propagation-clock.md).

## Context

`SHOW PROP` printed one line per hour per band, up to 9 x 24 lines. Each line
had `EFF`, `RX` and `TX` glyphs and a `REL` word. Lines whose class was below
`LOW` were hidden ([ADR-0187](ADR-0187-show-prop-open-row-display.md)). The
web console had no structured outlook. It could only show the reply as raw
text ([ADR-0374](ADR-0374-session-json-output.md) rejects parsing text).

The owner chose a band x hour grid for Telnet, with `.` for closed hours, and a
24-hour strip on the console spot card.

## Decision

Telnet `SHOW PROP` prints a grid:

- Two header lines: `PROP <user grid> -> <target grid>  <target> (<source>)`
  and `<mode>[  <band>]  noise <class>`. A line longer than 80 characters is cut
  to 77 plus `...`.
- A `UTC` row starting at the current hour, then one row per band. Each cell is
  the merged class glyph from `glyph_symbols`, with `.` for closed. A cell sits
  under its own record's hour; missing hours are blank.
- With one band, the rows are `Both`, `Hear` (you hear them, after your noise)
  and `Heard` (they hear you).
- Every hour is shown. In the all-band grid, a band without rows shows its
  status message on its row; a single-band request without rows prints only
  the status line. A band with rows that is still refreshing or failed adds its
  status line.
- A key line from the configured symbols; one band adds the `Hear`/`Heard` key.

JSON sessions can also send
`SHOW PROP <call|prefix|grid> <band> [mode] ID <id>`:

- The form applies only when the second-to-last word is `ID` and at least two
  arguments precede it. The ID is 1-32 letters, digits or hyphens and is echoed
  after normal command uppercasing.
- The reply is one `["prop","<id>",{...}]` record in FIFO order with other
  replies. It holds the target input, grid and source; the user grid and noise
  class used; band, mode and engine; the window start (Unix ns string); a status
  (`ready`, `busy`, `failed`, `unavailable` or `computing`); and up to 24
  `{h, eff, rx, tx}` entries, each `HIGH`, `MEDIUM`, `LOW`, `UNLIKELY` or
  `CLOSED`.
- Errors are `["prop","<id>",null,{"code":...,"message":...}]` with `no_grid`,
  `bad_target`, `bad_band`, `bad_mode` or `unavailable`; extra words after the
  band also give `bad_mode`. An invalid ID gives
  `["prop",null,null,{"code":"bad_id",...}]`. No error ends the session.
- A text session gets "ID form requires JSON output."
- `hello` carries `"prop":true` when the node has an outlook provider.

The console asks once per spot-card selection, keeps one request in flight,
and caches ready replies until the next :00 or :30 UTC weather update. A change
to the profile grid or noise empties the cache.

## Alternatives considered

- A new `GET` verb: every `GET` line is a machine YAML command with terminal
  input errors.
- A schema 7 YAML resource: the configuration envelope does not fit.
- Console parsing of the text grid: rejected by ADR-0374.
- One line per hour with hidden rows (previous contract): long and hides when
  a path closes.

## Consequences

### Benefits

A full day for every band fits on one 80-column screen. The console draws the
outlook without parsing text.

### Risks

- Scripts that read the old SHOW PROP text break.
- The ID form and the `prop` hello flag are new public protocol surface.
- Each spot-card selection can use one command-pacing token.
- The strip can lag a weather update by up to 30 minutes.
- Configuring `.` or a space for an open class makes the grid ambiguous.

### Operational impact

No configuration change. Older nodes send no flag, so the console shows no
strip. Older consoles ignore the flag.

## Links

- [ADR-0172](ADR-0172-show-prop-worker-refresh-and-glyph-columns.md) (glyph-column and `REL` clauses superseded)
- [ADR-0187](ADR-0187-show-prop-open-row-display.md) (superseded)
- [ADR-0374](ADR-0374-session-json-output.md)
- [ADR-0426](ADR-0426-show-prop-projected-space-weather.md)
- [Telnet SHOW PROP](../../telnet/show_prop.go)
- [Tests](../../telnet/show_prop_test.go)
- [Console tests](../../cloudflare/gocluster-pilot/test/prop.cjs)
