---
title: "Support Card: Configuration Readbacks And Client YAML"
description: Independent GO/CC banks, client YAML and session-only native CC11 output.
---

## Match

Use for filter/settings inspection, dialect switching, YAML configuration,
revision conflicts, upload errors, upgrade notices, protected records and preset
partial results, native CC11 output and human comment report/search behavior. Retrieve with `getDoc` when source-map routing applies; this
card does not add an automatic Worker route.

## First Safe Check

Identify the active dialect, exact command/header and one redacted response.
Distinguish human edits, machine requests, preset operations and login notices.
Start with [Using CC](../../docs/cc-dialect.md),
[GO filters](../../telnet/README.md#filters) or the
[client protocol](../../telnet/README.md#client-yaml-configuration).
Local source behavior does not establish publication, deployment or validation.

## Must Include

- `HELP BANDS` lists six fixed meta groups. The processor expands a name into
  physical band identifiers; `spot` owns ranges. GO saves expanded ordinary BAND
  lists. CC derives exact shared coverage while retaining its legacy slot meanings
  and geography. Optional `dxbm.frequency_overrides` is part of complete readback,
  preset and YAML state; OFF clears it. No existing profile or preset is migrated
  or reset. Older strict readers may reject feature-bearing files, so rollback
  requires compatible backups. History `BAND WARC` uses the shared catalogue before
  counting and can find retained unknown-band 4m records without rewriting them.
  Retrieve [the contract](../../docs/domain-contract.md#fixed-meta-bands) and
  [CC guidance](../../docs/cc-dialect.md#fixed-meta-bands).

- GO and CC remember independent filters and delivery switches. Switching activates the saved bank. GRID,
  noise, dedupe, PATHSAMPLES, SOLAR and CWSPEED are shared. GO Boolean mutations require
  GO; CC uses native mode/source, geography and DXBM commands. Retrieve compiled
  HELP for exact aliases; do not translate arbitrary GO rules into CC.
- GO rules accept bare `MYCONT` with `DXCONT`/`DECONT` and bare `MYDXCC` with
  `DXDXCC`/`DEDXCC`, with `=` and `<>`. DX is the spotted station and DE is
  the spotter. The session's portable CTY login match supplies both values.
  `N2WQ/VE3` and `N2WQ/VE3-01` both use `NA` and ADIF `1` for Canada. CTY
  rule geography uses the radio callsign without its numeric session suffix.
  `SET GRID` and home-call license checks use separate inputs. Reconnect to
  pick up a CTY refresh. The same session values apply to live spots and
  filtered history. Readback, YAML,
  profiles, and presets retain the variable names, so the expression follows
  the login using it. Use the operands in GO numbered rules. Native CC,
  explicit history selectors, and `SHOW DXCC` use separate syntax.
- When a `MYCONT` or `MYDXCC` rule seems to drop spots, check the exact login
  callsign, active dialect, readback pause, and all PASS and REJECT slots.
  Check CTY availability at login and the relevant DX or DE metadata. Unknown
  values make ordinary comparisons false. In an `=` list, a known literal can
  still match. In a `<>` list, an unknown member prevents proving every value
  differs. `ALL` stays a wildcard, and `NOT` negates the comparison result. The
  syntax needs no profile reset. For rollback after saving these operands, use
  matching profile and preset-library backups. Retrieve
  [operating geography in GO rules](../../telnet/README.md#your-operating-geography-in-go-rules).
- `SET CWSPEED ON|OFF` controls available RBN CW speed on ordinary-text live and
  historical spots. New profiles start ON. Existing profiles keep their saved
  choice, with OFF for an omitted preference. Diagnostics hide speed. Comment matching
  retains the stored comment even when speed is hidden. The initial CW speed
  upgrade needs a fresh spot archive; it accumulates only new records afterward.
  The later display correction needs no reset, but cannot repair projections
  already stored by the earlier binary. Those records expire normally; an
  optional spot-archive reset deletes them and all other spot history.
- `SET/VE7CC` selects session-only CC11 live spots and DX history in GO or CC;
  `UNSET/VE7CC` restores ordinary text. Every connection starts in text, without
  changing saved banks or dialect. Native comments keep canonical stored text
  regardless of CWSPEED/DIAG, with output-only sanitization. The port needs no
  archive/profile reset. Retrieve [native output](../../telnet/README.md#ve7cc-native-spot-output)
  for acknowledgement ordering, refusal and stored-ADIF/WPXLOC limitations;
  full CC User/HRD interoperability remains unqualified.
- CC mode choices apply to HUMAN and SKIMMER. Source choices do not change modes
  or start feeds. Geography lists use OR within a category and AND across enabled
  categories; missing/invalid metadata fails PASS and survives REJECT. Global
  edits replace that category and clear its band exceptions, even if unchanged.
  Per-band geography uses GoCluster YAML; native CC User compatibility remains
  unverified. DXBM uses reported frequency and its fixed 15-band/37-slot table.
  Retrieve [CC commands](../../docs/cc-dialect.md#terminal-commands) for details.
- CC `SET/NOFILTER` restores current operator modes/sources and clears geography,
  band exceptions and DXBM while keeping six controls, GO and shared preferences.
  This differs from the one-time upgrade reset.
- GO `SHOW FILTER [RULE|FULL]` preserves exact expressions; CC `SHOW/FILTER`
  shows native selections/controls. `SHOW SETTINGS` separates configured,
  effective and session state. Human lines are at most 78 printable ASCII
  characters plus CRLF. Quoted display pieces are lossless display, not
  necessarily pasteable commands; concatenate decoded pieces without separators.
  Expression quotes instead double literal quotes.
- Human readbacks suppress spots through preparation, queueing and successful
  delivery, then for the reading interval. `RESUME` ends the pause; missed spots
  are not replayed. Machine GET and `SHOW HOLD` status/usage do not create pauses.
  Filter-edit acknowledgements are not strict barriers for already admitted
  spots. Native-format acknowledgements order the writer's output layout;
  queued, unsent spots may use the newly selected format. See
  [read pause](../../telnet/README.md#read-pause).
- With SELF enabled, live own-call spots can bypass personal criteria.
  History has an independent own-call exception and applies explicit query
  selectors. SELF does not mean reports the user submitted about others.

## Human Comment Reports

For an unexpected mode, check [SET DIAG MODE](../../docs/OPERATOR_GUIDE.md#reading-set-diag-mode)
before changing MODE rules. A blank near a digital dial can be intentional.
See [upstream RTTY and inherited modes](../../docs/troubleshooting/TSR-0159-mode-evidence.md).

For an unexpected SNR result or missing COMMENT search text, identify the input
source and obtain one complete source spot line. Retrieve
[human spot comments](../../spot/README.md#human-spot-comments) and
[TSR-0132](../../docs/troubleshooting/TSR-0132-human-comment-report-and-time-parsing.md).
New human comments retain meaningful times, `CWT`, split numbers and speed-like
text. Only adjacent signed FT8/FT4 shorthand within -30 through +30, permitted
by taxonomy, becomes a bare report. Explicit reports require whole adjacent
integers within -200..+200: `UP 2 -12 dB` reports -12 and keeps `UP 2`.
S9/59 readings, embedded `label=+31dB` and out-of-range values remain text.
See [ADR-0349](../../docs/decisions/ADR-0349-human-explicit-report-and-rejection-diagnostics.md).
SNR filtering and existing learning checks use the same accepted value.

Manual DX comments admit `+` only after both arguments; do not recommend
broadening the login or command alphabet. Human telnet spots require a valid
standalone final uppercase wire time. Missing/malformed times or fields after
the time reject the spot, with no fallback to an earlier comment clock. Use
[wire-time framing](../../rbn/README.md#human-telnet-wire-time) for the accepted
terminal-prose ambiguity and unchanged UTC-date/future-skew conversion.
Look for `unusable_wire_time` sample logs and the source's `wire_time` health
count. Samples are quoted, may be truncated, and are attempted at most once per
30 seconds per source after the initial sample. Counting is independent of log
delivery and queue-overflow drops. Reconnects keep the total; new clients/processes
reset it. A missing sample alone does not prove there were no rejections.

The shorthand range is a product guardrail, not a claim that a report came
from a decoder or describes a verified receive path. Do not recommend an
archive reset as a repair: old stripped text cannot be recovered, and new
behavior applies only to newly ingested rows. RBN cleanup and source
classification are unchanged.

## YAML Ownership And Limits

Use `GET YAML CONFIG SCHEMA 7` for a complete writable both-bank configuration
backup. Restore only its `configuration` in a new envelope/current revision;
status, associations, baselines, notices and the library are not writable CONFIG.
FILTER owns the tagged active bank; SETTINGS owns shared preferences/selection.
Complete PUT/VALIDATE CONFIG describes both banks. Ordinary PATCH cannot supply
an inactive bank or combine filter editing with dialect selection. Retrieve
[YAML shapes and presence rules](../../docs/cc-dialect.md#yaml-and-backups).

Schema-seven writes use `PUT|PATCH YAML <resource> SCHEMA 7`; validation uses
`VALIDATE YAML CONFIG SCHEMA 7`. Bodies require matching `schema_version: 7`;
PUT/PATCH require the current `if_revision`.
PATCH replaces supplied mode/source/rule lists; named controls update separately.
Global geography clears that category's overrides; band-only PATCH edits named
rows, and an empty bands map changes none. DXBM PATCH supplies complete state.

Schema 6 is limited compatibility, not a complete backup. FILTER and CONFIG need
GO active; CONFIG proposals must remain in GO. SETTINGS/CAPABILITIES remain
available in CC with compatibility guidance, and SETTINGS can switch banks.
Do not present inactive GO as CC state. Legacy GET requires `SCHEMA 6`; legacy
upload headers retain no schema suffix and bodies require `schema_version: 6`.

| Boundary | Limit |
| --- | --- |
| Native CC filter canonical state | 128 KiB |
| Complete CONFIG or tagged preset | 192 KiB |
| Schema-seven upload/final frame and native CC human filter output | 256 KiB |
| GO human readback and schema-six upload/final frame | 65,536 bytes |
| CC11 live record or complete DX-history reply including CRLF/status/footer | 65,536 bytes |
| Physical profile | 1 MiB |
| Shared preset library | 8 MiB and 20 names |

Complete encoding, metadata, both baselines and shared decode-work limits also
apply; maximal lists need not fit together. Input/output reservations can return
busy before preparation. Native DX history shares the existing 8 MiB process
output budget, 1 MiB per owner and one large owner per connection. Slow native
history can make configuration reads/preparation/saves return busy; retry rather
than assuming a schema error. Owners retire after flush/discard, not dequeue.
This accounting is not RSS, and live spots do not reserve history-response slots.
Ordinary human lines and machine headers retain their configured limit,
128 bytes by default. In GO Telnet a recognized rule header must fit that
limit and its expression can use up to 1,024 bytes. Use YAML for exact export
or longer native CC lists. Submit each replacement as a whole list.

Schema 6 FILTER/CONFIG require a representable GO bank: slots 10–15 or
CLUBLOG rules require schema 7. SETTINGS/CAPABILITIES remain available.

Uploads use standalone `---`/`...` markers and a 30-second absolute reception
deadline. Unknown/read-only fields, nulls, contradictions, duplicate keys,
aliases, merges and extra documents are refused. Unsafe/incomplete/oversized
framing and malformed upload headers close the connection so tails cannot become
commands. Fully received invalid documents return framed errors. One preference
revision covers both banks, controls, shared settings and selection. Refetch
after conflict or reconnect; login/notice metadata does not advance it or history.

## Persistence, Presets And Upgrade Notices

Preset LOAD reports server adjustments and stores the applied settings in the
profile and selected bank's baseline. If disabled SLOW falls back to FAST,
reconnect keeps FAST even after SLOW is re-enabled; the shared named snapshot
still contains SLOW. Unavailable PATHSAMPLES similarly uses the cluster default.
Empty GRID stays configured empty, with lookup-derived location only in runtime.
This explicit LOAD behavior differs from ordinary login/readback, which preserves
saved preferences and reports their effective fallback separately.

Generation seven stores both banks in one profile. First recognized pre-seven
login discards old filters, resets all six controls in both banks to defaults
and clears associations/baselines. It preserves configured dialect, unrelated
settings and login metadata under their restore contracts. The shared library
clears old presets, including v6, once; new v7 presets survive later SSID upgrades
and retries. Each eligible reset replacement needs admission and a verified
original `.pre-v7.bak`; different existing backups are protected. Do not compile
old rules or edit version markers to migrate.

Profile reset, library reset and notice acknowledgement complete independently.
Library reset/marker share one commit. When both replacements are eligible,
the library commits first.
There is no two-file transaction: library failure can leave presets unavailable
while an independently safe profile reset succeeds; profile failure never undoes
a completed library reset. Historical notices report completed work. Full writer
flush gives a transmission opportunity, not proof of reading. Failed
acknowledgement can repeat the notice, never the reset. See
[ADR-0330](../../docs/decisions/ADR-0330-native-cc-banks-and-generation-seven.md).

Machine writes and LOAD commit before live publication. Human late-save failures
retain both banks' active unsaved changes across switches, with warnings until a
complete save succeeds. Protected temporary sessions cannot overwrite refused
originals or SAVE/LOAD/apply machine writes. A timestamp/IP save warning after
successful restoration keeps restored preferences; it does not mean a reset.

SAVE stores the active bank/controls and shared preferences with a GO/CC tag.
LOAD restores that bank/shared preferences, announces a switch and keeps the
other bank. Each bank has an applied reference/baseline; shared edits can mark
either modified. Library overwrite/delete does not rewrite applied baselines.
SAVE may succeed in the library but fail its profile association; both previous
associations remain. Retrieve [presets](../../telnet/README.md#named-presets).

Stop writers before backup/repair/restore; one process owns a user directory.
Rollback needs matching binary, profiles and shared library. Preserve current
files first: restoring old backups loses later changes across affected SSIDs.
See [storage](../../data/config/README.md#user-configuration-storage).

## GO Boolean Rules

The [AR-Cluster quick start](../../README.md#coming-from-ar-cluster) explains
the unnumbered GO PASS. When rule 0 holds a REJECT, tell the user to include
`0` with the PASS expression only if they intend to replace that veto.
Direct them to `SHOW FILTER` if other rules still qualify or block spots.

GO `PASS RULE`/`REJECT RULE` slots 0–15 replace whole expressions. REJECT vetoes;
PASS rules are ORed, and no PASS means unrestricted apart from REJECTs. Edit or
remove an existing PASS, including default slot 0, to narrow selection. GO
`RESET FILTER [RULE <slot|ALL>]` clears rules without reinstalling defaults or
changing controls/settings. A source-less PASS admits matching HUMAN/SKIMMER;
explicit SOURCE guards use ordinary Boolean logic. See
[GO filters](../../telnet/README.md#filters) and `HELP RULE`.

Slots 10–15 require a node with expanded GO rules. If a legacy schema-six
FILTER or CONFIG request returns `schema7_required`, use schema seven for the
complete bank. A browser tab that was open before the update may need a reload.
An older binary can reject a profile or library that contains a higher slot,
including one kept only in an applied baseline.

Ordinary comparisons with unknown data, including `<>`, are false. Bare
`ALL` includes unknown data in list-based equality, and `BAND<>ALL` matches
nothing. DXCALL, DECALL and COMMENT treat ALL as literal text. NOT negates the
comparison result. Blank MODE is
known `UNKNOWN`, eventless spots use `EVENT=NONE`, the field is `CONF`, and PATH
classes match exactly. GO DXDXCC/DEDXCC requests accept positive ADIF integers
or exact canonical CTY labels. Saved/readback rules use numbers for specific
entities and retain the wildcard `ALL`. Keep callsign
patterns, entity comparisons, CTY history selectors and SHOW DXCC lookup distinct.
Retrieve [field semantics](../../docs/domain-contract.md#expressions-and-field-semantics)
and [DXCC distinctions](../../telnet/README.md#canonical-dxcc-prefixes).

## Club Log Rank Rules

Use [the Club Log guide](../../docs/clublog.md) for unknown ranks, world
fallback, and search restarts after a refresh. Start with `SHOW CLUBLOG`
when expected ranks are missing. For rank-bearing GO rules, use schema 7
for FILTER or CONFIG and reload a console that needs rank-editing support.
For a downgrade, use the guide's offline staging procedure.

## NEARBY

GO NEARBY is a zero-operand Boolean predicate; either endpoint can qualify in the
user's H3 cell. Missing required location is false, and NOT includes unknown
proximity. NEARBY does not suppress geography or choose dedupe. GRID/cells have
one client owner. Rule-only recovery waives only mapping availability for an
unchanged GRID with a supplied rules list and every other setting/control
unchanged. Syntax and other checks remain. Retrieve the
[NEARBY/recovery contract](../../docs/domain-contract.md#nearby-predicate-and-recovery)
for band resolution and effective path minimums. CC has no NEARBY category.

## US And Canadian State And Version Compatibility

GO DXSTATE/DESTATE and CC state categories use observed canonical metadata;
registered address does not prove operating location. Missing GO comparisons
are false; CC missing metadata fails PASS and survives REJECT. Archived empty
State is not hydrated from today's registry. Archive version 6 is separate from
configuration generation 7 and machine schemas. Retrieve
[State documentation](../../telnet/README.md#us-state-and-canadian-province-filters)
for FCC/ISED enrichment and refresh interruptions.

## MINSNR

This retained anchor routes former MINSNR questions to GO
[SNR expressions](../../telnet/README.md#minimum-snr), not saved threshold maps.
`REJECT RULE 9 SOURCE=SKIMMER AND MODE=CW,RTTY AND SNR<10` explicitly limits
rejection to those skimmer reports. Without SOURCE, present human reports also
participate. Zero/negative reports are known; missing comparisons are false,
including `<>`, and NOT negates that. Native CC has no MINSNR category.

## Literal Comment Rules

GO atoms such as `COMMENT="CQ ""DX"""` use an ASCII case-insensitive literal
substring, not regex/glob/word matching. Operands are 1-64 printable ASCII bytes
with a non-space byte. Preserve punctuation/spaces; expression quotes double
quotes and backslash is literal. Edit/clear the whole slot, not a COMMENT list.
Retrieve [comment rules](../../telnet/README.md#comment-filters-and-searches)
and [rule limits](../../telnet/README.md#filters).

SHOW DX/MYDX explicit COMMENT is independent query grammar in either dialect and
mandatory even for self-spots. Type `SHOW DX NEXT` on the same connection for
older archive spots; `RESUME` restarts live spots instead. VE7CC still displays
the coded NEXT form. Mode aliases can
collide with BAND/MODE/COMMENT keywords; retrieve
[archive history](../../commands/README.md#archive-history) and
[ADR-0273](../../docs/decisions/ADR-0273-history-comment-alias-boundary.md).
A scan-budget stop is incomplete search, not proof of no match.

## Must Avoid

- Do not show GO rules as CC state, call schema 6 a complete backup or translate
  unsupported commands into another bank's edits.
- Do not promise native CC User/per-band terminal compatibility or invent OWN,
  BOB, DX/NODX, TALK, announcement/weather geography or independent WX controls.
- Do not upload status, invent force-revision/size-limit settings, reset protected
  files as first aid or equate library success with association success.
- Do not repeat resets to clear notices or equate successful flush with reading.

## Sources

- [CC banks, commands, YAML and recovery](../../docs/cc-dialect.md)
- [Current storage/bank decision](../../docs/decisions/ADR-0330-native-cc-banks-and-generation-seven.md)
- [Human readbacks](../../telnet/README.md#human-configuration-readbacks)
- [Client YAML](../../telnet/README.md#client-yaml-configuration)
- [Named presets](../../telnet/README.md#named-presets)
- [Operator storage](../../data/config/README.md#user-configuration-storage)
- [Compiled HELP](../../commands/README.md#help-source-of-truth)
