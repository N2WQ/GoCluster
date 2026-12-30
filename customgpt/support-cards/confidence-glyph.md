# Support Card: Confidence Glyph Meaning

## Match

Use when a telnet user asks what `?`, `S`, `P`, `V`, `C`, or `B` means in a spot
line, or whether a confidence field is a probability.

## First Safe Check

Route to GoCluster confidence documentation and current command/help docs. Do
not infer meanings from other cluster software.

## Must Include

- Explain only the documented GoCluster confidence meaning.
- Live held output retains the strongest ordinary letter reached for an unchanged
  call, but DIAG CONF support remains current and can fall/be unavailable. Filters
  use the retained letter; fresh holding/accepted learning remain separate. C/B
  are correction outcomes. See [live contract](../../spot/README.md#live-stabilizer-output)
  and [TSR-0127](../../docs/troubleshooting/TSR-0127-stabilizer-live-output.md).
- If a corrected call has no grid, consult the same live contract and
  [counter guide](../../ui/README.md#stabilizer-matrix). An incomplete replacement
  lookup clears the old grid without CTY fallback. Find `Corrected output: no grid`
  on the console's Pipeline page and in headless stats. It
  counts ordinary output admissions once, including later queue refusal; it does
  not establish client receipt or the number of failed lookups.
- For `P`, say it is a confidence glyph, not an external-cluster field or a
  probability.
- If the user asks about current HELP output, retrieve `commands/README.md`.
- Resolver evidence percentages measure a candidate's distinct receiver support
  share. Weighted evidence keeps that basis: known zero or rounded zero displays
  `0%`; a weighted population with total zero is unavailable (`--%`). Raw receiver
  coverage applies only to deliberately unweighted evidence. Repeated neighborhood
  buckets do not add receivers; losing candidates still contribute dissent.
- Support shares are not calibrated probabilities. Current key/window evidence
  does not establish that receivers heard the same transmission episode.
- Invalid applicable configured reliability/model assets fail startup or offline
  evaluation with the responsible key/path. Nonfinite weights, negative model
  counts, invalid edges and overflowing totals are refused. Weight zero still
  requires a valid enabled model; disabled models ignore their path. Valid finite
  inputs retain existing clamps/ranking, without proving scientific validity.
- For excess `S` on CW or RTTY, check the reporting receiver's reliability
  and frequency correction. Lookup prefers exact entries, then tries the receiver
  without its terminal `-#`, keeping numeric IDs such as `-1`. Compare
  reliability drops and candidate evictions alongside DIAG CONF. See
  [TSR-0149](../../docs/troubleshooting/TSR-0149-receiver-reference-lookups.md).
- Each receiver/candidate membership owns its timestamped SNR. Newer reports
  supersede older metadata; conflicting equal-time values or presence become
  unknown until a newer report arrives. Reported zero is present. Ordinary
  optional confusion omits missing/out-of-domain contributions while retaining
  support; experimental receiver-compatibility B instead becomes unavailable
  when a positive observation's own SNR is unusable. No newest-present fallback.
- Percentages describe the emitted call. Base/CTY rejection in broadcast mode
  leaves `B` and the original's share; replacement-license rejection can retain
  its ordinary glyph. A glyph alone does not establish retry authority. No
  eligible support displays `--%` in DIAG CONF. Accepted `C` carries the
  replacement's ordinary share.
- Optional `call_correction.selective_rescue_enabled` ships false. Enabled C
  can add a frequency-backed current-supported CW rescue after ordinary failure;
  credible unrelated competition may decline it. Existing gates remain, and
  every stabilizer retry is ordinary-only. Its group support is not the public
  percentage. B is replay-only, with no live asset setting. See the
  [selective contract](../../spot/README.md#selective-current-signal-rescue).
- Two zero-weight receivers for A against one positive-weight receiver for B
  give A `0%`. If the two-report minimum rejects replacing A with B, A displays
  `P/0%`. Zero display does not grant family hiding authority; positive usable
  support remains required. All-zero weights add no waiting-decoder support;
  transition/prior behavior and independent historical recognition remain separate.
- Split protection survives neighborhood and temporal selection. The narrow
  guard uses the closest eligible frequency pair; conflicting equal-time
  frequency metadata causes conservative abstention until superseded or expired.
- Temporal release uses current eligible timestamped evidence; saved counts
  cannot authorize correction. Proposed, accepted identity changes and attempted
  handoffs are separate counts. A handoff attempt is not a client receipt.
- Known candidate/receiver-cap loss retains the entering call, blocks further
  correction/current-consensus promotion and withholds its percentage while
  lost evidence could still qualify. Independent static/history S recognition
  survives. In live CW, a bucket shares 256 memberships above each raw
  callsign's 64-receiver base, with a maximum of 256 per raw callsign and 1,280
  per bucket. RTTY and voice use the 64-receiver limit. Compare the receiver
  evictions in **Resolver Pressure** and the callsign's
  `reason=resolver_evidence_loss` event to separate cap loss from other holds.
  Loss is generation-scoped, can reactivate on window expansion, and
  loses authority after 10 process-idle minutes without owner-admitted evidence.
  A later evaluation preserves an already accepted identity; retired temporal
  proposals cannot override fresh evidence. Queue-full/whole-key/FT loss and
  cross-restart protection remain outside this repair.
- Stabilizer initial and retry evaluations honor current selected-neighborhood
  loss, including an absent exact bucket and temporal abstention. Retry derives
  fresh loss; recovery is not blocked by a saved flag. Existing delay-eligible
  glyphs, reason budgets and timeout actions still govern waiting/release.
- The dashboard's Call decisions pane reports corrected, rejected and retained
  evaluations, not unique deliveries or accepted-correction totals. Its named
  current identity gets the support share/basis; recognition is separate. Events
  precede delivery and do not claim its final glyph. Query-only expiry is not a
  published recovery, and logical idle denial can precede physical retirement.
  Peer spots retain original fields; archived identity/glyph do not gain a
  support percentage or new provenance. See
  [diagnostic units](../../docs/decisions/ADR-0293-correction-decision-diagnostics.md).
- A CW safeguard can keep the original callsign when it vetoes a rename.
  Only the exact rejected spelling loses its ability to hide that original,
  for the current Telnet offer. Each policy lane uses its own stored spelling,
  so another alias or rival can still hide it. A hold or retry needs a fresh
  frequency-separation, own-support or established-call veto. Burst/WPM applies on immediate
  evaluation only.
- Own support keeps an RBN CW original that at least 8 other skimmers report,
  or 3 report 150 Hz or more from the proposed replacement. It does not change
  the glyph rule for the call shown, checked in order: `?` when the resolver
  snapshot is missing or lost evidence; `P` when the resolver is split or
  uncertain with two or more reporters; otherwise `?` when the kept call has
  no support share (common for frequency-gap keeps) or at most one reporter,
  `P` below 51% and `V` at 51% or more. A kept call is often
  `P` or `?`, and with the stabilizer on it can wait up to 60 seconds before
  delivery; the recheck at release can still rename it. With a private
  `stabilizer_timeout_action: suppress`, a kept call that never gains recent
  support is dropped instead of delivered. Each kept call logs a
  `Call decision` line with `outcome=retained` and reason
  `cw_own_support_retained` or `cw_own_support_gap_retained`. Switch:
  `call_correction.cw_own_support_enabled` (shipped on; omitted means off;
  restart to apply). See [ADR-0447](../../docs/decisions/ADR-0447-cw-own-support-retention.md).
- Established call keeps an RBN CW original that at least 3 receivers had
  verified (`V`) on that band in the last 12 hours, unless the replacement is
  nearly the same call. It runs last and needs `custom_scp.enabled: true`. Glyph
  and delay work as for own support. Reason: `cw_established_call_retained`.
  Switch: `call_correction.cw_established_call_enabled` (shipped on; omitted
  means off; restart to apply). It is paired with the CW score file
  `spotter_reliability_cw_near_miss.txt`; change both together. System log
  totals start with `CW call decisions:`.
  See [ADR-0466](../../docs/decisions/ADR-0466-cw-established-call.md).
- `Telnet CW retention recovered offers` in the system log counts one accepted
  broadcast-queue offer per spot that gained at least one FAST, MED, or SLOW
  lane. It is cumulative for the process and logged at the stats cadence in
  both console modes. Subscriber receipt is downstream of that queue.
  See [ADR-0385](../../docs/decisions/ADR-0385-cw-retention-telnet-visibility.md).
- FT2/FT4/FT8 bursts end at the earlier quiet-gap/hard deadline. Equality and
  later arrivals start a new burst and cannot raise an expired burst's glyph.
  Existing recent-band/static S floors remain; FT glyphs have no resolver percentage.
- Custom SCP historical corroboration counts each receiver only when its own
  newest stored observation meets the applicable age-score requirement and is
  not future at the query's stored second. Geographic cells count only from
  those qualifying observations. A fresh receiver does not refresh older
  receiver/cell evidence.
- Resolver and stabilizer use separate age-score/cell requirements on one
  canonical history store. Receiver qualification applies the consumer minimum
  alongside the common minimum; plus1/edit-neighbor add their own rails. Partial
  eligible counts remain visible in Bayesian diagnostics. Stabilizer settings
  do not silently raise resolver or FT requirements. The custom S floor retains
  its dedicated thresholds.
- The custom S floor checks exact support first, then independently qualifies
  each relevant family member against all family requirements. Any complete
  member success suffices; counts/cells are never pooled. A higher-scoring failure
  cannot hide another success. Static recognition is separate, and output family
  suppression is unchanged by this historical lookup rule.
- Enabled historical receiver/cell gates must fit
  `call_correction.custom_scp.max_spotters_per_key`. Impossible consumed gates
  fail configuration/runtime/replay initialization; direct boolean queries
  return false rather than weakening the request. Disabled unused gates and the
  separate FT store do not inherit this cap. Partial count queries remain visible.
- Legacy history has 64 receivers per key; separate live FT history has 16.
  Startup rejects enabled requirements consumed by those actual owners, naming
  the setting, effective requirement and cap. FT's common floor minimum applies
  even with correction globally disabled. Future legacy/FT reports are refused
  before changing valid history; zero source time resolves to admission time.
  Queries use the inclusive window through query time at nanosecond precision.
  Replay legacy maintenance uses evaluation time, without a wall cleanup worker.
  These rules do not rewrite CustomSCP's separate timestamp/storage contract.
- Future learned static membership is retained but cannot
  supply recognition or the S floor before its stored second. Eligible static
  counts differ from retained cardinality; independent history can still qualify.
- Retained observations and currently qualifying historical support are different
  populations. Score/future filtering does not delete within-horizon history;
  existing horizon pruning and cleanup remain. Retained counts alone do not prove
  qualification. Historical/static recognition is also separate from current
  resolver consensus and is not a calibrated correctness probability. See
  [historical freshness](../../spot/README.md#historical-receiver-freshness).

- Learned call/FT history and WhoSpotsMe count eligible core-accepted observations
  once after holds resolve. Secondary thinning, family hiding and output queue
  pressure do not control that learning. Work pending, reheld, suppressed or
  discarded before acceptance does not learn; accepted shutdown releases can.
  Preserve CustomSCP V-only and
  the separate successful-lane rule for family display witnesses.

## Must Avoid

- Do not claim compatibility with DXSpider or other cluster software unless
  GoCluster docs explicitly say so.
- Do not invent numeric probability semantics.

## Sources

- `customgpt/troubleshooting-index.md`
- `README.md`
- `spot/README.md`
- `commands/README.md`
