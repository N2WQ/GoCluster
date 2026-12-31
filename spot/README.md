# Spot Confidence And Correction

This directory owns the canonical spot record, fixed-width spot formatting, call-correction helpers, harmonics, frequency averaging, recent-support stores, and custom SCP persistence.

Beacon state can come from source metadata, such as an RBN spot class of
`BEACON` or `NCDXF B`, or from the DX/comment beacon heuristics. Blank comments
on beacon spots display as `BEACON` in telnet and newly archived rows while
leaving the original peer-forwarded comment unchanged. `NCDXF B` source-class
spots use `NCDXF BEACON` as that blank-comment display/archive fallback.

## Mode evidence

The output pipeline owns a bounded cache keyed by normalized DX and exact
10 Hz operating frequency. Only original explicit RBN and PSKReporter
observations on the ordinary output path can populate it. Neither human
input nor reading a result extends its lifetime.

For example, a blank spot at 14074.10 kHz can inherit a mode reported
for that DX at 14073.90 kHz, just 200 Hz away across a whole-kHz boundary.
A report at 14074.61 kHz is 510 Hz away and cannot qualify. If no report
qualifies, the shipped 14074 kHz digital dial keeps the mode blank.
Outside the configured dial guards, the regional classifier decides.

See [assignment and tie rules](../docs/domain-contract.md#mode-assignment),
[cache settings](../data/config/README.md#mode-inference) and
[diagnostics](../docs/OPERATOR_GUIDE.md#reading-set-diag-mode).

## Human Spot Comments

`ParseHumanSpotComment` shares mode and EVENT recognition with the
legacy parser, but preserves meaningful human text. Manual DX commands, peer
PC11/PC61/PC26 spots, DXSummit and human telnet feeds use this entry point.
RBN/skimmer parsing keeps the legacy entry points and cleanup behavior.

A report without `dB` is recognized only when the first selected mode is FT8
or FT4 and its taxonomy permits bare reports. The next source token must be an
integer with an ASCII `+` or `-` sign, in the inclusive range -30 through +30.
Configured mode aliases, such as `FT-8`, retain their normal meaning.

Explicit reports require a whole ASCII integer within -200 through +200,
with case-insensitive `dB` in that token or the immediately following token.
The first valid explicit report wins before shorthand, so `FT8 +31 dB` is
distinct from `FT8 +31`. `UP 2 -12 dB` reports -12 and keeps `UP 2`.
`S9 +10 dB`, `59+20dB`, `label=+31dB` and out-of-range values remain text.
Only the selected report's number and unit are removed; other readings and
orphan units remain. A fused report such as `1200Z-14dB` keeps `1200Z`.
See [ADR-0349](../docs/decisions/ADR-0349-human-explicit-report-and-rejection-diagnostics.md).

`CW UP 2`, `CW UP -2` and `FT8 CQing +2 in NC` do not acquire a report from
those numbers. Human times, fused time text, `CWT` and speed-like text remain
in source order, subject to existing whitespace and punctuation normalization.
`CWT` can still select CW metadata without disappearing from the comment.
Extracted mode and report fields are separate from the remaining comment.

Display, SNR filters and existing path-learning checks use the same accepted
report value. The shorthand limit is a conservative product rule, not proof of
decoder provenance, receive direction, calibration or model accuracy. Existing
mode, location, band and time learning requirements still apply.

The human comment parser does not supply a timestamp. Human telnet structural
parsing requires a terminal wire time; peer frames and DXSummit retain their
separate timestamp fields. See [human telnet framing](../rbn/README.md#human-telnet-wire-time).
Only newly ingested comments benefit; existing archive rows are not rewritten.
See [ADR-0348](../docs/decisions/ADR-0348-human-spot-comment-integrity.md).

## Confidence Paths

The runtime has two separate confidence paths.

### Resolver-capable modes

Resolver-capable modes are:

- `CW`
- `RTTY`
- `USB`
- `LSB`

The live mapping is shared through [`../internal/correctionflow/shared.go`](../internal/correctionflow/shared.go).

For resolver-capable modes:

- the emitted call gets a call-specific confidence percent
- weighted evidence keeps a weighted calculation basis, including known zero
- plain receiver coverage is used only for explicitly unweighted evidence
- `FormatConfidence` maps:
  - one reporter to `?`
  - multi-reporter confidence `<= 50%` to `P`
  - multi-reporter confidence `>= 51%` to `V`

Contested resolver states are intentionally conservative:

- `split` or `uncertain` become `?` for one-reporter cases
- `split` or `uncertain` become `P` for multi-reporter cases

Support counts distinct eligible receivers. Neighborhood selection admits
comparable winning buckets, then keeps every candidate's receiver evidence in
those buckets, including dissent that is ineligible as a replacement. Repeated
receivers count once in the total and once for each candidate they support.
Overlapping candidate shares can therefore sum to more than 100%. Weights
900 and 950 supporting A against weight 1000 supporting B give A a displayed
64% share, regardless of repeated buckets.

Correction voting unions equivalent slash permutations, such as `LZ/K1ABC`
and `K1ABC/LZ`, by canonical vote identity. Each receiver counts once in that
candidate and once in the overall population. The display remains an actually
observed spelling, selected by eligible distinct support, then recency, then
lexical order. Equivalent display changes alone are not corrections, temporal
switches or new hysteresis transitions. Removing one spelling preserves an
identity supported by another; removing its final spelling revokes that state.

`family_policy.slash_precedence_min_reports` is independent of the ordinary
report floor; its existing fallback is two. A qualifying slash identity can
exclude its bare counterpart from replacement eligibility, while bare support
and dissent remain in the denominator. Ordinary correction gates still apply.
All candidate members of an admitted settled population may nominate; this is
not a winners-only nomination rule. Canonical union retains the existing raw
owner caps rather than imposing a new 64-receiver cap on a merged identity.

The live CW resolver and the ordinary replay tools allow up to 256 receiver
memberships per raw callsign and share 256 memberships above the base of 64
across each exact frequency bucket. The live 16-candidate bucket can hold at
most 1,280 memberships. The same receiver can count toward the storage limit
for different raw callsigns, while confidence still uses the existing receiver
union. Age pruning and candidate deletion return shared capacity. At either
receiver limit, the resolver evicts the oldest report of the arriving candidate
with a callsign tie-break on the receiver and publishes loss under
[ADR-0292](../docs/decisions/ADR-0292-resolver-cap-loss-authority.md). RTTY and
voice retain the base limit. See the
[CW receiver budget decision](../docs/decisions/ADR-0384-cw-resolver-receiver-budget.md).

The percentage keeps the meaning of the supplied evidence:

| Evidence | Percentage |
| --- | --- |
| Positive weighted total; eligible call has zero weight | `0%` available |
| Positive call weight whose percentage floors to zero | `0%` available |
| Weighted population has total weight zero | Unavailable (`--%` in DIAG CONF) |
| Deliberately unweighted population | Distinct receiver coverage |
| Missing eligible call evidence or protected evidence loss | Unavailable |

For example, A has two receivers of weight zero and B has one of weight 1000.
A has `0%` weighted support. With a two-report correction minimum, B cannot
replace A, so A displays `P/0%` under the existing glyph rules. Independent
historical recognition keeps its separate meaning. An all-zero weighted
population adds no waiting-decoder support for any candidate; transitions and
priors retain their existing rules. A configured missing or invalid reliability file fails startup. Missing entries
in a loaded table use weight 1; they do not select raw coverage.
See [ADR-0298](../docs/decisions/ADR-0298-consistent-resolver-support-basis.md).

These percentages describe retained receiver support, not calibrated correctness
probabilities. Eligibility uses the existing key and recency window; it does not
prove that all reports belong to the original transmission episode. Resolver
receiver evidence is published immutably; temporal scoring retains compact
tallies. See [ADR-0280](../docs/decisions/ADR-0280-resolver-receiver-evidence-ownership.md).

The resolver owner prunes each surviving key once per sweep before empty-state
and evaluation checks. Due evaluation reuses that prepared state; standalone
evaluation still attaches its generation and prunes before scoring. Recency
cutoffs, scheduling, hysteresis and immutable publication are unchanged. This
removes a duplicate traversal; whole-cluster performance benefit remains to be
measured.

An exact split remains protected through neighborhood and temporal selection.
Eligible dissent from an uncertain exact bucket remains in nearby support.
Comparable unsettled neighbors can add evidence but cannot introduce nominees;
nominee eligibility from existing settled populations is unchanged. A pending
transition constrains replacement only while both endpoints retain eligible raw
receiver membership and are comparable to that replacement. This includes a
transition between two competitors of a third proposed call. Expiry removes the
constraint without advancing hysteresis; fresh eligible receivers can justify
recovery. Repeated receivers do not add distinct support.
Temporal release filters the latest immutable rows at its current clock, keeps
the inclusive recency cutoff and excludes future observations. Saved proposals
carry no support authority. Current settled evidence and ordinary correction
gates authorize a changed identity; confirmed history counts accepted changes.
Fresh evidence in a key/window does not prove the same RF transmission episode.
Partial-fresh projections also recompute optional confusion ordering from the
surviving receiver SNR rows. They can retain the old settled identity only while
it remains leading, or revoke its authority; a reader cannot settle a new winner
or advance hysteresis. Superseded older alias rows do not reappear at a backward
query clock. Compact temporal snapshots discard full receiver generations.
Ingestion remains asynchronous and nonblocking: a read does not wait for the
current receipt to be published, and these rules do not promise identical live
arrival and replay outputs.
The narrow ambiguity guard uses the closest eligible cross-candidate frequency
pair, with its other support, overlap and family conditions unchanged. Conflicting
equal-time frequency metadata causes abstention until superseded or expired.
The strict floating-point threshold has no tolerance: nominal boundary values
can differ slightly by band. See
[ADR-0021](../docs/decisions/ADR-0021-call-correction-ambiguity-guard-and-quality-rail.md).
Qualifying raw receiver-count ties remain protected despite unequal weights,
including for actual temporal proposals and tied competitors below the weighted
runner-up. Minimum support, frequency, overlap, distance and family exceptions
remain. Weights still rank candidates and calculate support elsewhere. This is
conservative operating policy, not proof that equal counts have equal evidence.
See [ADR-0302](../docs/decisions/ADR-0302-correction-evidence-admission-and-license-authority.md).

## Adaptive activity admission

Adaptive activity counts each eligible observation once after validation, flood
policy and successful primary dedup input admission. Duplicate rejection and
later output congestion do not undo activity; refusal before admission does not
count. Activity uses the eligible known mode at admission, excluding unknown
modes, beacons and local SELF. It counts when adaptation is enabled even if
correction is disabled. Later inference and correction retries do not refresh it.

Distinct receivers are tracked per band; group activity is the average across
configured bands. Live timestamps are sampled at admission after lock waiting
and due pruning. Replay uses original historical row time. The existing adaptive
mutex serializes success-only activity publication with queries. The channel send
is nonblocking, but admission can wait for that mutex. Observation-driven expiry
uses the configured window plus maintenance cadence without advancing state
hysteresis. `DXC_MAP_LOG_INTERVAL` reports retained band/reporter cardinality.

An already-ineligible replacement is rejected before identity, confidence,
metadata or mutation accounting changes. The original keeps its own support and
still faces ordinary final validation. A later authority change can reject an
accepted replacement at the final gate; accepted correction/temporal counts
remain, without claiming output delivery. No alternate candidate search occurs.

## Resolver evidence loss and diagnostics

Known candidate/receiver-cap loss blocks correction and current-consensus
promotion while discarded evidence could still be eligible. The entering call
has no support percentage; independent static/history recognition can still
provide S. Loss is checked before neighborhood comparability filters and is
retained through compact/rowless publications. A window change can deactivate
or reactivate it. A loss-affected key generation loses authority after 10 minutes
without an owner-admitted receipt, using process elapsed time rather than report
timestamps. Delayed sweeping cannot extend that authority. Temporal proposals
cannot reuse retired generations; fresh evidence can qualify independently.
An already accepted identity is retained during a later loss evaluation.
See [ADR-0292](../docs/decisions/ADR-0292-resolver-cap-loss-authority.md).

The dashboard's **Call decisions** pane and log fallback report evaluation
outcomes: corrected, rejected, or retained. The named current identity gets its
own support share and basis; unavailable loss evidence has no percentage.
Recognition is separate and can later provide S. Events precede delivery and do
not claim a final glyph or client receipt; suppression is explicit. Healthy
unchanged leaders stay quiet. Accepted correction totals and confirmed temporal
history count actual identity changes, not these evaluation events.

Resolver diagnostics count discarded observation incidences, owner publication
recoveries and physical idle retirements. Query-only expiry increments neither
recovery nor retirement. The protected-key gauge describes readable owner
publications, not query-age eligibility; logical idle denial can precede physical
cleanup. See [ADR-0293](../docs/decisions/ADR-0293-correction-decision-diagnostics.md)
for exact units.

### Numerical inputs and configured assets

Reliability files preserve finite clamping to 0..1 and existing unrelated
malformed-line skipping. NaN, infinity and numeric parsing overflow invalidate
the asset. A direct resolver also refuses a receiver whose selected weight is
nonfinite; an invalid present mode override cannot use the global fallback.

Confusion models require finite strictly ascending SNR edges, nonnegative
counts and representable int64 substitution-row/deletion/insertion totals.
Valid finite scores retain the existing add-one arithmetic and ranking. Large
representable counts can still lose integer precision when converted to float64.
These scores are ranking potentials, not full observation probabilities.

Live startup, `rbn_replay` and `callcorr_reveng_rebuilt` fail on invalid applicable
configured assets. Every nonblank reliability path is attempted, including when
global correction is disabled. The model's own enabled flag controls loading;
weight zero disables its ranking effect, but still requires a valid enabled
asset. A disabled model ignores its path. Existing YAML required/nonempty keys
remain in force. Errors name the responsible key and path; they no longer quietly
substitute unit weights or disable an enabled model. Active raw numerical floors
and model weights are checked before clamps, while unused model weights remain
unused. Borrowed reliability maps must remain immutable while a resolver uses
them. See [ADR-0290](../docs/decisions/ADR-0290-correction-numerical-asset-integrity.md).

Each receiver supplies its own timestamped SNR presence/value and reliability.
The newest timestamp supersedes its older metadata. At equal timestamps,
different numeric SNRs or present-versus-missing reports make SNR unknown until
a strictly newer report replaces the conflict. That newer report's own presence
still controls eligibility; there is no newest-present fallback or averaging.
The join is independent of receipt order for the same retained reports.

Only the eligible top cohort tied in both raw and weighted support supplies
confusion hypotheses and observations. Canonical self-matches contribute zero.
Missing/conflicted SNR, nonfinite or out-of-domain inputs, and zero receiver
weight omit only the optional model contribution; support and denominators
survive. Reported zero is present when it belongs to a configured `(lower,
upper]` bin. Pair alignment and integer SNR-bin reductions are reused within the
bounded evaluation, without a lifetime pair cache. See
[ADR-0360](../docs/decisions/ADR-0360-call-correction-v2-evidence-and-bounded-bonuses.md).

Harmonic filtering also requires a present report on both sides of its SNR
comparison. A missing report neither seeds a fundamental nor supplies a weaker
measurement; reported zero remains measured. Existing comparisons across
receivers and eligible modes are unchanged. Harmonic retention remains based on
its recency window without a hard total entry cap; this presence repair adds no
registry or extra admissions.

These checks establish input integrity. They do not establish training validity,
field accuracy or calibrated probabilities.

### Bounded historical bonuses

The Bayesian-style score is a capped heuristic over weighted support and recent
history, not a probability. Its report rail supplies at most one missing report;
it does not add another report after ordinary recent +1 fills that floor. Its
advantage rail independently considers a raw-support tie, including populations
that already meet the report floor. Both require usable stronger winner history,
the configured receiver minimum and candidate validation when requested.
Advantage also retains its weighted-delta, extra-confidence and distance-2
subject-validation requirements. Ambiguity, edit-neighbor, distance, frequency,
family, confidence, CTY and license guards remain active.

Optional `bayes_bonus.enabled_distances_by_mode` selects complete mode/distance
cells. Omission preserves legacy eligibility; an explicit empty map selects
none. See the [configuration contract](../data/config/README.md#call-correction-bayes-cells)
for empty mode lists, null rejection, merge behavior and structural capacity
checks. Enabling a cell or loading custom thresholds is not evidence that the
configuration improves accuracy. Constructed reachability tests and archive
qualification answer different questions.

### Selective current-signal rescue

Optional `call_correction.selective_rescue_enabled` ships false. Enabled C runs
only after an ordinary nonterminal CW decision and can propose a currently
supported lower-ranked call. It uses frequency-backed signal groups while
retaining unknown/spanning dissent. A credible unrelated competing identity
can decline the additional proposal. Configured distance three is bounded by
the global cap; ordinary numerical, history, licensing, pending and loss gates
remain. Frequency witnesses are conditional evidence, not proof of RF identity.

Ordinary mutation, suppression and replacement-validation rejection are terminal.
Immediate decisions and genuine held resolver fallback may assess fresh C.
Held Apply is limited to its existing guard-admitted identity and a saved fixed
lifecycle witness; equal generations still require fresh rows and clocks.
Temporal abstain/bypass, all Observe overflows and all stabilizer retries gain
no additional rescue. The explicit route/outcome governs this, never a glyph.

Accepted C reuses the existing classification/grid/cache and final-validation
owners. Public support is the ordinary snapshot's share for the emitted call,
or unavailable when absent. Group percentages and model scores never replace
that public population or promote C to V. CustomSCP's V-only learning and legacy
accepted CW/RTTY history remain distinct. Live CW admission remains source
agnostic; RBN archives do not establish performance on every live source.

The separate receiver-compatibility B comparison is replay-only and has no live
asset loader or policy setting. See [ADR-0361](../docs/decisions/ADR-0361-selective-current-signal-call-rescue.md)
and [configuration](../data/config/README.md#selective-cw-rescue).

### CW call-retention safeguards

Before an ordinary rename of an RBN skimmer CQ CW report, four safeguards can
keep the incoming call. They run in this order, and the first that qualifies
decides:

1. Frequency separation: the two calls sit on distinct frequencies.
2. Burst timing and WPM: the incoming call has its own burst and keying speed.
3. Own support: enough other skimmers currently report the incoming call.
4. Established call: at least 3 receivers had the incoming call verified (`V`)
   on that band in the last 12 hours, and the replacement is not nearly the
   same call. It reads CustomSCP history, so it needs `custom_scp.enabled`.

Each has its own `call_correction` switch. The supplied configuration enables
all four, and an omitted switch is off. The established-call switch goes with
the CW skimmer score file `spotter_reliability_cw_near_miss.txt`; change both
together. Own support and established call set no glyph, so a kept call follows
the normal confidence rules and can wait in the stabilizer.

See the [CW call-retention guide](../docs/cw-call-correction-branch.md) for the
exact rules, limits and rollback, and
[ADR-0466](../docs/decisions/ADR-0466-cw-established-call.md) for the newest
safeguard and its measurements.

### The `S` floor

`S` is not produced by `FormatConfidence`.

Instead, after the main confidence path runs, the runtime promotes `?` to `S` when:

- the call is in static support, or
- the call has recent on-band support

That floor only applies to confidence-capable modes and does not overwrite non-`?` results.

### Correction outcomes

Two glyphs represent correction outcomes rather than raw confidence:

- `C`: correction applied and validated
- `B`: correction attempted, but the candidate failed base-call or CTY validation, so the original call stayed on the spot

The percentage describes the call on that spot. Base/CTY rejection in broadcast
mode keeps `B` and the original's share; replacement-license rejection can keep
its ordinary glyph. Accepted `C` uses the new call's ordinary share. No eligible
support means the percentage is unavailable (`--%` in DIAG
CONF). Equal weights with one receiver for the retained call and two for the
rejected candidate give 33%; unequal weights use the retained call's weighted
share. The glyph records the outcome separately from that support percentage.

### Live stabilizer output

For an unchanged held call, terminal output keeps the strongest ordinary letter
reached during the hold: `? < S < P < V`. Its current receiver-support percentage
and availability are recomputed, so a retained `P` can accompany a lower number
or `--%`. This records a level reached during the hold, not a calibrated
probability or a guarantee of equally strong evidence at release. Confidence
filters consume the retained letter.

Correction, licensing, holding and accepted history learning use fresh evidence.
The retained letter is applied only after accepted learning; it cannot turn weak
history into V-only CustomSCP learning. `B` remains a rejected-correction outcome.
An accepted replacement has `C` and its own support percentage. The original
call's retained letter does not cross to the replacement.

Completed checks never reset. Each recheck retains the current reason-based
budget, so a low-P hold can extend to a longer unknown allowance when evidence
weakens. A hold that turns ambiguous continues only to the configured ambiguity
allowance; with the shipped one check it ends at that check
([ADR-0448](../docs/decisions/ADR-0448-stabilizer-ambiguous-single-check.md);
0 falls back to `stabilizer_max_checks`). A successful `C` correction ends the hold. Check counts
exclude queueing time and do not promise a wall-clock deadline.

After an accepted literal call correction, a completed lookup for the new call
selects location. A reported grid wins with up to six characters. A stored
CTY-derived grid does not win: recompute from the same CTY snapshot used for that
correction. Update provenance even when the grid text is equal. An incomplete,
failed or timed-out lookup clears the old grid without direct CTY fallback;
unusable CTY also clears it. When the call is unchanged, keep its nonempty grid;
normal empty-grid backfill remains. Clear/rebuild normalized grids, prefixes and both
geographic cell sizes together; DE facts remain intact.

Country/zones/license classification refresh independently. Corrected fanout
never writes the replacement's DX grid; lookup ownership handles persistence,
and recomputing output does not rewrite an older stored estimate. DE writeback
follows existing admission rules. A shortened reported copy is eligible for
ordinary writeback, including on terminal release after a second hold. A
successful write can shorten the saved locator and refresh its retention age.
Earlier path learning is not relocated or repeated. Delayed lookup uses the
existing cache-first asynchronous owner without waiting for
disk/worker replies; ordinary locks can still contend. A successful cache hit
counts as a completed lookup, without requiring a fresh disk read. Store/cache
provenance distinguishes reported from derived, not the individual input feed;
existing cache freshness limits and legacy stored provenance still apply.

Active lookup and report-write ownership now keeps cache selection, worker
replies and successful commits in one order. A late estimate cannot replace a
reported winner just because Clear, eviction or TTL removed its cached entry.
Conflicting pending reports can still yield unknown until authority is resolved;
queue overflow and failed/unavailable persistence remain best effort. See
[ADR-0345](../docs/decisions/ADR-0345-grid-active-work-authority.md).

A delayed cold-cache correction can therefore leave with no grid, as can an
immediate correction whose bounded lookup times out. Later backfill does not
change that immutable output. Missing DX location cannot match positive DX-grid
predicates and cannot supply a DX path prediction; it does not drop every spot
or prevent NEARBY from matching the DE endpoint. See the corrected-output counter
below in the [metrics guide](../ui/README.md#stabilizer-matrix).

The live age limit applies before core acceptance and again before final output
offers. Age equal to the limit is permitted; older work is discarded. Pre-core
expiry contributes no accepted learning or terminal transition. If expiry occurs
after acceptance during final preparation, once-only learning and the terminal
transition remain, but no ring/archive/telnet/peer offer or family witness occurs.
This boundary is pipeline admission, not eventual client receipt. Existing
disabled/zero/future timestamp handling remains at each original admission gate.

See [matrix and counters](../ui/README.md#stabilizer-matrix) and
[ADR-0341](../docs/decisions/ADR-0341-stabilizer-live-output.md) and its grid amendment
[ADR-0343](../docs/decisions/ADR-0343-corrected-grid-precedence.md). These changes
apply to live output; replay fidelity and RF accuracy qualification are separate.

### FT2, FT4, And FT8

FT modes use a separate corroboration stage in the main output pipeline.

The burst key is:

- normalized DX call
- exact FT mode
- canonical dial frequency

Burst timing is controlled by the `call_correction` FT knobs in the shipped config:

- `p_min_unique_spotters`
- `v_min_unique_spotters`
- per-mode quiet-gap seconds
- per-mode hard-cap seconds

In the shipped repo config these live under `call_correction` in [`../data/config/pipeline.yaml`](../data/config/pipeline.yaml):

- `call_correction.p_min_unique_spotters`
- `call_correction.v_min_unique_spotters`
- `call_correction.ft8_quiet_gap_seconds`
- `call_correction.ft8_hard_cap_seconds`
- `call_correction.ft4_quiet_gap_seconds`
- `call_correction.ft4_hard_cap_seconds`
- `call_correction.ft2_quiet_gap_seconds`
- `call_correction.ft2_hard_cap_seconds`

With the current shipped defaults:

- `P` = exactly 2 unique reporters
- `V` = 3 or more unique reporters
- FT8 = `6s` quiet gap, `12s` hard cap
- FT4 = `5s` quiet gap, `10s` hard cap
- FT2 = `3s` quiet gap, `6s` hard cap

The runtime can corroborate across PSKReporter and RBN-digital if the burst key matches and the spotter calls differ.

A burst expires at the earlier of the quiet-gap and hard deadline. A report
arriving exactly at expiry or later starts a new burst, even if timer draining
was delayed. It cannot promote spots in the expired burst. New singletons can
still receive the existing recent-band/static `S` floor. FT glyphs describe
distinct receiver corroboration; they do not carry a resolver percentage or
prove that receivers heard the same transmission episode.

## Config Boundary

The FT `p_min_unique_spotters`, `v_min_unique_spotters`, quiet-gap seconds, and
hard-cap seconds are explicit operator policy knobs. Resolver mutation gates,
distance models, Bayesian rails, family policy, stabilizer/temporal policy, and
custom SCP admission are algorithm calibration; change them only with
replay/validation and decision-memory handling.

### Special operator path

Local non-test `DX` self-spots are treated as operator-authoritative in the live runtime pipeline:

- they are forced to `V`
- they bypass resolver, temporal, and stabilizer delay in that runtime path

## Related Stores And Policy

- recent on-band support helps the `S` floor and some resolver gates
- custom SCP stores persistent support evidence
- custom SCP retention is bounded by `history_horizon_days`, `max_keys`, and `max_spotters_per_key`
- the legacy Custom SCP setting max_db_bytes is accepted for compatibility and has no effect on disk usage or cleanup
- custom SCP static membership has its separate `static_horizon_days` retention horizon
- custom SCP admission is intentionally `V`-only to avoid reinforcement loops from weaker classes

Eligible call/FT history and WhoSpotsMe learn once when core validation and
holds resolve to acceptance, before secondary thinning, family hiding or output
queue admission. Work pending, reheld, suppressed or discarded before acceptance
does not learn. An accepted correction teaches its final identity; rejected alternatives
teach the retained identity if accepted. Store-specific safeguards remain,
including CustomSCP V-only. Accepted transferred/forced shutdown releases can
learn once; there is no blanket no-learning-after-stop rule. Family display
history still records successful lane admission separately. See
[ADR-0297](../docs/decisions/ADR-0297-core-accepted-observation-learning.md).

### Historical receiver freshness

Legacy recent-band history (including the separate FT store) admits against wall
UTC live and evaluation time offline. A zero source timestamp means admission
time; a future report is rejected before it can replace or evict valid history.
Eligible support is the inclusive interval from query time minus the window
through query time, at nanosecond precision. A backward query excludes later
rows without deleting them solely for being later; existing lower pruning still
applies. Retained cardinality alone does not prove current eligible support.

Legacy Boolean queries retain requested minima: nonpositive means two, and an
above-cap request fails. General legacy/reveng capacity is 64 receivers per key;
separate live FT capacity is 16. Startup rejects enabled requirements consumed by
the actual owner, with the setting, effective requirement and capacity. FT's
common floor minimum applies even with correction globally disabled. Replay has
no live S floor; reveng has no live stabilizer. Unused requirements do not reject
those tools. Raw constructor sentinels do not override existing explicit-YAML
positive-value validation. See [ADR-0296](../docs/decisions/ADR-0296-legacy-history-clock-and-capacity.md).

Replay maintains legacy history synchronously at its evaluation clock and
existing interval. A large gap produces one sweep without catch-up ticks; no
wall cleanup worker expires still-eligible historical replay rows. Live legacy
cleanup and CustomSCP's separate maintenance/timestamp contracts remain intact.

Resolver and stabilizer queries use their own `custom_scp` age-score and H3
cell minima against one canonical store. Each receiver qualification gate also
uses the greater of its consumer's receiver minimum and
`recent_band_record_min_unique_spotters`; the plus1 and edit-neighbor rails
add their own minima. Tightening the stabilizer does not raise resolver or FT
requirements. Partial counts remain visible to the Bayesian prior and diagnostics;
qualification gates still check their effective receiver minimum. Boolean store
queries preserve the request instead of lowering it to the storage cap.

One correction gate captures the first historical count for each of at most
eight normalized alias lookup keys: raw, canonical vote, base and display for
the subject and candidate. Report/advantage and validation checks reuse those
counts, including zero. Different keys can observe different store publications;
this is not a globally atomic history snapshot. Every later immediate, temporal
or stabilizer retry captures fresh counts with its own clock and requirements.

The custom S floor uses its dedicated exact/family thresholds. The independent
FT recent floor uses the common receiver minimum without inheriting stabilizer
settings. Replay supplies both configured observation and static horizons;
its historical clock behavior remains unchanged.

For the custom S floor, exact-call support is checked first. A family fallback
qualifies when any one member independently meets every family age-score,
receiver and cell requirement. A higher-scoring member that fails a requirement
cannot hide another member's success. Counts and cells are never pooled across
members; static recognition remains a separate alternative. This rule does not
change output-pipeline family suppression.

Enabled historical receiver and cell requirements must fit
`custom_scp.max_spotters_per_key`. Loader, runtime and replay reject impossible
consumed requirements before creating history resources. Disabled unused gates
are ignored; the separate FT store is not constrained by this cap. Direct
CustomSCP boolean queries return false for an above-cap minimum instead of
lowering it. Count queries still expose eligible partial support.

Learned static membership qualifies only from the inclusive static-horizon cutoff
through the query's stored second. A future membership timestamp remains retained
but cannot supply static recognition or the S floor until the clock catches up.
`StaticContains` keeps its process-clock contract; explicit-clock eligible counts
are distinct from retained `StatsSnapshot().StaticCalls`. Independent historical
support can still qualify the S floor while static membership is future.

Custom SCP keeps each receiver's newest observation for its call, band and mode
bucket. Historical support counts that receiver only when its own observation is
within `history_horizon_days`, is not later than the query clock and meets the
lookup's minimum age score. Geographic diversity counts distinct nonzero H3
cells from those same qualifying observations. One refreshed receiver cannot
refresh other receivers or their cells.

The existing score tiers are unchanged:

| Observation age | Score |
| --- | ---: |
| Up to 12 hours | 10 |
| Over 12 hours, up to 48 hours | 7 |
| Over 48 hours, up to 7 days | 5 |
| Over 7 days, up to 30 days | 3 |
| Over 30 days, up to 90 days | 2 |
| Over 90 days, up to 180 days | 1 |
| Over 180 days | 0 |

Age and future exclusion use stored-second precision. Each upper age boundary
is inclusive; an observation at the query's stored second is not future. A
future observation stays retained but cannot qualify until that clock reaches
it. Because the store retains only the newest observation, a future newest
timestamp does not reveal an older replacement for that receiver during lookup.

For example, at minimum score 5, two receivers last observed 54 and 55 days ago
plus one observed a minute ago provide one qualifying receiver, not three. Only
the fresh receiver's cell contributes. The older observations may remain in
retained history under the configured horizon and qualify for a lower-score
lookup.

Qualification filtering alone does not delete still-retained observations that
fail a score gate or are future. Queries preserve existing observation-horizon
pruning, empty-entry removal and expiry maintenance; periodic cleanup remains
unchanged. Retained-state statistics and active-call counts therefore describe
a different population from qualifying support.
Historical recognition is also separate from the resolver's current receiver
consensus. Neither historical counts nor these scores are calibrated correctness
probabilities, and recency does not prove that reports belong to one RF episode.
See [ADR-0285](../docs/decisions/ADR-0285-individual-historical-receiver-freshness.md).

## Related Files

- `spot.go` for the spot record and fixed-width formatter
- `correction.go` for correction gates and confidence inputs
- `recent_band.go` for bounded recent-support state
- `custom_scp_store.go` for persistent support storage

For the main operator summary, see [`../README.md`](../README.md). For parser-specific input behavior, see [`../rbn/README.md`](../rbn/README.md) and [`../pskreporter/README.md`](../pskreporter/README.md).

## US And Canadian Address Metadata

`CallMetadata.State` holds the canonical two-letter US mailing state/territory or Canadian province/territory
or an empty string when unknown. It is distinct from CTY operating-location
metadata and Maidenhead grids. Central ingest fills the spotter value; final
output processing clears/recomputes the DX value after correction, including
delayed release. Immutable sink snapshots retain both values. State enrichment
is independent of license enforcement; no spot wire-format column is added.
`state.go` owns the fixed 73-code shared vocabulary, strict 60-code FCC vocabulary, 17 FCC ADIF entities and Canadian ADIF 1/211/252.

ISED province evidence prefers club information, otherwise personal addresses.
Exact active special calls use their listed trustee; temporary prefixes use an
assigned ordinary base. Dates are inclusive UTC; prefix matches establish
plausibility without proving event eligibility. See
[ADR-0254](../docs/decisions/ADR-0254-canadian-ised-license-and-state-reuse.md).
