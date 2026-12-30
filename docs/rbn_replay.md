# Historical RBN replay (`rbn_replay`)

`cmd/rbn_replay` is an offline deterministic runner for one UTC day of public RBN history.  
It now evaluates and applies **resolver-primary only** (no legacy/current-path comparison mode).

## Usage

Run one UTC day:

```powershell
go run ./cmd/rbn_replay -date 2026-02-08
```

Flags:
- `-date`: required (`YYYY-MM-DD` or `YYYYMMDD`)
- `-replay-config`: replay YAML path (default `cmd/rbn_replay/replay.yaml`)
- `-config`: override cluster config directory
- `-archive-dir`: override archive root
- `-force-download`: force RBN ZIP re-download
- `-per-spot-output`: also write `per_spot.jsonl`, one decision record per
  accepted CW/RTTY row (see [Per-spot output](#per-spot-output))
- `-custom-scp-seed <dir>`: start CustomSCP from the history of a completed
  replay of the previous UTC day (see [CustomSCP replay clock](#customscp-replay-clock))
- Replay-only CW retention experiments (see [CW retention safeguards](#cw-retention-safeguards)):
  `-cw-burst-all-families`, and the own-support overrides `-own-support-guard K`,
  `-own-support-gap-hz G` and `-own-support-gap-k K2`
- `-similar-call-trial`: replay-only correction trial (see
  [Similar-call trial](#similar-call-trial))
- `-similar-call-distance`: Morse distance, 1 (default) or 2, that the trial's
  second look accepts; refused without `-similar-call-trial`
- `-established-call-guard`: forces on the live safeguard that keeps a CW call
  several receivers reported recently (see
  [Established-call guard](#established-call-guard))

Study modes refuse all of these options.

Replay config:
- `cmd/rbn_replay/replay.yaml`

## Resolver-only contract

- Replay requires `call_correction.enabled=true`.
- Replay uses resolver-primary rails for apply/suppress/reject decisions, including:
  - resolver neighborhood selection
  - resolver primary gates (min reports/adv/confidence, family/distance rails, +1 rail)
  - optional fixed-lag temporal decoding (`call_correction.temporal_decoder.*`) before final winner commit
  - invalid-base rejection rail
  - CTY rejection rail
  - replacement license rejection before mutation and authoritative final-DX
    license rejection before output/learning

## Determinism model

- Evidence eligibility is driven by row timestamps from the RBN CSV.
- Resolver is driven by deterministic driver stepping (`observe-before-drain` ordering).
- Temporal decoder decisions use scheduled event time, not the next eligible row
  or machine wall clock. Samples and held-spot deadlines run chronologically;
  a deferred hold is revisited at its maximum wait. At equal timestamps, the
  order is sample, temporal release, then incoming rows. A report arriving
  exactly at the deadline does not influence that release.
- Runbook sample cadence is fixed at 60 seconds.
- Every valid, chronologically accepted row advances scheduled events before
  class/mode exclusions. At EOF, scheduled events advance through the existing
  `dayEnd + 24 hours` clock; samples stop at `dayEnd`, inclusive. Any holds still
  due after that EOF clock are force-retired at that unchanged clock.
- Legacy history admission, queries and maintenance use evaluation time. Zero
  source timestamps resolve to admission time; later reports are refused before
  replacing valid evidence. Legacy cleanup is synchronous at the existing
  interval, with one deadline and one sweep when due, including sampling/gaps
  and terminal temporal evaluation. It starts no machine-wall cleanup worker.
  CustomSCP uses the replay clock too; see
  [CustomSCP replay clock](#customscp-replay-clock).
- Replay fails fast on timestamp regressions, out-of-day records, resolver enqueue failures, and resolver hard-drop counters.

These guarantees concern fixed ordered replay input and evaluation clocks.
Receiver SNR joins are order-independent for the same retained timestamped
reports, but live ingestion still reads the latest asynchronous publication
without waiting for the current receipt. Replay does not promise to reconstruct
live arrival scheduling or every already emitted live outcome.

With identical target reports, unrelated traffic must not change a held spot's
scheduled release time or correction outcome when that traffic neither triggers
capacity limits nor changes relevant evidence. Correct deadline handling can
change replay corrections, latency metrics and interval values compared with
older runs; it does not change the correction method or live spot latency.
See [TSR-0101](troubleshooting/TSR-0101-replay-deadline-scheduling.md).

Cap-loss generation idle retirement uses monotonic process elapsed time, not CSV
timestamps. At 10 minutes without owner-admitted evidence a loss-affected
generation loses authority, even if sweeping is delayed; a paused offline job
can therefore begin a new retained population when it resumes. Temporal hold
and evidence windows remain event-time based. Deterministic tests can select the
driver's manual process clock before its first owner-admitted receipt. CustomSCP
queries already took an explicit evaluation time; its record and load clocks
are covered below.

### CustomSCP replay clock

Replay and study modes open the CustomSCP store at the replay day's start and
record every spot at the replay evaluation time, never the machine's clock
([ADR-0445](decisions/ADR-0445-custom-scp-replay-clock.md)). Replay starts no
CustomSCP cleanup worker and runs no replay-time cleanup; the store's key and
spotter caps bound one day. Because nothing expires during replay, seed
chains covering more than the 60-day observation horizon are not supported.
A day therefore gets the same CustomSCP history
whenever it is replayed. Before this, days older than the 60-day observation
horizon replayed with an empty store. Ordinary replay has no receiver
locations, so the shipped CustomSCP gates (at least two receiver cells) never
pass and its outputs are unchanged; study runs with derived receiver grids can
differ from runs made before ADR-0445.

`-custom-scp-seed <dir>` copies `custom_scp_runtime` from a completed replay of
the previous UTC day into the new run before it starts. The source manifest must
be complete, use the replay clock and record the same input hashes (config
files, reliability, CTY and confusion assets, executable) and the same CW
retention switches and experiment flags; otherwise the run refuses to start. The manifest records the seed source and the CustomSCP clock
mode, load instant, loaded keys and end-of-day statistics.

### CW retention safeguards

Ordinary replay runs the live RBN CW call-retention safeguards when the
configuration enables them (`call_correction.cw_frequency_separation_enabled`,
`call_correction.cw_burst_wpm_enabled`, `call_correction.cw_own_support_enabled`,
`call_correction.cw_established_call_enabled`),
through the same shared code as the live cluster
([ADR-0446](decisions/ADR-0446-replay-live-cw-retention.md),
[ADR-0447](decisions/ADR-0447-cw-own-support-retention.md),
[ADR-0466](decisions/ADR-0466-cw-established-call.md)). It
reads the archive `speed` column and treats each CQ-class CW row as a skimmer
report that arrived at its archive time with its archive frequency and speed.
The burst history keeps live's 50% receiver-family split. A retained call is
emitted unchanged and is final: no later replay method may rename it. With all
four keys false ordinary replay decides as before. Study modes never run them.

Every retention read happens 1 ms after the row's archive second, because
replay steps its resolver at whole seconds and a read at the same instant would
see every publication as evidence loss. Remaining differences from live (full
list in ADR-0446): burst timing uses archive seconds, not arrival time; the
focal report is not yet in the resolver at the immediate decision and the
staleness abort never fires; stabilizer-delayed delivery is not simulated (the
V-only rule applies whenever the stabilizer is configured, and the delayed
recheck that can still rename a held call is not run); separation and the
own-support gap rule use the raw archive frequency (no skew correction); live's earlier validation, spotter
checks, flood control and dedup, and its family suppressor, are absent; and
licensing uses today's data and replay's own DX license rule.

Experiment flags, recorded in the manifest and applied at the immediate,
temporal-release and overflow decisions:

- `-cw-burst-all-families`: the burst history admits every receiver family.
  Needs `cw_burst_wpm_enabled`.
- `-own-support-guard K`: the own-support count rule (shipped: 8 other
  receivers).
- `-own-support-gap-hz G -own-support-gap-k K2`: the own-support gap rule
  (shipped: 150 Hz with 3 known frequencies). G must be finite.

Own support itself is the live safeguard (rules in
[ADR-0447](decisions/ADR-0447-cw-own-support-retention.md)). Without these
flags replay uses its shipped rules when `cw_own_support_enabled` is true. Any
of the three flags replaces the whole rule set, whatever the switch: a rule
whose flag is omitted is off, and `-own-support-guard 0` alone turns the guard
off. Reasons are `cw_own_support_retained` and `cw_own_support_gap_retained`
(before ADR-0447: `own_support_retained`, `own_support_gap_retained`).

The manifest's `cw_retention` record holds the switches, experiment, the
own-support rule set that ran and whether it came from configuration or flags,
why the established-call safeguard ran (`established_call`: `config` or `flag`),
retentions by reason, decay-confirmation outcomes split by whether a
neighboring bucket held evidence, and burst-history size and evictions. It is
absent when nothing ran. A `-custom-scp-seed` source must record the same, so
a seed written before ADR-0447 with own-support flags no longer qualifies.

Actual legacy owner requirements must fit its 64-receiver capacity before
resolver/history construction or scratch replacement. Replay consumes stabilizer
and resolver gates, without the live S floor or separate FT history. Unused
settings do not impose those capacities on replay. See
[legacy history contract](../spot/README.md#historical-receiver-freshness).

Ordinary replay and the reverse-engineering tool use the live CW resolver
budget of 64 base memberships per raw callsign, 256 extra memberships shared
per exact bucket, and 256 maximum per raw callsign. Frozen study runs keep their
64-receiver, 16-spelling owner and import limits so captured diagnostic evidence
continues to match the study format. These resolver limits are separate from
the historical support store.

### Similar-call trial

`-similar-call-trial` is an experiment. It is off by default, CW only, and
exists only in ordinary replay: no server package calls it and no
configuration key enables it.

The shipped path drops a correction with `max_edit_distance` when the strongest
station in the slot is too different from the reported call. Usually that
station is unrelated, and it hides a similar call that several receivers
reported. The trial gives those rows a second look:

1. The shipped decision always runs first. Any other result, including split,
   uncertain, missing or lost evidence, is final.
2. The trial reads the same slots the shipped path read, current publications
   for an immediate decision and rows eligible at release for a held spot. A
   split neighboring slot is skipped, as it is there. It
   keeps only the reported call and calls that pass the ordinary neighborhood
   rule (Morse distance 1, slash and truncation families).
3. The ordinary nominee, pending-change, tie and close-runner-up rules pick a
   winner among those calls. A rival that resembles the winner but not the
   reported call is therefore not seen. Slash precedence is still judged on the
   full slot.
   All later gates, call validation and retention safeguards then run on a copy
   of the spot. Confidence is the winner's share among the reported and similar
   calls, not of the whole slot.
4. If that ends in a rename, the row takes the trial's result. Otherwise the
   shipped result stands unchanged, including its confidence mark.

Overflow releases, decoder abstentions and held spots whose winner the temporal
decoder named are not reconsidered. The burst/WPM safeguard's final check reads
the shipped winner, not the trial's; the manifest shows how often it was asked
and what it answered.

`-similar-call-distance 2` lets the second look also accept calls at Morse
distance 2, with the same tie and runner-up rules. The ordinary selection, the
gates and the guard below keep distance 1.

The manifest's `similar_call_trial` record counts rows examined, renamed and
kept by reason, with the second look's own retention counts, which stay out of
`cw_retention`. The flag and its distance are part of the CW experiment record, so a
`-custom-scp-seed` source must have the same settings.

The [v17 study](../scripts/research/call-correction-v17/README.md) reports the
measured results on development and unseen days.

### Established-call guard

Ordinary replay runs the live established-call safeguard when
`cw_established_call_enabled` is true and CustomSCP is enabled
([ADR-0466](decisions/ADR-0466-cw-established-call.md)).
`-established-call-guard` forces it on when the switch is off. No flag forces it
off; use a configuration with the switch `false`.

The shipped path can rename a real station because one with more reports is close in
frequency. The safeguard keeps the reported call when CustomSCP already holds it on
that band from at least 3 receivers in the store's freshest age tier (12 hours).
The store refreshes a receiver's entry at most every 6 hours, so the oldest
accepted report was last heard 6 to 12 hours ago.

- It runs last, only when the shipped retention safeguards would let the rename
  through, and covers immediate, held and second-look renames.
- Similar calls (Morse distance 1, slash and truncation families) are exempt, so
  a bust that several receivers repeat can still be fixed.
- A repeated bust that is not similar to the right call is kept for as long as
  three receivers' reports stay fresh.
- The flag needs CustomSCP and is refused in study modes. On the first day of an
  unseeded run nothing is protected until enough reports have built up. A live
  server keeps its history across restarts.

Kept rows show `cw_established_call_retained` as their retention reason, or as the
trial's when the second look was stopped, and `established_over` names the call
it refused. The manifest's retention records count
them. A `-custom-scp-seed` source must have run the safeguard for the same reason,
so seeds written by the v18 and v19 trials do not qualify.

The [v18 study](../scripts/research/call-correction-v18/README.md) reports the
measured results.

## Inputs and dependency model

Replay downloads:
- `<archive_dir>/<YYYYMMDD>.zip`

RBN history CSV mode fields are intentionally distinct:
- `mode` is the RBN spot class. Replay ingests only `CQ`, `BEACON`, and `NCDXF B`; it drops `DX`, blank, and unknown classes before resolver evidence.
- `tx_mode` is the RF/transmission mode and is the only CSV field used for `Spot.Mode`.
- `BEACON` and `NCDXF B` rows are accepted from the CSV parser but tagged as beacons and excluded from call-correction evidence.

All other dependencies are local snapshots and must already exist when enabled:
- `h3_table_path` containing `res1.bin` and `res2.bin` when CustomSCP is enabled;
  these shared geography inputs are required even with path prediction off. Study
  runs also require the frozen H3 and CTY roles described in the study section.
- `cty.file`
- `fcc_uls.allowlist_path`
- `fcc_uls.db_path`
- `ised.db_path` when enabled
- optional confusion model and spotter-reliability files

Required H3 tables are validated before output-directory creation, RBN download
or history scratch replacement. Missing, unreadable, malformed and wrong-sized
files fail startup with all detected errors reported. Each read is bounded to expected
bytes plus one; runtime never generates or rewrites tables. Paths inside the
cluster config retain process-working-directory meaning; `-config` does not
rebase them. The PowerShell replay wrapper starts from `RepoRoot`. Geography
initialization does not enable path prediction or establish full live/replay
stabilizer parity. See [ADR-0344](decisions/ADR-0344-required-shared-geography.md).

Each run stream-copies configured present FCC/ISED databases and allowlist into
owned frozen inputs before lookup. Manifest and run history `license_inputs`
record source path, SHA-256 of the bytes actually read, byte count, enforcement
and actual authority readiness. Disabled checking, unavailable authority and a
confirmed missing call are different states. Enabled missing files retain setup
errors; a malformed allowlist retains the warning/empty-exception policy and is
reported unavailable. No license update download occurs during replay.

Canadian dated eligibility uses simulated UTC at each check, including delayed
releases. Cache TTL uses process time; historical day is entry metadata rather
than an additional retained cache key. Completion and partial initialization
clear database handles/paths, allowlist, settings and cached authority before
removing run-owned copies. Cleanup failures surface and retain deletion ownership
for retry; consecutive runs cannot inherit previous authority.

Activity is counted once from each eligible admitted nonbeacon row at its
original timestamp, before dedup/correction holds. Retries do not refresh it.
Replacement rejection retains the original fields/accounting without another
candidate search. The ordinary final gate may still reject the original or an
accepted replacement after eligibility changes. Accepted temporal mutation
accounting remains separate from final output and learning.

Frozen snapshots cannot reproduce database changes at the historical date.
Replay still omits live DE/login admission, flood/primary queue pressure, State
enrichment and other production preprocessing; it does not claim full production
equivalence. See [ADR-0302](decisions/ADR-0302-correction-evidence-admission-and-license-authority.md).

Invalid applicable configured assets stop initialization before history scratch
replacement or resolver ownership. Every nonblank reliability path is attempted;
the model's own enabled flag requires a valid asset even at weight zero. Errors
identify the configuration key and path. Nonfinite reliability, negative model
counts, invalid edges and overflowing int64 totals are refused; accepted finite
clamps and model results remain. The offline `callcorr_reveng_rebuilt` evaluator
uses the same failure contract. See [numerical inputs](../spot/README.md#numerical-inputs-and-configured-assets).

Accepted CSV reports are present, including zero and negative values. Blank,
unparseable, nonfinite or nonrepresentable floating reports reject the row.
Integer parsing remains first; the float fallback keeps its existing
`int(value+0.5)` behavior, including negative-decimal asymmetry and binary64
precision. Both offline tools check the transformed value before conversion.
Resolver model scoring omits missing or out-of-domain SNR without removing its
receiver support; valid bins remain `(lower, upper]`.

Each receiver's newest SNR is retained separately. Equal-time numeric or
presence disagreement stays unknown until a strictly newer report supersedes
it. Canonical slash permutations share a distinct-receiver voting identity,
while mutations use a current observed display spelling. Alias-only changes do
not count as corrections or temporal switches. Fresh temporal release regroups
eligible published rows and can retain or revoke settled authority, without
settling a new winner. See the [shared evidence contract](../spot/README.md#resolver-capable-modes).

## Bayes evaluation and evidence limits

Replay and the offline evaluator use the same independent bounded report and
advantage rails, ordinary guards and typed cell mask as live correction. The
score remains a capped weighted-support/history heuristic, not a calibrated
probability or a full generative RF model. The report rail does not stack another
report on a floor already filled by ordinary recent +1. The advantage rail can
qualify an already full-report raw tie, with its own extra checks. Mask omission
preserves runtime CW/RTTY/USB/LSB eligibility; explicit `{}` enables none.
The archive study's declared maps remain CW/RTTY only. See the
[mask and capacity contract](../data/config/README.md#call-correction-bayes-cells).

Within one gate, at most eight subject/candidate alias counts are captured once
and reused across the historical qualifiers. Separate alias keys need not come
from one atomic store publication. Later correction and temporal/stabilizer
retries query afresh; no historical count cache survives the decision.

The public full-history CSV projection currently carries receiver calls and
SNR, but no DE grid or receiver coordinates, and `newReplaySpot` supplies no
geographic enrichment in ordinary replay. Loading H3 tables alone cannot supply
a receiver's cell. The owner separately accepted the frozen CTY-derived study
scenario in [approved v4](call-correction-v2-scope-ledger-v4.md). This accepts
representative prefix locations as conditional study inputs, independently of
the already accepted uncertainty in RBN reference labels. It does not establish
historical receiver sites, reported grids, station independence or live location
availability/timing. Common imputation can overstate or understate geographic
diversity; using it in every arm does not cancel nonlinear eligibility errors.

CSV replay also retains a parsed numeric 0 dB report as a measured value. The
full live RBN client currently discards that report. This existing population
difference can affect support, correction and subsequent learning; identical
archive input between arms does not establish full live-input equivalence.

### Explicit study input scenario (schema 2)

Study plans, completion reports and comparisons now require `schema_version: 2`
and an explicit `input_scenario`:

| Field | Required meaning |
| --- | --- |
| `receiver_geography` | `cty_representative_v1` |
| `cty_sha256` | Frozen CTY image digest |
| `h3_res1_sha256` | Frozen `res1.bin` digest |
| `h3_res2_sha256` | Frozen `res2.bin` digest |

These are semantic roles bound to each arm's actual configured paths and asset
manifest, rather than an unordered set of hashes. The CLI validates the schema,
scenario and frozen inputs, copies verified assets into run-owned storage, loads
a nonempty CTY image and initializes H3 before parsing raw archive contents.
Missing, corrupt, mismatched or wrongly bound assets are setup failures, not
unknown receiver locations. An invalid run never publishes `complete.json`;
partial/`FAILED.json` evidence cannot qualify a candidate.

Only the study hook derives a four-character receiver grid from the frozen CTY
image, before focal-A activity/history/learning. It uses the live receiver
normalization and portable CTY precedence, preserving location segments such as
`K1ABC/DL-#` while removing the final hyphen suffix. Known grids are marked
derived. A missing match, invalid coordinates or empty receiver remains unknown;
legitimate zero coordinates are valid. The identical rule and CTY/H3 inputs apply
to shipped, repaired-off and repaired-on arms. Ordinary replay/server behavior
and history minima are unchanged; no receiver-location registry is added.

Every focal-A decision records `receiver_location` with `lookup_call`,
`cty_prefix`, `grid`, `known`, `derived` and `reason`. Report `input_coverage`
reconciles `known_derived_grid`, `unknown_cty_match`,
`unknown_invalid_coordinates` and `unknown_empty_receiver` with
`all_focal_a_rows`, `focal_rows` and `terminal_rows`. Coverage includes warmup,
suppressed and license-rejected outcomes; unknown locations are not filtered
from the population. Withheld B rows remain raw reference inputs and do not
enter predictor learning.

Comparison validates complete coverage against decision streams and binds the
same per-row location covariates across arms alongside raw hashes, episode IDs,
R1 and R2Frozen. Terminal R2 still follows the existing 75-second decision cutoff.
Old/missing schemas, scenario drift, asset drift and paired-covariate drift are
refused. Earlier artifacts remain historical evidence; schema-1 reports cannot
be mixed into a schema-2 comparison. Comparator binaries, configurations, assets,
candidates and maps must be frozen again for the selected input scenario.

Constructed seeded-cell reachability tests establish their own wiring. Separate
CSV-to-resolver-V-to-CustomSCP tests now exercise the study hook without manually
seeded DE grids/history: four receivers across two derived cells meet the mapped
four-receiver/two-cell gate, while same-cell and unknown controls do not. Neither
test establishes real archive coverage or empirical qualification.

Constructed tests establish reachable branches and accounting, not archive
accuracy, RF truth, production performance or empirical activation. Qualification
must cover the exact scalar vector and complete active-cell combination with
untouched reference evidence, including incremental reference-supported corrected
cases and wrong renames. Neither legacy defaults nor arbitrary operator tuning
inherits that evidence. No study qualification or activation follows from this
documentation; the [execution record](call-correction-v2-execution.md) owns the
current empirical disposition.

### Frozen receipt stability audit

The separate audit entry point re-scores existing frozen
shipped/repaired-OFF/repaired-ON terminal receipts. Use it for the
exposed-data investigation authorized by [v5](call-correction-v2-scope-ledger-v5.md).
It never downloads archives, opens a predictor database, loads a historical
model or changes an original study artifact.

Supply only these flags; ordinary replay/study flags and positional arguments
are refused:

| Flag | Value |
| --- | --- |
| `-study-audit-plan` | Local, already-frozen audit JSON path |
| `-study-audit-freeze` | Its externally recorded SHA256, checked before decoding |
| `-study-audit-out` | New local directory whose parent already exists |

The strict audit schema is version 1 with `frozen: true`, `exposed: true`, and
explicit `stability` values `window_minutes: 15`, `min_follow_on: 3`,
`freq_tolerance_hz: 500`. Each `groups` entry declares a hash-bound original
`plan`, a `phase` (`tuning` or `holdout`), a `candidate` ID and `reports`.
Each report entry binds both the original completion `report` and its adjacent
`manifest` using `path`/`sha256`. Every selected original phase/date requires
all three arms. The total is at most 32 phase/date instances; reused archives
or duplicated phase/date instances are refused rather than pooled twice.

The audit verifies archive ordinals, raw payloads, receiver families, episodes,
terminal coverage and historical provenance. Every old 60-minute/two-row/1,000-Hz
integer total must reconcile before the corresponding date is scored at
15/3/500. The evidence population remains accepted A-only raw rows, including
beacon evidence before its later focal exclusion. Scoring retains literal
normalization, decision timestamps, inclusive endpoints, repeated-row counting
and the original day-end boundary; no extra mode/band filter is added.

The new directory contains `applied_receipts.jsonl`, `paired_union.jsonl`,
`aggregates.json` and a final `COMPLETE.json`. Pairing covers every immutable
focal raw ID; delayed streams are not zipped by position. Compact receipts join
by raw ID to the hash-bound original decision exports, which retain R1/R2
reference labels, unknown reasons and covariates. Aggregates report exact
fractions, added/lost receipts, semantic/literal/scorer-key changes, retiming,
stability transitions, date/mode and status counts. A zero denominator is
undefined. These are descriptive stability results, not RF truth or a new
activation qualification; retain the [reference evidence and its limitations](call-correction-v2-qualification.md).

Run-owned output bytes share a literal 4 GiB quota, with space reserved for
metadata/failure reporting. Labels are limited to 1,024 bytes, encoded rows to
64 KiB and records to 8 MiB, with preallocation checks. Day-owned archive and
pairing state retains the original 8,000,000-row/512 MiB decoded-CSV limits;
these do not establish a process-RSS limit. All output must flush, sync, close
and hash successfully before completion is published. Malformed, integrity,
budget and storage failures return an error without `COMPLETE.json`; partial
files remain and `FAILED.json` is best effort. Treat only a valid completion
binding as usable evidence.

### Exposed ordinary CW safeguard experiment

Add `-study-ordinary-guard` to a frozen `repaired_off` tuning capture on
November 7, 14, 15 or 16, 2026. Use the same frozen plan and executable without
the flag for the ordinary control. The experiment requires selective rescue off
and runs separately from method comparisons and diagnostic captures.

After an immediate ordinary CW replacement passes validation, replay can retain
the licensed incoming call. This requires a uniquely attached frequency group
within 100 Hz of the focal report, a different group for the proposed call, and
a gap of at least 150 Hz. Two receiver families must have reported both calls
within 60 seconds of one another. Two families other than the focal family must
also have supported the incoming call in the last 60 seconds. Incomplete or
conflicting evidence leaves the ordinary decision in force.

The active completion contains `ordinary_guard: true`. A direct retention has
terminal reason `ordinary_cw_guard_retained_original`. Compare complete receipts
using the common raw ID and frozen references. This evidence describes an
exposed experiment and cannot qualify production behavior.

### Bounded exposed diagnostic replay

The E1 investigation under [approved v5/v6](call-correction-v2-scope-ledger-v6.md)
adds optional consumed-evidence capture to a frozen study replay. Supply both
`-study-diagnostic-selection <local-schema-2-selection.json>` and
`-study-diagnostic-freeze <externally-recorded-SHA256>` alongside the normal
study plan, arm, candidate, phase, date and new-output flags. Explicitly empty
or incomplete pairs, comparison/audit use, ordinary replay overrides and
positional arguments are refused. Diagnostic dates are restricted to the
already exposed November 7, 14, 15 and 16, 2026, in study `YYYY-MM-DD` form.
This path never downloads an archive or activates a correction method.

Selection files are at most 4 MiB and must declare all four exposed dates,
`schema_version: 2`, `exposed: true` and `max_selected_per_date: 512`.
Operative facts use exact required names and non-null values. The reader
checks collection limits before typed allocation and binds selected raw IDs,
ordinals and row hashes to the actual focal-A archive population. Research
metadata supplies no prediction. Capture is limited to 512 incoming IDs/date
and 64 detailed logical records/ID; each encoded row includes its newline in
the 64 KiB limit, with an 8 MiB limit per logical record and 1,024-byte labels.

The traces describe actual selector reads, receiver evidence, candidate ranks,
executed rules and temporal windows. They do not repeat a lookup or execute a
skipped branch for explanation. Observed temporal IDs are joined through a
complete checked attempt journal, including rejected and unselected attempts.
Receiver publications do not expose originating archive IDs; those origins
remain unavailable. A reached learning helper does not prove a committed
database write. Only the existing ordinary execution supplies decisions.

Every run-owned evidence write and frozen asset copy shares one cumulative
4 GiB budget, with 16 MiB reserved from data writes for metadata/failure.
Deletion does not refund bytes, and rename does not debit them again. The
inherited `custom_scp_runtime` database is excluded and separately measured
after existing cleanup returns. Its unobserved Close errors remain explicit;
the final logical file lengths prove neither peak disk use nor durable closure.
Disabled or legacy backends are explicitly not applicable. Expected missing,
linked, unsupported or unreadable scratch trees invalidate the capture.

Charged bytes, reserved capacity and retained file bytes name their accounting
stage; final external reconciliation includes report/completion bytes. Budget,
copy, mapping, integrity, write/Sync/Close or measurement failure prevents
`complete.json`; partial output and best-effort `FAILED.json` are troubleshooting
evidence only. A diagnostic completion report carries a `diagnostics` marker,
and qualification readers reject any top-level spelling of that marker,
regardless of its value. Completion establishes evidence completeness, not RF
accuracy, a fitted model, resource qualification or production readiness.
The [execution record](call-correction-v2-execution.md) distinguishes completed
checks from unfinished wiring and captures.

## Output artifacts

Outputs:
- `<archive_dir>/rbn_replay/<YYYY-MM-DD>/runbook_samples.log`
- `<archive_dir>/rbn_replay/<YYYY-MM-DD>/resolver_intervals.csv`
- `<archive_dir>/rbn_replay/<YYYY-MM-DD>/resolver_threshold_hits.csv`
- `<archive_dir>/rbn_replay/<YYYY-MM-DD>/gates.json`
- `<archive_dir>/rbn_replay/<YYYY-MM-DD>/manifest.json`
- `<archive_dir>/rbn_replay/<YYYY-MM-DD>/per_spot.jsonl` (only with `-per-spot-output`)

### Per-spot output

`per_spot.jsonl` holds one JSON record per accepted CW/RTTY row, written in
decision order (a held row is written when it is released; `ord` gives input
order): date, ordinal, time, spotter, raw call, frequency, SNR, mode, beacon
flag, emitted call, glyph, whether a correction applied, resolver winner and
support, gate decision, temporal and stabilizer outcomes, and the terminal path
(`output`, `suppressed`, `license_rejected` or `beacon`), plus `retain`, the
safeguard that kept the original call, when one did. With
[`-similar-call-trial`](#similar-call-trial), a row the trial examined also has
`trial`: `renamed`, or `kept:` and the reason. A renamed row's decision fields
describe the trial's comparison, and `trial_over` names the winner the shipped
path rejected. With the shipped configuration rows without `trial` are
identical to a run without the flag. With the legacy support history (CustomSCP
off) a trial rename also enters that history and can change a later row.
The last line is a
footer with the record count; the run fails if any accepted row has no record.
A file without its footer is incomplete. `cmd/callcorr_truth` scores these
records against contest logs.

Run history:
- `<archive_dir>/rbn_replay_history/runs.jsonl`
- `<archive_dir>/rbn_replay_history/runs/<YYYY-MM-DD>_<run-id>.json`

## JSON/CSV schema notes (breaking change)

Legacy comparison artifacts were removed from replay artifacts. Removed fields include:
- `agreement_pct`, `dw_pct`, `sp_pct`, `uc_pct`
- `comparable_decisions`
- `method_stability.current_path` / `method_stability.resolver`
- legacy confidence projection counters (for example `legacy_unknown_now_p`)
- disagreement sample CSV artifact

`ab_metrics` is resolver-only:
- `output.confidence_counts`
- `resolver.state_counts`
- `resolver.projected_confidence_counts`
- `resolver.evidence_loss_selections`
- `resolver.neighborhood_*`
- `resolver.recent_plus1_*`
- `resolver.bayes_report_*`
- `resolver.bayes_advantage_*`
- `stabilizer_delay_proxy.*`
- `temporal.pending`
- `temporal.proposed`
- `temporal.committed`
- `temporal.handoff_attempts`
- `temporal.fallback_resolver`
- `temporal.abstain_low_margin`
- `temporal.overflow_bypass`
- `temporal.path_switches`
- `temporal.commit_latency_ms.*`
- `temporal.confirmed_history_keys`
- `temporal.confirmed_history_evictions`

Proposed means a decoder Apply suggestion; committed means an accepted identity
mutation after current eligible evidence and ordinary gates. Path switches follow
accepted identities only. Handoff attempts count the replay output boundary,
without claiming network receipt. The legacy latency field measures terminal
decision latency, including rejected proposals. Force retirement selects every
pending hold at the existing EOF clock, even when its deadline lies later.
Fresh evidence in the existing key/window does not establish a common RF episode.

Existing interval and threshold-hit CSVs append `dCapLossDiscards`,
`dLossPublicationRecoveries`, `dLossIdleRetirements`, and `PublishedLossKeys`;
previous columns retain their order. The first three are interval deltas; the
last is the interval's final readable protected-publication gauge. `gates.json`
`overall` contains cumulative final-sample `cap_loss_discards`,
`loss_publication_recoveries`, `loss_idle_retirements`, and final
`published_loss_keys`. Query-only expiry does not increment owner counters.
The runbook includes these meanings and a dedicated `evidence_loss` rejection
count outside its top-two reason summary. `evidence_loss_selections` counts
protected resolver selections, not corrections or unique delivered spots.
See [exact diagnostic units](decisions/ADR-0293-correction-decision-diagnostics.md).
Replay does not apply the runtime S recognition floor or add per-row support
percentages.

`stability` now represents resolver-applied winner follow-on stability for the emitted output path.

## Compare runs

Use:

```powershell
.\cmd\rbn_replay\compare-runs.ps1
```

Options:
- `-Date YYYY-MM-DD`
- `-RunIdA <id> -RunIdB <id>`
- `-HistoryDir "archive data/rbn_replay_history"`

## Experimental frequency and ordinal method

The schema-1 [approved v7 experiment](call-correction-v2-scope-ledger-v7.md) changes
actual replay predictions. Its sixteen-cell grid is not connected to live
delivery or runtime YAML. The
ordinary correction substage runs first; additional currently observed calls
may then receive frequency-backed gate assessments. Ordinary successful
corrections and replacement-validation failures are terminal. Ambiguous or
unknown-frequency receivers remain dissent; time gaps alone do not separate
signals. Group gate numbers never replace ordinary public/temporal populations.

An explicit method plan enumerates all sixteen gap/time/ranking/CW-distance
combinations, pins its source revision and model file, and carries a required
`enabled` boolean. `false` is a real experimental parity run, not absent settings.
Model loading is strict even when disabled. All four previously exposed November
7/14/15/16 dates use newly frozen **tuning** capture metadata for the grid; old
plans and their historical phase labels remain intact.

The investigation-specific preparation command verifies a clean
`call-correctionv2` checkout, a native replay executable from its exact HEAD,
all frozen inputs and the four original complete streams. It writes the plans
and 68 ordered run commands, then publishes `FREEZE.json` last. Preparation
does not execute predictions or select a method. Its output must be a new direct
child of `.tmp/call-correctionv2`:

```powershell
python scripts/prepare-call-correction-v7-study.py --selfcheck
python scripts/prepare-call-correction-v7-study.py --executable <native-exe> `
  --out .tmp/call-correctionv2/new-grid
```

```powershell
rbn_replay.exe -study-plan capture-plan.json -study-freeze <capture-sha256> `
  -study-arm repaired_off -study-candidate <ordinary-capture-candidate> `
  -date 2026-11-15 -study-phase tuning -study-out new-run-directory `
  -study-method-plan method-plan.json -study-method-freeze <method-sha256> `
  -study-method-candidate f150_t60_ordinal_d2
```

The model contains Bayesian-smoothed edit-event estimates from complete frozen
strong-agree RBN proxy pairs, including exact matches. It ranks one declared
candidate-to-observation alignment using the focal report's own measured SNR.
It is an ordinal score, not an RF posterior, Bayes factor or normalized call
probability. Missing/outside SNR or sparse source-character/gap opportunities
force geometry ordering for the **whole** decision before its eight gate trials.
The ordinary Bayesian-style bonus remains off; Custom SCP remains gate/history
context and its V-only learning rule is unchanged. Fit with:

```powershell
python scripts/fit-call-correction-ordinal.py --selfcheck
python scripts/fit-call-correction-ordinal.py --out-prefix .tmp/call-correctionv2/new-fit
```

The fitter refuses existing outputs and pins November 7/14 inputs and census
hashes. A final verified COMPLETE receipt is required; partial models/receipts
are troubleshooting evidence. The native asset limit is 4 MiB with exact fixed
dimensions, explicit priors/count invariants, source/reference binding and no
silent missing-model fallback.

Method runs freeze `method-plan.json` and `method-model.json`, write bounded
`method-receipts.jsonl`, and publish `method-report.json` before final
`complete.json`. They share the cumulative 4 GiB evidence/assets owner and finite
file inventory; deletion never refunds charged bytes. Existing scratch state
keeps its own key/receiver limits and is measured separately after cleanup.
Inherited database Close errors remain unobserved. Any observed write, close,
copy, integrity, budget or finalization failure prevents completion.

Experimental marker **presence** disqualifies a report from legacy comparison
and activation readers, even if its value is false, null or malformed. Do not
strip the marker. The separate frozen evaluation entry is:

```powershell
rbn_replay.exe -study-method-eval-plan evaluation-plan.json `
  -study-method-eval-freeze <evaluation-sha256> -study-method-eval-out new-evaluation
```

Evaluation retains named control/geometry/ordinal roles and every immutable
incoming ID, including lost, suppressed, licensed, retargeted, retimed and
unknown-reference outcomes. It reuses the unchanged 15-minute/three-row/500-Hz
follow-on scorer and existing reference/episode floors. Eight separately bounded
geometry/ordinal evaluation pairs avoid a single oversized sixteen-way artifact.
After all eight complete tuning evaluations exist, the bounded selector requires
all sixteen candidates and matching source/model/control/input bindings:

```powershell
python scripts/select-call-correction-v7-method.py --selfcheck
python scripts/select-call-correction-v7-method.py --evaluations <eight-directories> `
  --out .tmp/call-correctionv2/new-selection
```

It selects only an eligible complete candidate, ordered by most applied receipts,
highest exact stability fraction, fewest affected baseline input IDs and lexical
candidate ID. An input both retargeted and retimed counts once. It preserves
`no_eligible_candidate` when none qualifies and publishes selection COMPLETE
last. This does not execute confirmation or authorize live activation.
Follow-on stability and RBN agreement remain conditional proxies. Untouched
confirmation, live integration and production resource qualification are separate
requirements; see the [construction evidence](call-correction-v2-v7-validation.md).

The [executed v7 experiment](call-correction-v2-v7-results.md) ran the complete
sixteen-candidate grid. All candidates gained corrections and pooled stability,
but all failed the frozen reference-rename guard; the selector chose none.
Ordinal ranking produced identical applied outputs to paired geometry ranking.
Prospective confirmation was not started, and no live method is qualified.

## Selective and receiver-compatibility development (v2)

[Approved v8](call-correction-v2-scope-ledger-v8.md) adds an explicit schema-2
development pair while retaining schema-1 admission and outputs. C uses selective
current-signal proposals; B uses the same nomination authority with whole retained
receiver-population ordinal compatibility. This is separate from the default-off
live C setting; experimental runs reject a true live setting to avoid two policy
authorities. There is no live B loader or model-path setting.

V2 has exactly `c_f150_t60_d3` (`selective`) and `b_f150_t60_d3`
(`receiver_compatibility`), each at 150 Hz, 60 seconds and CW distances [1,2,3]
within the global cap. It admits active development only on exposed November
7/14 and disabled parity on all four exposed dates. Phase remains `tuning`;
`holdout` and a selected confirmation candidate are refused.

Use the existing finite preparation owner with an explicit version:

```powershell
python scripts/prepare-call-correction-v7-study.py --method-version 2 `
  --executable <native-exe> --out .tmp/call-correctionv2/new-development
```

It verifies the same clean checkout, exact native source/executable, frozen
assets and four original full streams. `runs.json` contains four disabled
controls followed by two methods on two dates: eight captures, with FREEZE-last.
Omitting `--method-version` preserves the sixteen-cell/68-run v1 preparation.
No predictions or method selection occur during preparation. Do not refit the
frozen v7 ordinal asset for this comparison.

C retains current matching support and all ordinary numerical/history/license,
loss, pending and temporal restrictions. Direct frequency witnesses alone can
exclude another group; unknown/spanning dissent remains. All retained identities
participate in its credible-competition veto, including non-nominees. Credible
unusable identities abstain before distance helpers. Gate failure may advance
within C's existing eight-trial beam; the first allowance alone validates.

B considers every retained observed identity, including zero-weight or
C-disqualified opponents, plus incoming canonical KEEP once. More than eight
observed identities abstains. Every hypothesis sees the same positive canonical
memberships with each membership's own SNR. For a receiver, T is its summed
membership weight and W its maximum; each membership receives W*w/T. The mean
ordinal score uses sum(W) as denominator, including self terms. Explicit raw
mode uses unit weights. Coefficients are binned into eight identities by six SNR
cells: at most 432 Score calls across nine hypotheses.

Missing/conflicting/out-of-domain SNR on a positive-weight scoring observation,
unavailable opposing scores,
nonfinite arithmetic or zero positive weight makes the whole B comparison
unavailable. Deterministic compensated sums and the all-hypothesis deadband
`1e-9 * max(1, max(abs(mean)))` govern unique selection. KEEP, ties and ineligible
best hypotheses abstain. Temporal identity permission is intersected afterward.
Only that selected hypothesis receives one ordinary gate trial, with no
runner-up or C fallback after gate or replacement failure.

These are descriptive Bayesian-derived ordinal scores, not normalized likelihoods,
Bayes factors, independent-receiver odds or RF posteriors. Public confidence
still uses ordinary evidence for the actual emitted identity. C does not become
V; store-specific learning is unchanged. Ordinary successful corrections and
replacement rejections remain terminal for both methods.

V2 receipts retain common C geometry once and owned B scalar diagnostics under
`receiver_compatibility`. The same 4-GiB evidence/assets owner, finite inventory,
separately measured scratch and COMPLETE-last error behavior apply. V2 evaluation
uses the existing immutable-ID join, exact stability fractions and R1/R2 facts
with two active date groups and all four original parity bindings. It emits
`compatibility_vs_selective`, marks eligibility unassessed/false, and selects no
method. The v1 global selector and legacy activation readers grant it no authority.

These exposed dates are development inputs, including model training inputs.
Existing reference floors, untouched confirmation and production resource
qualification remain unchanged. See [ADR-0361](decisions/ADR-0361-selective-current-signal-call-rescue.md).
The completed [v8 comparison](call-correction-v2-v8-results.md) gained corrections
but failed the unchanged stability objective and reference guard for both C and
B. Neither method is qualified for production activation by those results.

### Paired follow-on scoring and CW fallback replay

Experimental evaluation includes a `paired_follow_on` block per date. It compares
changed emitted identities at the candidate decision time and the original
input frequency, using the same 15-minute, three-row, 500 Hz follow-on rule.
The four outcomes distinguish both calls stable, only the ordinary call stable,
only the candidate call stable, and neither stable. The focal-excluded counts
remove exactly the input row when it would count in the common window.
Added-rename counts are available separately. Output gains and losses, lost
corrections, retargets, retiming, and reference unknowns each keep their own counts.
The pooled stability calculation and reference guards retain their existing
definitions. Paired counts describe archive agreement.

The exposed CW fallback comparison uses two complete, disabled-method
`repaired_off` captures for each of November 7 and 14, 2026. The candidate
uses a private copy of the CW reliability file with one sorted
`CALL 0.950` row for each normalized CW reporter absent from both original
tables. The copied pipeline file points to that asset. The evaluator verifies
the exact allowed table and path differences, the same source and executable,
frozen inputs and settings, and all terminal input IDs.

```powershell
rbn_replay.exe -study-weight-eval-plan weight-evaluation-plan.json `
  -study-weight-eval-freeze <plan-sha256> -study-weight-eval-out new-weight-evaluation
```

The plan binds the shared `disabled_method` file and `control_then_candidate`,
an ordered pair of capture plans. Each capture contains a `plan` file binding
and two ordered `reports` entries, each with its `complete` and `manifest`
bindings. A file binding holds its local path and SHA-256. The output contains
date and CW-specific counts, replay-output confidence glyph distributions,
split transitions, and a changed-decision stream. The final `COMPLETE.json`
binds the comparison, which binds the stream. Production fallback and
activation decisions require separate evidence.
See the [v10 results](call-correction-v2-v10-results.md) for the exposed
comparison and slot-boundary findings.
