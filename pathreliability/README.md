# Path Reliability

This directory owns path-reliability scoring, H3 grid mapping, decaying bucket storage, and the final class/glyph mapping used by telnet path display and PATH filters.

## Operator Summary

The main landing page [`../README.md`](../README.md) explains path reliability in operator language. This file records the implementation details behind that explanation.

## Data Sources

The optional [CW agreement method](../docs/decisions/ADR-0423-cw-agreement.md)
adds a bounded CW store alongside the shared store. Both production ingestion
routes must preserve the mode via `UpdateModeWithReceiverHash`. The older
bucket-only API cannot distinguish modes. Select evidence before fallback
and call `ApplyCWAgreement` once with the original live result and the
unrounded final signal. The selected median and posterior retain their
numeric meaning. The final class and glyph drive PATH filtering and display.
The general class thresholds below continue to apply to measured reports.

The predictor accepts only these ingest modes:

- `FT8`
- `FT4`
- `CW`
- `RTTY`
- `PSK`
- `WSPR`

`USB` and `LSB` are display-only. They can be classified with their own thresholds, but `BucketForIngest(...)` does not ingest them into path buckets.

Path-only PSKReporter modes, such as `WSPR`, can update the predictor without entering the normal dedup, archive, telnet, or peer paths.

## Storage Maintenance

The store retains per-shard growth peaks. Existing minute stale purging and
hourly compaction can rebuild map backing storage after substantial contraction,
including contraction spread across individually small shards. Maintenance
rechecks each shard under its lock and preserves the live bucket pointers.
It does not change active predictions or bucket contents. See ADR-0305.

### Local Performance Evidence

The owner accepted S4's unresolved performance risk under Approved v4, and its
retained safety checks passed before the local checkpoint. ADR-0306 records the
full-key selector and exception. The [first-wave execution record](../docs/path-reliability-first-wave-execution.md)
separates accepted slices, failed comparisons and diagnostic results. Do not use
contention-profile improvements to claim that a serial tail guard passed or
that production CPU fell.

Failed timing observations remain failed, and unrun comparisons remain unrun.
S4's remaining timing campaign and final matched profiles are deferred until
assessment after S5-S7. Correctness, race, memory, lifecycle and hourly-cadence
checks remain required; S5-S7 retain their own performance/resource gates.

The approved S4 measurement repair uses `testsupport.RunFixedBenchmark` with
explicit `-test.benchtime=1x`, a live outer test deadline and one complete fixed
workload. The supplied clock uses a primed `testing.B.Elapsed` domain. All role,
queue and maintenance owners must cancel and join before that domain ends;
benchmark cleanup cancellation cannot replace cancel-before-join defers.
Ordinary correctness tests and the real-cadence soak retain their original
clock domain. Never combine samples from these measurement protocols.

Use the existing stable native Windows test paths and shared runner lock for
these opt-in runs. No firewall rule change is part of qualification. The
measurement mechanism and remaining uncertainty are recorded in
[TSR-0097](../docs/troubleshooting/TSR-0097-path-sharding-measurement-clock.md).

## Grid To H3 Mapping

The implementation converts a Maidenhead grid to the center of the represented area:

- 4-character grid: center of the `2 x 1` degree square
- 6-character grid: center of the finer subsquare

That point is mapped into:

- H3 resolution 2 for fine cells
- H3 resolution 1 for coarse cells

The runtime uses stable `uint16` proxy IDs built from the precomputed H3
tables in [`../data/h3`](../data/h3). If a spot's grid is invalid, the cell
becomes invalid and prediction can fall back to insufficient. Every live startup
requires both tables, including when prediction is disabled, because GRID,
NEARBY and CustomSCP also use these mappings. Replay requires them when its
CustomSCP owner is enabled. Missing, unreadable, malformed or wrong-sized tables
fail startup with all detected table errors reported. Startup reads each input once,
bounded to its expected bytes plus one, and builds from those captured cells;
it never generates or rewrites tables. Relative paths use the process working
directory. Validation runs on every invocation; process mappings initialize
once and cannot reload from a second directory. Prediction disabled still
disables ingestion, maintenance, display and SHOW PROP. See
[ADR-0344](../docs/decisions/ADR-0344-required-shared-geography.md).

Spot hydration reuses grid-to-cell conversions through a fixed-size lookup.
The per-spot fields still take precedence. A lookup miss computes the requested
resolution from the startup-owned mappings. The system log reports cumulative
`H3 grid lookup` counts for hits, misses, and bypasses at the regular stats
interval. For two samples from the same process, divide the change in hits by
the change in hits plus misses to measure reuse among attempted lookups.
Including bypasses in the denominator measures reuse across all requests that
reach the lookup boundary. Inputs outside the lookup's four- or six-character
grammar, including empty grids that reach it, bypass it and use the original
encoder. New live locators are limited to six characters before hydration.
A restart starts the counters
and the lookup from empty. See
[ADR-0398](../docs/decisions/ADR-0398-bounded-spot-grid-h3-lookup.md).

## FT8-Equivalent Conversion

Every accepted report is normalized to an FT8-equivalent dB value before entering the store.

The shipped config in [`../data/config/path_reliability.yaml`](../data/config/path_reliability.yaml) currently sets:

- `FT4: 0`
- `CW: -7`
- `RTTY: -7`
- `PSK: -19`
- `WSPR: 0`

After that conversion, the predictor stores the pre-clamp FT8-equivalent dB
value in fixed histogram bins. Active glyphs and PATH filters use the selected
p50 bin, so out-of-range observations remain visible as underflow or overflow
bins instead of being collapsed into one aggregate value.

## Report Timestamp Admission

Update callers provide `ObservationTimes` with separate source observation and
path-ingestion arrival. Arrival is required; a missing observation uses arrival.
Future observations up to 120 seconds ahead, inclusively, are clamped to arrival.
Larger future offsets are rejected from path learning and report metrics while
other applicable spot processing continues. The comparison uses full timestamp
precision; bucket accounting retains Unix-second resolution. `Spot.Time` is not
rewritten. Original report weights must be finite and positive before a beacon
weight limit is applied.

`ReportAdmission.Accepted()` describes input validation, independently of bucket
eligibility or receiver-cap admission. Its effective observation is authoritative
for path-report metrics. `Path admission (5m)` reports bounded interval counters
`future_clamped`, `rejected_time`, and `rejected_weight`; a report updating both
fine and coarse buckets is counted once. The console's Ingest page `T` counter
records timestamp drops. Hourly report-window rewinding on ordinary late reports
remains a separate, deferred issue.

The accepted accounting contract and staged implementation are recorded in
[`ADR-0300`](../docs/decisions/ADR-0300-path-observation-time-accounting.md) and
[`TSR-0092`](../docs/troubleshooting/TSR-0092-path-timestamp-accounting.md).

## Bucket Storage

The predictor stores directional buckets keyed by:

- receiver cell
- sender cell
- band
- fine or coarse resolution

Each bucket stores:

- accumulated weight
- raw observation count
- recent raw usable report units, aged independently of signal mass
- capped receiver-attributed weight and effective observation count
- one fixed SNR histogram for the active p50 scoring lane
- fixed receiver contribution slots
- monotonic accounting reference and separate newest effective observation time

Updates age existing state to `R = max(previous reference, arrival)` using the
band's half-life. Incoming weight and effective count are aged from the validated
observation to that same R, including when the report arrived late. Advancing R
does not advance the newest observation.
The raw observation count is not decayed; it is a bounded diagnostic count of
eligible valid reports, including cap-rejected and numerically unusable reports.
Recent raw usable support increments only after raw numerical admission. One
fresh usable report adds one unit even with signal weight 0.01. Numerical
rejection adds zero; later cap rejection retains that raw unit. A 25% admitted
report adds one raw unit and 0.25 admitted units. Aging reduces both quantities.
Representable increments still count when histogram addition rounds them away.
Capped
receiver-attributed count is a decayed effective count, aligned with capped
weight in enforce mode, so old receiver evidence fades and makes room for newer
evidence.

Receiver contribution caps are bucket-owned and bounded by the bucket itself:
fine buckets track up to `receiver_fine_slots` identities and coarse buckets
track up to `receiver_coarse_slots` identities. The checked-in values are `6`
and `12`. One receiver can add at most `receiver_max_effective_count` decayed
effective observations and `receiver_max_effective_weight: 8.0` decayed
effective weight to a bucket's capped trust evidence. When a new report has
only partial remaining count or weight capacity, capped weight receives the
same fraction, and the active histogram receives that fraction when `enforce`
mode makes capped evidence the active p50 lane. When the slot set is full, the
weakest/oldest slot is reused; this is an approximation, not an unbounded exact
unique-receiver set.

Admission uses one fraction against the aged receiver's remaining count and
weight room: `min(1, count room / incoming aged count, weight room / incoming
aged weight)`. The same fraction scales capped weight, effective count, and the
active capped histogram. Arrival-order dependence remains an explicit
approximation.

Weighted incoming mass and cap-scaled mass must be positive and finite at
float32 histogram precision, with safe prospective writes. Representable
increments can be admitted even if addition rounds them away. Unusable raw
mass cannot allocate or replace a receiver; count and newest observation remain.
Usable raw mass survives cap-only underflow. Complete weighted products are
formed before rounding; an underflowed unit factor alone does not prove that
its weighted mass is absent.

`receiver_contribution_mode` controls how capped evidence is used:

- `shadow`: use raw selected evidence for active p50 glyphs and PATH filters,
  but expose whether the configured cap would have blocked the prediction.
- `enforce`: use recent cap-admitted reports for the support floor, plus capped
  receiver diversity and capped weight for receiver-cap trust gates.
- `off`: disable capped tracking and use raw evidence only.

The global `min_observation_count` is a recent report-support floor: raw usable
units in off/shadow, cap-admitted units in enforce. Compare fractional units
before directional display weights or the single-direction discount, without
integer rounding, epsilon promotion or lifetime-count fallback. Twenty-one
fresh unit reports meet 21; after one half-life 10.5 no longer do. Zero means zero.
Admitted support is explicitly unavailable while cap tracking is off.

The `cap_limited` counter and optional `/c` and `/rx` diagnostics indicate
evidence reduced by the receiver-cap lane, including usable reports without
a receiver identity. They compare raw usable with admitted report units at
the same sampling time, before rounding, and also compare signal weight. A
reduction must exceed `1e-9` on either comparison. Ageing alone leaves the
flag clear. The support and receiver-diversity gates use their own checks.
Group `cap_limited` windows by diagnostic version when analysing a deployment.

Receiver concentration is checked by a separate derived gate:
the selected capped evidence must include at least
`ceil(min_observation_count / receiver_max_effective_count)` live attributed
receiver identities, capped by the selected physical populations' capacity.
Each tracked hash needs at least one accepted aged report unit. Sum the same
hash across distinct selected populations before qualification: 0.6+0.6 counts
as one receiver; shared 0.6 counts as none. Do not infer diversity from weight.
Slot rotation remains an approximation; report volume is not independent
samples or calibrated confidence. This keeps the
sample floor and receiver-diversity floor debuggable as separate causes.

The store retains one fixed SNR histogram per bucket for the active p50 lane.
In `off` and `shadow` mode that lane is raw selected evidence. In `enforce`
mode that lane is capped receiver-attributed evidence. Updates touch only the
selected bin unless time has advanced, and p50 scans the fixed array. Raw and
capped counts/weights remain separately retained for sample floors,
receiver-diversity gates, and `SET DIAG PATH`; the inactive histogram lane is
not retained during normal operation.

The SNR bins are fixed in code: `< -24`, one-dB bins from `-24..-23` through
`23..24`, and `>= 24`. Finite bins use their midpoint as the displayed p50
representative; underflow displays as `-24` and overflow displays as `24`.
When an exact 50/50 median boundary falls between two non-empty bins, p50 uses
the average of the two bin representatives so balanced bimodal evidence maps to
the typical middle rather than always choosing the weaker bin.

Sampling captures candidate values and receiver slots under their shard locks,
then evaluates all candidates at `T = max(query, captured references)`: four for
normal prediction, two for beacon receive-only prediction and public lookup.
Mass, effective counts, histogram decay, diversity, freshness, and expiry use T.
This ensures time coherence without an atomic event snapshot across buckets.
`Result.HasObservedSamplingTime` and `ObservedSamplingUnix` expose T;
`ObservedDistributionAvailable` describes the observed distribution independently
of any later synthetic fallback. Epoch zero is a valid time. If a needed
distribution becomes unsafe or entirely loses representable bins, the whole
observed median is unavailable; diagnostics remain available.

Directional bins retain their float32 materialization boundaries. Production
computes the final median once, before output count/weight/receiver floors.
The restored v6 candidate validates every bin before selection, compares one
or two occupied bins directly, and uses float64 sums for larger histograms only
when `24 + D + ceil(log2(n)) <= 53` certifies exact totals and prefixes. Here
`n` counts positive bins and `D` is their binary32 quantum-shift span, with
shift `max(E-1, 0)` for encoded exponent `E`. Other distributions use exact
integer arithmetic: five stack-local 64-bit words cover the full binary32
range. Selection compares twice the cumulative mass with the total; only true
equality interpolates between occupied representatives. Test-only distribution
probes also calculate individual quantiles. Earlier decay, shift and merge
rounding remain approximations.

`BenchmarkMedianSpeedPrimary`, `BenchmarkMedianSpeedFallbackMix` and
`BenchmarkMedianSpeedRuntime` exercise normal/beacon predictions and all
receiver modes with ingestion-backed synthetic fixtures. Preflights check final
materialized bins, rational-oracle outputs, allocations and retained owners.
Their input frequencies do not represent measured production traffic.
Primary/mix runs require a fixed iteration count divisible by their 12/30-call
cycles; use `-test.benchtime=600000x` and `-test.cpu=4` with a saved native test
binary. Default time-based calibration does not preserve those call fractions.
[TSR-0094](../docs/troubleshooting/TSR-0094-path-median-speed-retention.md)
records the failed v6 retention gate and its comparison method. The owner
subsequently requested restoration of that same candidate on `path_relia` for
long-running whole-cluster profiling. Restoration does not establish a cluster
CPU improvement.

Storewide reports discover their common reference during a provisional scan.
They publish it only if all references fit; otherwise they retry once at the
latest encountered reference. Continued advancement makes the attempt
unavailable. Cached counts preserve their prior date and values on failure;
`StatsSnapshot` copies totals and bands from one publication. Scratch and cache
storage are bounded by band count, with no per-bucket scan history.

The overview reads total and band counts from that one publication and shows
its UTC date. Before a publication exists it shows unavailable; a failed refresh
keeps the earlier dated numbers visibly marked unavailable/cached. Five-minute
`Path buckets`, `Path weight dist`, and `Path ge10 variance` lines carry
`available`, `has_asof`, and `asof_unix`. Epoch zero is valid when `has_asof=true`.
Available weight snapshots include every configured band, including known zeros.
The logger's one-hour variance window accepts only advancing available sample
references; repeated, older, or unavailable samples add no observation.

The offline propagation report requires complete count/weight pairs from one
emission at the same available reference. It groups them by that reference's
UTC date/hour and deduplicates equal references per band, rather than treating
log time as a new observation. The last complete pair in input encounter order
replaces that band's prior pair; missing, malformed or unavailable repeats
preserve earlier valid evidence. Complete known zeros replace prior values.
Variance follows the same per-band rule and requires `deg=1` exactly when
`max=0`; contradictory flags are unavailable evidence.
Historical metadata-free logs retain their emission-time and zero-weight
assumptions. Observed sampling metadata survives fallback replacement, while
request/reuse, forecast, and solar clocks retain their existing purposes.
Report JSON carries `ge10_variance_available`: when false, its variance bounds
are placeholders and do not support a zero-variance or degeneracy conclusion.

Five-minute propagation logs split insufficient path prediction outcomes into
`no_sample`, `low_count`, `low_receiver`, `low_weight`, and `stale`.
`low_count` maps to the recent usable/admitted report floor; `low_receiver` maps to
the receiver-diversity gate in enforce evaluation; `low_weight`
maps to the decayed effective weight floor. These aggregate lines are written
to `logging.propagation.dir`. Native 160m fallback reports its own
closed, low and unlikely outcomes. SondaML is the shipped HF prior; eligible
sparse live p50 can be fused with that prior, while well-observed live paths
remain live. `SET DIAG PATH` identifies fusion with `ppbay` or `ppbayc` (and
`b`-prefixed beacon receive-only variants). A blank is not proof of closure.

The embedded SondaML model is FR. Each prediction uses one set of
weights for the whole path, with v4.4 retained for requests outside the
[FR domain](../docs/decisions/ADR-0464-sondaml-fr.md). This includes the model
used by the eligible sparse 160 m CW blend. Existing live evidence and
mode rules still determine whether the model contributes.

Runtime VOACAP has been removed. An enabled legacy `voacap_fallback` mapping
fails configuration; a disabled mapping is ignored with a warning. Historical
VOACAP decisions and measurements remain in the decision records.

`SHOW PROP <call|prefix|grid> [band] [mode]` uses the enabled SondaML prior
for the configured HF outlook horizon (24 hours in the shipped config),
with CW as the default mode. `OutlookBands` prepends 160m to the configured
bands. `OutlookCenterFrequencyMHz` uses 1.836 MHz for every mode on 160m,
independent of the live CW blend. Keep the nine slots for ordinary live
fallback separate. See [ADR-0465](../docs/decisions/ADR-0465-sondaml-160m-outlook.md).
The outlook computes on demand
(the JSON record reports `"engine":"propprior"`); its reciprocal live-spot
cache is separate.
See [ADR-0393](../docs/decisions/ADR-0393-sondaml-live-cache-isolation.md).
Outlook rows use `SpaceWeatherStore.EvaluateOutlook`: each input relaxes from
its last observation toward its long-term mean at its measured rate. See
[ADR-0426](../docs/decisions/ADR-0426-show-prop-projected-space-weather.md).
Configured mode and beacon SNR offsets and the request-SNR reliability gate
apply outside that cache. `SHOW PROP` reports the receive, transmit and merged
classes for the requested mode; it does not display the live bucket p50.
See [ADR-0402](../docs/decisions/ADR-0402-sondaml-mode-offsets-and-option-r3-rel.md).
The native 160m fallback remains a solar-darkness opportunity proxy and does
not predict SNR or emit HIGH or MEDIUM.

`cw160_blend.go` rates ordinary 160m CW paths before that fallback when the
selected evidence is below the shared floor, has a usable median and holds a
recent CW report. Each bucket records the time of its newest CW report whose
level entered the active distribution. The blend has its own observation spread
and a fixed 4,096-entry model cache, so SHOW PROP and HF ratings are unaffected.
See [ADR-0453](../docs/decisions/ADR-0453-160m-cw-sparse-blend.md).

The outlook prints a band x hour grid of merged classes with `.` for closed
hours. With one band, `Hear` is the DX-to-user receive leg after the user's
noise penalty, `Heard` is user-to-DX and `Both` is the configured
receive/transmit merge. Every hour is shown; the live p50 is not. See
[ADR-0427](../docs/decisions/ADR-0427-show-prop-grid-and-machine-record.md). Mode and beacon offsets and REL gates are
separate from the reciprocal live cache; SHOW PROP does not populate that cache.
See [ADR-0402](../docs/decisions/ADR-0402-sondaml-mode-offsets-and-option-r3-rel.md).

Beacon prediction uses the DX-to-user receive leg and its own report floor and
receiver-diversity gate. Display and PATH filtering use that receive-only result.
The native 160m fallback yields CLOSED for endpoint daylight, UNLIKELY for
endpoint civil twilight, and can yield LOW for a dark path; unknown geometry
remains insufficient. Its `n160c` / `n160` diagnostic carries endpoint and
darkness details; beacon receive-only variants start with `b`.

Prior-only diagnostics use `ppcap`, `ppaln`, `ppup`, and `ppop` for closed,
aligned, gated sparse upgrade, and gated no-p50 open results; beacon variants
start with `b`. The `Path predictions (5m)` counters retain `voacap_*` names
for report compatibility and additionally record `bayesian_fused`,
`bayesian_closed` and `cw160_blend`. Existing `Sparse p50 VOACAP (5m)` and `VOACAP p50 compare
(5m)` names are diagnostic labels, not evidence that runtime VOACAP is active.
The p50 comparison checks an exact live-cache entry; SHOW PROP does not fill it.
`Native 160m fallback (5m)` separately reports candidates and emitted classes,
endpoint outcomes and darkness buckets. In GO filters, CLOSED is distinct from
UNLIKELY; use `PATH=UNLIKELY,CLOSED` to select both.

The shipped config currently uses:

- half-lives ranging from `600s` on `160m` and `80m` down to `240s` on `12m`, `10m`, and `6m`
- `stale_after_half_life_multiplier: 3`
- `stale_after_seconds: 1800` as the fallback purge window
- `max_prediction_age_half_life_multiplier: 1.5` as a display/filter freshness gate
- `receiver_contribution_mode: enforce`
- `receiver_fine_slots: 6`
- `receiver_coarse_slots: 12`
- `receiver_max_effective_count: 8` decayed effective observations per receiver
- `receiver_max_effective_weight: 8.0`

## Sample Selection And Merge

Prediction uses two directions:

- receive sample: DX to user
- transmit sample: user to DX

A query captures each unique physical bucket once at one common accounting
reference, including references ahead of the request clock. Ordinary paths use
fine resolution only when both distinct directions are present, fresh, and
meet `fine_only_weight` (20, inclusive) in active signal weight. Otherwise they
use available coarse directions. A missing coarse direction is not filled with
fine evidence. Only when all coarse evidence is missing, expired or prediction-
stale may fresh fine evidence supply a hint below that threshold.

Fine and coarse populations are never added together. Their H3 mappings are
independent, so containment cannot be assumed. `min_fine_weight` remains a
required positive configuration value and lower bound for normalization of
`fine_only_weight`; it no longer directly shapes a blend.

Freshness is checked before selection using the common reference and newest
observation: age must be at most
`ceil(band_half_life * max_prediction_age_half_life_multiplier)`. Equality is
fresh (540 seconds on shipped 20m; 541 is stale). Zero disables this prediction
gate, while store aging and expiry remain active. Unselected stale evidence
cannot spoil a fresh chosen layer. Expired counts and signal mass are excluded; captured references still
participate in the common sampling time.

Availability is separate from distribution usability. Fresh count-only or
corrupt coarse evidence blocks a fine retry. A required selected distribution
that is empty, corrupt or numerically unusable produces INSUFFICIENT; it cannot
silently become a surviving-direction median. Excluded bad evidence does not
poison the selected layer.

A shared physical population is counted once as a receive hint: receive noise
is applied once, and ordinary signal weight and histogram mass receive the
single-direction discount once. Beacon receive-only evidence has no such
discount. Receiver identities shared by distinct selected populations count
once; configured capacity remains per distinct contributing bucket. This
regional SNR summary makes no QSO-probability or independent-sample claim.

The shipped config currently uses:

- `min_effective_weight: 0.5`
- `min_observation_count: 21`
- `beacon_min_observation_count: 11`
- `min_fine_weight: 5`
- `fine_only_weight: 20`
- `reverse_hint_discount: 0.5`
- `merge_receive_weight: 0.6`
- `merge_transmit_weight: 0.4`

With two directions, the 0.6 and 0.4 coefficients scale histogram mass before
taking the combined median. The direction with more retained report mass can
have more influence. For one direction, `reverse_hint_discount` scales weight
and histogram mass without imposing a dB penalty. Beacons use only the receive
leg without the discount. `beacon_weight_cap` limits one incoming report's
weight. The shipped 1.0 limit equals the weight used by current ingest.

Telnet users can set a stricter personal observation floor with
`SET PATHSAMPLES <count>`. That setting is applied as
`max(min_observation_count, user setting)` and cannot lower the cluster default.
This floor uses recent usable/admitted report units for the configured mode.
In enforce mode, receiver concentration is evaluated separately from this user
sample floor.
For beacon spots, the session floor is
`max(beacon_min_observation_count, user setting)`, while receiver diversity is
derived from the configured beacon floor.

The receive-side noise table is resolved only by `SET NOISE` class. The same
location penalty applies on every band and is subtracted from DX-to-user p50
path evidence and the DX-to-user prior fallback leg at prediction time.

| Class | Quiet | Rural | Suburban | Urban | Industrial |
| --- | ---: | ---: | ---: | ---: | ---: |
| Penalty dB | 0 | 4 | 12 | 17 | 20 |

Reports at or above +24 dB share one overflow bin and shift from +24 dB. With
the shipped settings, the highest receive-only p50 is +7.5 dB for URBAN and
+4.5 dB for INDUSTRIAL. That limits USB/LSB to MEDIUM and LOW respectively,
and limits INDUSTRIAL PSK to MEDIUM. Transmit evidence can raise the result
when both directions are available.

## Class Mapping

Prediction returns either:

- `HIGH`
- `MEDIUM`
- `LOW`
- `UNLIKELY`
- `INSUFFICIENT`

`INSUFFICIENT` is returned when there is no usable sample, selected evidence is
too old for the freshness gate, selected recent report support is below
`min_observation_count`, receiver diversity is too low under enforce/candidate
cap evaluation, or the merged effective weight stays below
`min_effective_weight`.

The shipped glyph symbols are:

- `>` for `HIGH`
- `=` for `MEDIUM`
- `<` for `LOW`
- `-` for `UNLIKELY`
- space for `INSUFFICIENT`
- configured `glyph_symbols.closed` for `CLOSED` fallback when SondaML or the native 160m fallback estimates
  closed SNR or native 160m fallback emits the low-darkness solar proxy bucket

For observed p50, any score below LOW maps to UNLIKELY. The `unlikely`
setting remains required for configuration and is checked for threshold
ordering. The table shows shipped configuration values.

| Mode | High | Medium | Low | Unlikely (config) | Closed |
| --- | ---: | ---: | ---: | ---: | ---: |
| FT8 | -13 | -17 | -21 | -24 | -29 |
| FT4 | -5 | -10 | -14 | -17 | -22 |
| CW | -1 | -6 | -10 | -14 | -19 |
| RTTY | -1 | -6 | -10 | -14 | -19 |
| PSK | 5 | 0 | -4 | -7 | -12 |
| USB | 10 | 5 | 0 | -5 | -10 |
| LSB | 10 | 5 | 0 | -5 | -10 |

## Config Ownership

Runtime path reliability settings are owned by [`../data/config/path_reliability.yaml`](../data/config/path_reliability.yaml). Startup loads that file through the central config registry and fails if required settings are missing or malformed.

`DefaultConfig()` remains a package-local test/helper baseline for constructing in-memory fixtures. It is not a runtime fallback, and production behavior should be documented from YAML.

## Config Boundary

`enabled`, `display_enabled`, `glyph_symbols`, `allowed_bands`,
`min_observation_count`, and `receiver_contribution_mode` are operator policy.
Half-lives, stale/freshness multipliers, effective weight, geographic selection, directional merge,
reverse discount, mode thresholds, mode offsets, and noise tables are algorithm
calibration; do not retune them under normal operation without validation and
decision-memory handling.

## Sparse-Path Bayesian Fusion

When `prop_prior_fallback.bayesian_fusion.enabled` is true and a sparse path has fresh live evidence (`SourceInsufficient` with `HasP50`) plus a finite positive `PriorSigmaDB`, `BayesianFuse` computes a zero-allocation conjugate Gaussian posterior combining the SondaML prior `(mu_0, sigma_0)` with the sparse live `p50` weighted by receiver-diversity-adjusted decayed support (`ObservedRecentSupport.ActiveUnits()`, `R = max(1, ReceiverCount)`): cap-admitted units in enforce mode, raw usable units in off/shadow. Well-observed `SourceCombined` paths remain 100% pure live, and `!HasP50` paths remain on prior-only rules. See ADR-0408.

## Solar Overrides

The predictor itself returns the normal class and glyph. Optional `R` and `G` solar-weather overrides are applied later by the telnet layer.

For user-facing behavior, see [`../README.md`](../README.md) and [`../telnet/README.md`](../telnet/README.md).
