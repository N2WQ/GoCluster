# Path Reliability

This directory owns path-reliability scoring, H3 grid mapping, decaying bucket storage, and the final class/glyph mapping used by telnet path display and PATH filters.

## Operator Summary

The main landing page [`../README.md`](../README.md) explains path reliability in operator language. This file records the implementation details behind that explanation.

## Data Sources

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
to `logging.propagation.dir`. VOACAP fallback outcomes are counted separately
as `voacap_closed`, `voacap_aligned`, `voacap_sparse_upgrade`, and
`voacap_open`. Native 160m darkness fallback emissions are counted as
`native160_closed`, `native160_low`, and `native160_unlikely`. Beacon paths also emit additive `beacon_rx`,
`beacon_rx_insufficient`, `beacon_rx_*` reason counters, and
`beacon_rx_voacap_*` fallback counters when the spot is marked `IsBeacon`.
When the VOACAP fallback is active, a separate `VOACAP fallback (5m)` line reports
stage counters such as `queued`, `success`, `cache_hit`, `no_current_hour`,
`delay_wait`, `queue_full`, `closed`, `closed_no_p50`,
`closed_with_sparse_p50`, `closed_with_sparse_p50_class_*`, `aligned`,
`open_no_p50`, `class_mismatch`, `sparse_upgrade`, `open_no_p50_rel`,
`rel_missing`, `rel_below_floor`, and `rel_multi_tier`. The path-prediction
counters are final emitted glyphs; the fallback line explains why cached VOACAP
work did or did not emit a glyph. The closed sparse-p50 counters show when
VOACAP emitted a closed glyph despite sparse observed p50 evidence and which
p50 class that evidence would have mapped to.
The `VOACAP p50 compare (5m)` log line checks the active provider's cache for
sufficient p50 predictions. For SondaML, a hit requires a current live
prediction for the exact grid centers. The line reports cache hit and miss
counts, class agreement, stronger or weaker effective SNR, closed forecast
versus p50 class, and absolute SNR-delta buckets. A miss only records the
counter. Beacon RX-only p50 results are outside this bidirectional comparison.
When sparse or no-p50 candidates are present, a separate `Sparse p50 VOACAP
(5m)` line reports the diagnostic split for those candidates without changing
glyph decisions: `no_p50`, `very_low_count`, `beacon_rx`, `non_beacon`,
`cache_miss_total`, `cache_hit`, `queued`, `delayed`, `inflight`,
`invalid_request`, `invalid_unsupported_band`, `invalid_empty_unknown_band`,
`invalid_user_grid`, `invalid_dx_grid`, `invalid_user_cell`, `invalid_dx_cell`,
`ssn_unavailable`, `no_current_hour`, `queue_full`, `not_running`, `disabled`,
`unavailable`, `closed`, `aligned`, `sparse_upgrade`, `open_rel_pass`,
`open_rel_fail`, `not_closed`, `rel_missing`, `rel_below_floor`, and
`rel_multi_tier`.
`sparse_p50_diagnostic_max_observation_count` only controls the diagnostic
very-low-count bucket and does not relax prediction gates or enqueue additional
VOACAP work.
When native 160m fallback evaluates insufficient 160m candidates, a separate
`Native 160m fallback (5m)` line reports candidate, emitted, class, not-dark,
unknown, display-disabled, endpoint daylight/twilight outcome counters,
`dark_le_closed`, and fixed civil-darkness threshold buckets. Native 160m
fallback is an opportunity proxy: it can emit only `CLOSED`, `LOW`, or
`UNLIKELY`, never replaces sufficient p50, and yields to usable current-hour
VOACAP. Endpoint daylight emits `CLOSED`; endpoint civil twilight emits
`UNLIKELY` when the geometry is known. With the shipped 6° cutoff, two
civil-dark endpoints lie in the same spherical cap and the entire shorter
great-circle arc stays in it. At the shipped fraction thresholds that yields
`LOW`. Arc evaluation still supplies `dNN` and aggregate darkness telemetry
and identifies unknown geometry, including near-antipodal paths. `CLOSED`
in this fallback is a solar-darkness proxy.

When `voacap_fallback.enabled` is true on Windows, insufficient bucket results
may start a delayed VOACAP lookup. Linux and other non-Windows builds log that
runtime VOACAP execution is unsupported and leave the fallback provider
disabled at startup. The lookup is nonblocking in the telnet path. Cached
VOACAP output stores one hourly record per parsed forecast hour for the
requested band. Each cached hour carries both raw directions: DX-to-user receive
and user-to-DX transmit. Lookup blends those directions with the same
`merge_receive_weight` and `merge_transmit_weight` used by p50, then subtracts
the request user's receive-side `SET NOISE` penalty from the receive leg.
The default forecast covers 24 UTC hours from the start of the hour in which
the worker begins the job. Its coverage and expiry remain fixed across reads,
failed replacements, and restarts. Each needed calendar month is run with the
native `TIME 1..24` card in both directions; the worker then selects the owned
absolute hours. A month or year crossing therefore uses four native runs rather
than two. VOACAP output hour `24` is normalized to UTC hour `0`. Runtime decks select
Method 20 below 7000 km and Method 30 at and above 7000 km from the same
Maidenhead grid-center endpoints written to the VOACAP circuit. Cached records
still reuse the existing fine path-cell granularity, so near-threshold method
reuse follows the same res-2 cache boundary as other VOACAP fallback data.
Lookup selects the record matching the current UTC hour and re-evaluates the
effective blended SNR against the request mode, so the first mode or noise
class to populate the cache does not decide later requests. If the effective
VOACAP SNR is at or below
`mode_thresholds.<mode>.closed`, the fallback can return the configured closed
glyph. Closed remains based on effective FT8-equivalent SNR50 and does not
require VOACAP REL. Otherwise, it can return a normal `HIGH`, `MEDIUM`, `LOW`,
or `UNLIKELY` glyph when sparse p50 and current-hour VOACAP map to the same
class. It can also emit a no-p50 open VOACAP glyph, or upgrade sparse p50 by
one class, only when the cached VOACAP class is open and the configured
request-SNR REL gate passes. For bidirectional forecasts, the retained REL gate
uses the lower of the receive and transmit REL values. REL is reliability of
VOACAP's configured request SNR, not a direct probability of the displayed
class. It never overrides a sufficient bucket p50 result. In GO rules, the
closed glyph is `PATH=CLOSED`. `PATH=UNLIKELY` does not match CLOSED; use
`PATH=UNLIKELY,CLOSED` to select both classes. CLOSED can come from SondaML, VOACAP, or
the native 160m fallback.
For beacon spots, transmit evidence is not applicable. Beacon p50 prediction
uses the DX-to-user receive leg only, applies the user's receive-noise penalty,
does not apply `reverse_hint_discount`, and uses
`beacon_min_observation_count` plus the derived receiver gate. If beacon p50 is
insufficient, VOACAP fallback classifies and REL-gates on the receive leg
instead of the bidirectional effective SNR. Display glyphs and PATH filters use
the same beacon RX-only result.
`SET DIAG PATH` may append a compact sparse VOACAP suffix to insufficient
diagnostics, such as `n0/u0|none|vdly` or `n2/u1|lown|vrel`. The suffix explains the
VOACAP state for sparse/no-p50 candidates: queued, delayed, inflight,
unsupported band, empty/unknown band, invalid user/DX grid, invalid user/DX
cell, missing SSN, no current-hour cache record, queue full, worker not running,
disabled, unavailable, REL/tier guard failure, or usable VOACAP that did not
classify the candidate closed.

The runtime solar input comes from NOAA SWPC `sunspot_report.json`, polled every
30 minutes by default. Within each validated observation report, the local index
is `10 * groups + spots`. Reports retain their timestamp, observatory and station
identity. Exact duplicate groups count once; competing stations at the same
timestamp and ambiguous/conflicting rows are refused. Region identifiers do not
identify unique groups. This is an interpretation of reported rows, not a promise
of a complete solar-disk count or official smoothed International SSN.

The floating-point EWMA uses actual elapsed observation time and the configured
half-life, default 48 hours. It retains full precision and rounds only the final
forecast SSN. There is no blend or flux conversion. Both `ssn_recent_flux_weight`
and the former `recompute_delta_percent` are retired and rejected. Cold start
replays usable observations oldest first. Repeated polls do not count observations
again. Corrections to already accepted timestamps remain deferred. Missing rows
are unavailable input, not SSN zero; explicit spotless encoding is not established.

Version-3 state at `voacap_fallback.ssn_state_path` preserves compatible count
continuity, the observation timestamp, EWMA and NOAA validators. Source, URL,
units, estimator/reduction policy and half-life identity must match. Old flux-v2
and old Wolf-v1 state, including their HTTP validators, are discarded. Missing,
incompatible or malformed state starts fresh after the applicable warning.
The state is bounded to 64 KiB. Do not share it between running processes.
The last accepted observation warns when its age reaches
`ssn_stale_after_seconds` (default 48 hours), including on unchanged or failed
polls. Poll success does not reset observation age. Warnings and recovery are
transition-based; the last good compatible solar input remains usable. Never-
observed input is missing immediately, with no invented age or startup timer.
On the first upgrade, a NOAA outage prevents new jobs until valid count input
arrives; existing valid forecasts can still serve through their original expiry.
See [ADR-0350](../docs/decisions/ADR-0350-voacap-observation-count-input.md).

Every change in rounded SSN makes requested forecasts eligible for replacement;
there is no percentage hold. Cache identity is the user cell, DX cell, band,
frequency, and direction. Each job freezes one coherent SSN/input snapshot at
dequeue and stores it with the forecast. A valid current-model forecast remains
usable while its replacement is prepared, even when its SSN differs. A request
in its final hour queues renewal without the initial warm-up, including when SSN
has not changed; ordinary failure cooldown still applies. Outside that final
hour, an SSN-driven ordinary refresh follows the normal delay. Cold ordinary
paths retain the configured delay (shipped default 600 seconds). Idle paths
create no jobs. Queue delays or failures can still leave a gap after expiry.
Valid generation-2 flux forecasts keep their original SFU provenance and expiry.
New count forecasts store explicit raw and smoothed count provenance. Changing
source without changing rounded SSN does not alone request replacement.

When VOACAP is active, the local console's **Path Predictions** pane shows the
current rounded input on its `VOACAP input` line. The pane also displays
`VOACAP cache: <cache> (C) / <delay> (D) / <inflight> (I) / <queue> (Q)` using
the existing in-memory fallback snapshot counters. A separate `VOACAP disk index`
line reports persisted-cache bookkeeping: metadata entries `(M)`, retention-heap entries `(R)`
and eligibility-heap entries `(E)`, plus `ready` and `dirty`. The three counts
converge to the same value, bounded by `max_cache_entries`, after a successful
operation. These are cached index counts, not a scan of disk or distinct paths.
`ready=false` means the database has not been certified; zero counts then do not
mean the database is empty. `dirty=true` means a failed or uncertain operation
requires recovery. `VOACAP disk index: n/a` means no store is attached.
`VOACAP input: SSN=<integer|n/a>; differs=<count|n/a>/<count> usable` compares
usable current-hour forecasts with the same captured solar input. Zero is a
valid SSN; `n/a` means unknown. The differing count is inventory, not queued work:
idle entries can differ without a replacement being requested. Worker lines
show current busy time, oldest waiting age, and completed cycle count/mean/max.
Busy time includes persistence. One bounded memory scan supplies the detailed
inventory per overview; these reads do not enqueue work or wait for disk I/O.
With no attached VOACAP provider, the pane uses the active fallback's details
or the unavailable VOACAP cache summary.
The separate live-cache campaign described in proposed
[ADR-0310](../docs/decisions/ADR-0310-live-forecast-cache-retention.md)
remains unaccepted: its later timing qualification was invalidated by short
refresh batches. That historical campaign does not qualify the flux/daily-window
change. See the [execution record](../docs/voacap-live-cache-execution.md);
no performance pass follows from functional correctness alone.
Completed VOACAP hourly forecast-window records persist separately in the
per-node Pebble DB at `voacap_fallback.forecast_cache_db_path`. Startup hydrates
only valid current-model records with their original coverage, expiry, and a
represented current UTC hour. A different current SSN does not invalidate an
otherwise usable restored record. Hydrated records become ordinary memory
cache hits; they are not given a new lifetime. The default lifetime is 24 hours
from the job's original starting hour (`cache_ttl_seconds: 86400`). Stale or
malformed records are pruned.
Model-generation-1 predictions are retired because the former native CIRCUIT
layout could send the wrong receiver longitude. They are never served, even if
deletion fails. Valid unexpired recognized legacy keys may seed one-time
immediate ordinary admission in the existing bounded delay map. These markers
are recognized using the confirmed original eight-hour window and eight-hour
cache lifetime. They hold no old predictions and enqueue nothing at startup. Successful queue
admission consumes the marker; queue-full leaves it available. Lost or evicted
markers and missing caches use normal warm-up. Brief rebuild gaps remain
possible. See ADR-0347 and TSR-0131.
When the persisted cache exceeds its capacity, it retains the newest storage
timestamps. Equal timestamps retain the lowest canonical cache keys; refreshing
an entry at the same timestamp gives it no extra retention priority. This
ordering applies to disk pruning and restart hydration, not live-memory eviction.
Ordinary completions maintain bounded metadata and two coupled indexed heaps;
they do not decode or sort unrelated persisted forecasts. Startup, recovery,
configuration/generation changes and backward clock movement rebuild from disk
with capacity-bounded candidates and 256-key prune batches. Replacement and its
ordinary removals share one atomic batch. Failed or uncertain disk operations discard
index trust; the next operation repairs from actual disk contents. Live memory
publication and waiter notification still precede warning-only persistence,
and shutdown waits for persistence before closing the database. See ADR-0304.

`SHOW PROP <call|prefix|grid> [band] [mode]` exposes the active fallback's
hourly point-to-point outlook from the user's grid to the target (SondaML,
`prop_prior_fallback`, in the shipped configuration, or Windows `voacap_fallback`
when selected). Existing private configurations do not switch automatically.
If neither forecast is enabled, `SHOW PROP` reports that the fallback is disabled.
Omitted mode defaults to CW. With `prop_prior_fallback`, single-band and all-band
requests compute on demand in pure Go on Windows and Linux (`engine=propprior`
in the header, omitting `ssn=`). Each band uses the weather available when
requested for its hourly outlook. The bounded reciprocal cache is for live
spot ratings and uses both exact grid centers. Sufficient-observation p50
diagnostics can compare against an exact prediction already cached by a live
rating. See [ADR-0393](../docs/decisions/ADR-0393-sondaml-live-cache-isolation.md).
Per-mode translation offsets (`mode_snr_offsets_db`), separate beacon offsets
(`beacon_snr_offset_db`), and quiet-baseline Option R3 `REL` evaluation against
`mode_thresholds.<mode>.unlikely` (falling back to `req_snr_db`) are applied
outside the reciprocal cache across live fallback, `SHOW PROP`, and `p50`
comparison. See [ADR-0402](../docs/decisions/ADR-0402-sondaml-mode-offsets-and-option-r3-rel.md).
With legacy `voacap_fallback`, empty or
partial single-band lookups enqueue an immediate refresh through the VOACAP
worker and wait up to `voacap_fallback.show_prop_wait_milliseconds`; all-band
requests show cached rows while refreshing missing or partial bands in the
background, reporting `ssn=` (or `ssn=mixed`). Rows start at the current UTC
hour and cover the configured `forecast_hours` horizon; only rows whose `REL`
prediction is `HIGH`, `MEDIUM`, or `LOW` are displayed. The displayed `RX` glyph
is DX-to-user after the requesting user's receive-noise penalty, `TX` is
user-to-DX, `EFF` is the configured receive/transmit merge glyph, and `REL` is
the configured path class for the requested mode and merged path. Bucket p50
remains internal to the live glyph decision and is not shown in this command.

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
path evidence and the DX-to-user VOACAP fallback leg at prediction time.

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
- configured `glyph_symbols.closed` for `CLOSED` fallback when SondaML or VOACAP predicts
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

When `prop_prior_fallback.bayesian_fusion.enabled` is true and a sparse path has fresh live evidence (`SourceInsufficient` with `HasP50`) plus a finite positive `PriorSigmaDB`, `BayesianFuse` computes a zero-allocation conjugate Gaussian posterior combining the SondaML prior `(mu_0, sigma_0)` with the sparse live `p50` weighted by receiver-diversity-adjusted decayed admitted units (`ObservedRecentSupport.ActiveUnits()`, `R = max(1, ReceiverCount)`). Well-observed `SourceCombined` paths remain 100% pure live, and `!HasP50` paths remain on prior-only rules. See ADR-0408.

## Solar Overrides

The predictor itself returns the normal class and glyph. Optional `R` and `G` solar-weather overrides are applied later by the telnet layer.

For user-facing behavior, see [`../README.md`](../README.md) and [`../telnet/README.md`](../telnet/README.md).
