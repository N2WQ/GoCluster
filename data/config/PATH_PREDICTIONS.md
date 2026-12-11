# Understanding Path Predictions

## What Are Path Predictions?

When you connect to the cluster, you'll notice a single character appearing next to each spot. This character is a **path prediction glyph** - it's the cluster's educated guess about how good the radio path is between you and the DX station, based on real propagation data collected from thousands of stations worldwide.

Recent reports contribute observed path evidence. When evidence is insufficient,
the configured forecast may provide a rating. These are estimates; a favorable
rating does not guarantee a contact.

## The Glyphs Explained

Here's what each symbol means:

- **`>`** (greater-than) = **High** - Favorable estimated path.
- **`=`** (equals) = **Medium** - Workable estimated path.
- **`<`** (less-than) = **Low** - Weak path. It'll take patience, but it's possible.
- **`-`** (dash) = **Unlikely** - Very difficult path. Marginal conditions, but don't rule it out completely.
- **configured closed glyph** = **Closed** - The configured SondaML or VOACAP fallback predicts
  the current UTC hour is at or below the closed threshold, or native 160m
  fallback emits the low-darkness solar proxy bucket.
- **` `** (space) = **Insufficient data** - The system doesn't have enough information yet to make a prediction.

These symbols are mode-specific, meaning the same path might show `>` for FT8 but `=` for CW, because the thresholds are calibrated differently for each mode's sensitivity.

## How It Actually Works

### The Data Collection

Every time someone decodes a digital signal (FT8, FT4, CW from RBN, PSK, WSPR), the system captures:
- Who transmitted (and their grid square)
- Who received it (and their grid square)
- What band
- The signal strength (SNR)

All of these get normalized to "FT8-equivalent" values so CW, PSK, and other modes can be compared on the same scale. For example, a CW signal at -10 dB gets adjusted because CW decoding works at different SNR levels than FT8.

### Report Timestamps

Path learning validates each report against arrival at the path-ingestion
boundary. A missing observation time uses arrival. A timestamp up to 120 seconds
ahead is clamped to arrival; a larger future offset is excluded from learning
and path-report metrics. The original spot timestamp and other applicable spot
processing are preserved. Operators can check `Path admission (5m)` for
`future_clamped`, `rejected_time`, and `rejected_weight` interval counts. The
`T` count on the console's Ingest page means timestamp drops. This limit is a fixed
admission policy, not a new YAML setting.

Reports age from their validated observation time. A late report can add aged
evidence without making the newest observation appear more recent. Raw report
counts include validated reports that receiver caps or numerical limits exclude
from usable mass; counts alone do not establish a usable prediction.

The overview dates its path counts and marks a failed refresh as unavailable
with cached values. Five-minute path bucket, weight, and variance logs include
`available`, `has_asof`, and `asof_unix`. An available zero is a measurement;
unavailable data is omitted from quantitative propagation summaries. Modern
summaries use the recorded UTC sample time and matching count/weight pairs;
older logs retain their historical log-time assumptions. Repeated or older
sample times do not add observations to the live one-hour variance window.
Offline summaries deduplicate repeated references per band. The last complete
pair in input order replaces that band's values; incomplete or unavailable
repeats preserve earlier valid values, and complete zeros replace them.
Variance behaves similarly and rejects a degeneracy flag that disagrees with
whether its maximum is zero.
The observed sample can be later than the request when stored evidence already
has a later accounting reference. This timestamp remains separate from
forecast age, request reuse, and solar time, including when fallback is used.
These accounting checks do not calibrate glyphs as QSO success probabilities.
In report JSON, `ge10_variance_available=false` marks missing variance rather
than a measurement of zero; the generated summary excludes it from variance
conclusions.

### Geographic Intelligence

Your location and the DX station's location get converted into hexagonal cells on a global grid (using something called H3). The system tracks propagation at two levels:

- **Fine resolution**: Pinpoint data for your specific area (a few kilometers across)
- **Coarse resolution**: Regional data for the broader area around you (tens of kilometers)

This dual-resolution approach is clever - if there isn't much fine-grained data for your exact location, the system falls back to what's happening in your general region. When you have lots of local data, it prioritizes that instead.

### Directional Awareness

Radio propagation isn't always symmetrical. A path might work great one direction but poorly the other way due to different noise levels, antenna patterns, or ionospheric tilt.

The system tracks paths **both directions**:
- **Receive path**: DX station transmitting → You receiving
- **Transmit path**: You transmitting → DX station receiving

With two directions, the system multiplies the receive histogram mass by 0.6
after the noise adjustment and the transmit mass by 0.4, then takes the
combined median. The amount of evidence in each direction affects its share
of the result. With one ordinary direction, it discounts the evidence weight
without subtracting dB from the signal.

### Time Decay

Propagation changes constantly, so older data matters less. Each data point decays exponentially over time using a "half-life" - the time it takes for data to lose half its value.

The half-life is band-specific because different bands change at different rates:
- **Low bands (160m, 80m)**: 10-minute half-life - conditions change slowly
- **Mid bands (40m-20m)**: 6-8 minute half-life - moderate change rate
- **High bands (15m-6m)**: 4 minute half-life - conditions change rapidly

After about 3 half-lives (roughly 12-30 minutes depending on band), old data gets purged entirely to keep the predictions fresh.

Separately, selected prediction evidence has a freshness gate. The shipped value
is `max_prediction_age_half_life_multiplier: 1.5`, so selected evidence older
than about 1.5 band half-lives is treated as insufficient before the final
glyph is chosen. This is a hard cutoff: a strong old opening becomes a space
rather than fading from `>` to `=` to `<` because of age alone.

### Your Noise Environment

`SET NOISE` stores your local receive-noise class. The checked-in configuration
uses one receive-side penalty per location class:

| Class | Quiet | Rural | Suburban | Urban | Industrial |
| --- | ---: | ---: | ---: | ---: | ---: |
| Penalty dB | 0 | 4 | 12 | 17 | 20 |

The adjustment affects only the receive direction. Your transmit effectiveness
does not change based on local noise.

For receive-only predictions based on reports, all SNR values at or above
+24 dB share one histogram bin. With the shipped noise penalties, USB and LSB
can reach at most MEDIUM in URBAN and LOW in INDUSTRIAL. PSK can reach at most
MEDIUM in INDUSTRIAL. When both directions are available, transmit evidence can
raise the class.

### The Final Calculation

When you see a glyph next to a spot, here's what happened behind the scenes:

1. **Lookup**: System finds all recent propagation data between your area and the DX station's area (both fine and coarse resolution, both directions).

2. **Decay**: Each data point gets weighted by how recent it is.

3. **Check freshness**: Each candidate must be within the band's prediction
   age limit. Equality is fresh. Expired store evidence cannot return through
   fallback selection; excluded stale evidence does not age the selected layer.

4. **Select resolution**: For ordinary paths, select fine evidence only when
   both distinct fresh local directions reach the fine-only signal threshold.
   Otherwise use available coarse directions together, without filling a
   missing coarse direction with fine evidence. Only when all coarse candidates
   are missing, expired or prediction-stale may fresh fine evidence supply a
   hint. Fine and coarse are never added. Shared regional evidence is counted
   once; receive noise and the ordinary single-direction signal discount are
   each applied once. A required selected distribution failure is insufficient
   and cannot silently trigger a layer retry or partial median.

5. **Merge directions**: Scale receive and transmit histogram mass by 0.6 and
   0.4 respectively, applying the configured noise penalty to the receive
   histogram before the merge.
   For beacon spots, transmit evidence is not applicable. The system uses only
   the DX-to-user receive leg, still applies your receive-noise penalty, and
   does not apply the one-direction reverse hint discount.

6. **Apply receiver contribution caps**: The cluster tracks a bounded set of
   receiver identities per bucket. In `enforce` mode, receiver diversity and
   capped weight gate the path class separately from recent report support.
   A tracked receiver needs at least one accepted aged report unit; combine
   its units across distinct selected populations before that test.
   Old capped receiver evidence decays on the same clock as signal weight, so
   newer evidence can replace it. If an operator switches to `shadow`, the
   displayed glyph uses raw evidence while diagnostics and logs show where the
   capped evidence would have been stricter.

7. **Check evidence floor**: Use recent usable report units in off/shadow,
   and recent cap-admitted units in enforce. Aging and cap fractions reduce units;
   signal display weights do not. Compare without integer rounding. Below the
   effective minimum, the system shows a space (insufficient data). Users can make
   their own view stricter with `SET PATHSAMPLES <count>`, but cannot lower the
   cluster default. Five-minute propagation logs report this as `low_count`.

Optional VOACAP fallback needs a known rounded solar-derived SSN before it can
run; zero is valid but is never inferred from missing reports. The runtime
monitor stores compatible version-3 count continuity, observation time, EWMA,
and NOAA validators in `voacap_fallback.ssn_state_path`. Old flux-v2 and Wolf-v1
state and validators are discarded. Cold start replays usable observation
reports oldest first. Completed forecast-window records persist
separately in the per-node Pebble cache at
`voacap_fallback.forecast_cache_db_path`. On restart, records that still match
the current schema/model and retain original coverage, expiry, and a current-hour
row hydrate memory before workers start. A different current SSN does not reject
an otherwise usable forecast. Its lifetime is never reset by restore. Old
model-generation-1 predictions are retired because the native receiver
longitude could have been wrong. Their valid unexpired recognized keys can
receive one-time immediate admission when requested, within the existing delay
map bound; no old predictions are served and startup queues no work. Other
cold paths use the normal delay. Rebuild gaps can still occur.
Persisted capacity pruning keeps newest storage timestamps and lowest canonical
cache keys for ties. An identical-time refresh does not gain priority. This
ordering applies to disk retention, not live-memory eviction.

8. **Check receiver diversity**: In receiver-cap enforcement and cap-shadow
   candidate evaluation, the selected capped evidence must include enough live
   attributed receiver slots for the configured sample floor and receiver cap.
   Five-minute propagation logs report this as `low_receiver`.

9. **Check confidence**: If the combined data weight is below the minimum
   threshold (default 0.5), the system shows a space (insufficient data) instead
   of making an unreliable prediction. Five-minute propagation logs report this
   as `low_weight`. After scalar union semantics, weight diagnostics can be
   lower than older releases that double-counted fine evidence inside coarse.

10. **Map to glyph**: The selected p50 signal strength gets compared against
   mode-specific thresholds to pick the right symbol. Fixed histogram bins use
   midpoint representatives, and exact 50/50 splits between two non-empty bins
   use the average of both representatives so balanced weak/strong evidence
   reflects the typical middle.

The median comparison is exact for the stored float32 SNR histogram. A positive
retained bin can decide which bin contains the median even when its mass is tiny
beside neighboring bins. Midpoint interpolation applies only to an exact 50/50
split between occupied bins. Earlier decay, shift and merge rounding remain
approximations; exact histogram accounting does not calibrate QSO success.

### How Path Tags Are Chosen

The displayed tag follows a simple precedence order:

1. **Enough observed evidence**: Use the observed median SNR, also called p50.
2. **Not enough p50, but a forecast is usable**: SondaML or VOACAP may provide
   a closed rating, agree with sparse evidence, or provide a gated open rating.
   The shipped SondaML configuration covers 80m through 10m.
3. **Not enough p50, no usable forecast, and 160m**: Use native 160m fallback,
   which traces the path through civil darkness and can emit only `CLOSED`,
   `LOW`, or `UNLIKELY`.
4. **Everything else**: Leave the tag blank as insufficient data.

When Windows VOACAP is selected, its solar input polls NOAA
`sunspot_report.json` every 30 minutes by default.
Validated report groups yield a local `10 * groups + spots` index, smoothed by
a floating-point EWMA with a 48-hour half-life and actual elapsed observation
time. Round only the final SSN; no blend or flux conversion is used. This is
not official smoothed International SSN, a solar-disk completeness guarantee,
or evidence of improved glyph accuracy. Repeated observations do not advance
the average or observation age. Ambiguous/conflicting reports are refused;
corrections to already accepted timestamps are deferred. Missing reports do not
mean zero. After 48 hours without a newer observation, warn and continue using
the last good compatible input. Never-observed input is missing without an
invented age. Defaults are controlled by `ssn_fetch_interval_seconds`,
`ssn_ewma_half_life_seconds`, and `ssn_stale_after_seconds`. Remove retired
`ssn_recent_flux_weight`; configuration rejects it. See
[ADR-0350](../../docs/decisions/ADR-0350-voacap-observation-count-input.md).

Every rounded SSN change makes requested forecasts eligible for replacement;
the old percentage hold is removed. A valid current-model forecast remains
usable until its original expiry while replacement runs. Ordinary requests in
the final hour start renewal without the initial delay, even with unchanged
SSN; failure cooldown still applies. Idle paths create no work. A late or failed
replacement can leave a gap after expiry. Cold ordinary paths use the configured
warm-up (default ten minutes).

If the selected bucket evidence is insufficient and the optional
`voacap_fallback.enabled` setting is true, the cluster can start a delayed
nonblocking VOACAP lookup for the same grid-center endpoints. A cached VOACAP
result can replace an insufficient glyph in two cases: it can emit the
configured closed glyph when the current UTC hour's blended bidirectional
FT8-equivalent SNR, after the user's receive-side noise penalty, is at or below
the request mode's configured `mode_thresholds.<mode>.closed` threshold, or it
can emit a normal path glyph when sparse bucket p50 evidence exists and that
p50 class matches the cached VOACAP current-hour class. It can also emit a
normal no-p50 VOACAP open glyph, or upgrade sparse p50 by one class, only when
the cached VOACAP class is open and the configured request-SNR REL gate passes.
Closed fallback still uses the SNR50 closed threshold and does not require REL.
Cached VOACAP output retains the parsed hourly records for the requested band.
The default forecast covers 24 hours from the worker's starting UTC hour and
expires exactly 24 hours after that hour. Reads and restarts never extend it.
The native engine runs `TIME 1..24` for each needed month in both directions,
then the worker selects the requested absolute hours; a month/year crossing
uses four runs rather than two. Parsed VOACAP hour `24` is UTC hour `0`.
Runtime decks select Method 20
below 7000 km and Method 30 at and above 7000 km using the same Maidenhead
grid-center endpoints written to the VOACAP circuit. Cached records reuse the
existing fine path-cell granularity, so near-threshold method reuse follows the
same res-2 cache boundary as other VOACAP fallback data. The fallback never
replaces a normal sufficient p50 bucket prediction.
For beacon spots, the same fallback uses the receive-leg VOACAP SNR and
receive-leg REL rather than the blended bidirectional effective SNR.
In GO rules, the closed fallback is `PATH=CLOSED`. `PATH=UNLIKELY` does not
match CLOSED; use `PATH=UNLIKELY,CLOSED` to select both classes.

The experimental native 160m fallback covers the gap where p50 evidence is
insufficient and VOACAP has no usable current-hour result for 160m. It measures
the fraction of the shorter great-circle arc in civil darkness. If geometry
is unknown, such as on a near-antipodal path, the result remains blank. For
known geometry, daylight at either endpoint emits `CLOSED`. If neither is
in daylight, twilight at either endpoint emits `UNLIKELY`. With the shipped
6° cutoff, both civil-dark endpoints lie in the same spherical cap, so the
entire shorter arc stays civil-dark. That yields `LOW` at the shipped fraction
thresholds. The arc calculation also supplies the `dNN` diagnostic and aggregate
darkness telemetry. The fallback is a solar-darkness proxy for paths with
insufficient p50 evidence.

Five-minute propagation logs keep final emit counters in `Path predictions
(5m)`: `voacap_closed`, `voacap_aligned`, `voacap_sparse_upgrade`, and
`voacap_open`, plus `native160_closed`, `native160_low`, and
`native160_unlikely` for native 160m fallback emissions. Beacon paths add
`beacon_rx`, `beacon_rx_insufficient`,
`beacon_rx_<reason>`, and `beacon_rx_voacap_*` final counters. When fallback
work occurs, a separate `VOACAP fallback (5m)`
line reports stage counters such as `queued`, `success`, `cache_hit`,
`no_current_hour`, `closed`, `closed_no_p50`, `closed_with_sparse_p50`,
`closed_with_sparse_p50_class_*`, `open_no_p50`, `class_mismatch`,
`sparse_upgrade`, `open_no_p50_rel`, `rel_missing`, `rel_below_floor`, and
`rel_multi_tier`.
For sufficient p50 predictions, `VOACAP p50 compare (5m)` checks the active
provider's cache. With SondaML, a hit requires a current live rating for the
exact grid centers. The line reports cache hits and misses, class agreement,
stronger or weaker effective SNR, closed forecast versus p50 class, and
SNR-delta buckets. A miss only records the counter.
When sparse or no-p50 candidates are present, `Sparse p50 VOACAP (5m)` reports
the diagnostic split for those candidates without changing glyph decisions:
`no_p50`, `very_low_count`, `beacon_rx`, `non_beacon`,
`cache_miss_total`, `cache_hit`, `queued`, `delayed`, `inflight`,
`invalid_request`, `invalid_unsupported_band`, `invalid_empty_unknown_band`,
`invalid_user_grid`, `invalid_dx_grid`, `invalid_user_cell`, `invalid_dx_cell`,
`ssn_unavailable`, `no_current_hour`, `queue_full`, `not_running`, `disabled`,
`unavailable`, `closed`, `aligned`, `sparse_upgrade`, `open_rel_pass`,
`open_rel_fail`, `not_closed`, `rel_missing`, `rel_below_floor`, and
`rel_multi_tier`.
The `sparse_p50_diagnostic_max_observation_count` setting only defines the
very-low-count diagnostic bucket; it does not relax p50 gates or start more
VOACAP work.
When native 160m fallback evaluates candidates, `Native 160m fallback (5m)`
reports `candidates`, `emitted`, class splits, `not_dark`, `unknown`,
`display_disabled`, endpoint daylight/twilight outcome counters,
`dark_le_closed`, and fixed darkness buckets `dark_ge_50`, `dark_ge_75`, and
`dark_ge_90`.

`SHOW PROP <call|prefix|grid> [band] [mode]` is the on-demand view of the active
propagation fallback horizon (SondaML, `prop_prior_fallback`, in the shipped configuration, or
Windows `voacap_fallback` if rolled back). It starts from your saved `SET GRID`,
applies your `SET NOISE` receive penalty to the RX leg, merges RX and TX into
`EFF`, and maps `EFF`, `RX`, and `TX` to mode-specific glyphs. `REL` remains the
text class for the requested mode and merged path. With no band, it shows each
configured fallback band (`80m`–`10m` for `prop_prior_fallback`). With no mode,
it uses CW. Under `prop_prior_fallback`, single-band and all-band outlooks
compute on demand in pure Go on Windows and Linux with `engine=propprior` in the
header (no warm-up delay and no `ssn=`). SondaML applies configured per-mode
SNR offsets (`mode_snr_offsets_db`, or `beacon_snr_offset_db` for beacons) and
evaluates quiet-baseline `REL` against each mode's `unlikely` threshold (falling
back to `req_snr_db`) outside the reciprocal cache. The outlook uses the weather available
when requested and is independent of the live spot rating cache. Under legacy
Windows `voacap_fallback`,
empty or partial single-band lookups enqueue a refresh through the VOACAP worker
and wait up to `voacap_fallback.show_prop_wait_milliseconds`, and the header
identifies the cached `ssn=` (or `ssn=mixed`). Rows whose `REL` prediction is
`UNLIKELY` or `CLOSED` are hidden.

## How to Use This Information

### Making Quick Decisions

The glyphs help you prioritize. If you see:
- **`>` or `=`**: Go for it! These are solid opportunities.
- **`<`**: Worth trying, especially if you need that entity or grid.
- **`-`**: Probably not worth your time unless it's a rare one.
- **Closed glyph**: SondaML or VOACAP estimates the band is closed for this
  mode, path, and receive-noise setting, or the 160m sunlight fallback applies.
- **Forecast-aligned normal glyph**: Bucket evidence was insufficient, but sparse
  bucket p50 and the current-hour forecast mapped to the same path class.
- **REL-gated forecast glyph**: Bucket evidence was insufficient, but the
  current-hour forecast mapped to an open class and passed the configured
  request-SNR REL gate. Sparse p50 can only upgrade by one class in this mode.
- **Native 160m fallback glyph**: Bucket evidence was insufficient on 160m, no
  usable current-hour forecast had precedence, and the native 160m solar
  proxy emitted. For known geometry and shipped settings, daylight emits
  `CLOSED`, twilight emits `UNLIKELY`, and two civil-dark endpoints emit `LOW`.
- **Space**: No prediction available - you're on your own. Could be good or bad.

### Understanding Limitations

**The system doesn't know everything about YOUR station**:
- Your antenna gain and pattern
- Your power level
- Your operating skill
- Interference at your specific location
- Specific propagation quirks (sporadic E, aurora, etc.)

It's giving you a statistical estimate based on what thousands of other stations are experiencing on similar paths. You might do better or worse depending on your setup.

**New paths take time**: If a band just opened to a new area, there might not be data yet. A space character doesn't mean the path is bad - it means the prediction system is still learning.

**You can require more samples**: `SET PATHSAMPLES 30` makes your session wait
for at least 30 recent report units before showing a path tag. 21 fresh unit
reports become 10.5 after one half-life. Lifetime raw counts remain diagnostics. Use
`SET PATHSAMPLES DEFAULT` to return to the cluster default.

**One receiver cannot carry a bucket by itself**: receiver contribution caps
limit one receiving station to the configured decayed effective observation and
weight caps per bucket. In `enforce` mode, caps gate the active path class. In
`shadow` mode, active glyphs still use raw selected evidence while the
prediction diagnostics can report whether the configured cap would have blocked
the prediction. Retired candidate-cap shadow lanes are not maintained by the
current runtime.

**Beacon RX-only paths**: The existing beacon flag covers source
class beacons, `/B` calls, known beacon calls, and beacon comment keywords.
Their default recent report-support floor is `beacon_min_observation_count`, currently
11, with receiver diversity derived from that floor and the receiver cap.

**Sparse VOACAP suffixes**: `SET DIAG PATH` may append a `v*` suffix to an
insufficient sparse/no-p50 diagnostic, such as `n0/u0|none|vdly` or
`n2/u2|lown|vrel`. The suffix explains whether VOACAP was queued, delayed,
inflight, invalid by band/grid/cell reason, missing SSN, missing the current
hour, queue-full, not running, disabled, unavailable, blocked by REL/tier
guards, or usable but not closed.

### Noise Environment Setup

`SET NOISE` still stores your receive-noise class:

```
SET NOISE SUBURBAN
```

In the checked-in configuration, each class resolves to a scalar dB penalty.
Operators should set the class that best matches their receive environment.

### Band-Specific Behavior

- **Low bands (160m/80m)**: Predictions change slowly. A `>` will probably stick around for 15-20 minutes.
- **High bands (10m/6m)**: Predictions change rapidly. A `>` can disappear within a few minutes if no fresh supporting evidence arrives.

## Configuration Options

The system is highly configurable (see [path_reliability.yaml](path_reliability.yaml)). Operators don't normally need to touch these, but if you're curious:

- **Glyph symbols**: Can be customized (default: `>=<-` and space)
- **Half-life timings**: Per-band decay rates
- **Freshness gate**: Maximum selected evidence age as a multiple of band half-life
- **Noise penalties**: receive-side dB adjustments per environment type
- **Mode thresholds**: What signal strength qualifies as high/medium/low for each mode
- **Minimum observation count**: How much recent usable/admitted report evidence is needed before showing a prediction; receiver diversity is checked separately when receiver caps are enforced
- **Minimum weight**: How much data is needed before showing a prediction
- **Receiver contribution caps**: Whether capped receiver evidence is off, shadowed, or enforced, how many receiver slots are tracked in fine/coarse buckets, and how many decayed effective observations one receiver can contribute per bucket
- **Sparse-path Bayesian fusion** (`prop_prior_fallback.bayesian_fusion`): When live evidence is fresh but below the live sample floor (including below a user's `SET PATHSAMPLES` override and on sparse beacon RX-only paths), fuses the SondaML prior `(SNR, sigma)` with the decayed, receiver-cap-admitted sparse live median (`p50`) weighted by receiver diversity. Well-observed live paths remain 100% pure live; empty or stale paths remain on the prior-only rules. `SHOW DIAG` tags fused paths as `ppbay|post|p50/prior` (or `ppbayc|...` when posterior is closed; prefixed with `b` for beacon RX). Setting `bayesian_fusion.enabled: false` reverts to legacy discrete fallback immediately.

## The Bottom Line

Path predictions give you a real-time, data-driven assessment of propagation conditions based on what's actually being heard worldwide right now. They're not perfect, but they're a lot better than guessing.

When you see a `>` next to a needed multiplier, don't hesitate - the data says the path is open. When you see a `-`, maybe wait for better conditions unless you really need it. And when you see a space, you're in uncharted territory - sometimes the best QSOs happen when the system says "I don't know yet."

Happy hunting!

---

*For technical implementation details, see the source code in `pathreliability/` and the configuration file `path_reliability.yaml`.*
