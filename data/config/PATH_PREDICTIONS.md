# Understanding Path Predictions

## Optional CW agreement

Leave `cw_agreement_enabled: false` in `path_reliability.yaml` until fresh
captures and a performance check confirm the change. The switch takes effect
at startup. To roll back, set it to false and restart. Older configurations
that omit the switch keep the original behavior.

When enabled, ordinary CW spots on 80 through 10 metres use recent CW history
where available. Otherwise the predictor adjusts the shared observations using
the last six completed five-minute intervals. The HIGH label becomes more
conservative. A path previously marked HIGH can appear as MEDIUM and disappear
from a HIGH-only PATH filter. The switch leaves beacon predictions, other modes
and forecasts without observations alone.

The initial study reduced MEDIUM overestimates, at the cost of missing some
strong signals. It measured reports that receivers decoded, not the chance
of completing a contact. See [the decision](../../docs/decisions/ADR-0423-cw-agreement.md)
for thresholds and recovery behavior.

## What Are Path Predictions?

When path display is available, a single character can appear next to a spot. This character is a **path prediction glyph** - it's the cluster's educated guess about how good the radio path is between you and the DX station, based on real propagation data collected from thousands of stations worldwide.

Recent reports contribute observed path evidence. When evidence is insufficient,
the configured forecast may provide a rating. These are estimates; a favorable
rating does not guarantee a contact.

## The Glyphs Explained

Here's what each symbol means:

- **`>`** (greater-than) = **High** - Favorable estimated path.
- **`=`** (equals) = **Medium** - Workable estimated path.
- **`<`** (less-than) = **Low** - Weak path. It'll take patience, but it's possible.
- **`-`** (dash) = **Unlikely** - Very difficult path. Marginal conditions, but don't rule it out completely.
- **configured closed glyph** = **Closed** - The configured SondaML prior or fused posterior estimates
  the current UTC hour is at or below the closed threshold, or native 160m
  fallback emits the low-darkness solar proxy bucket.
- **` `** (space) = **No rating shown** - Evidence may be insufficient; display or prediction can also be disabled, or location unavailable.

These symbols use configured mode-specific thresholds, so the same estimated signal can receive different glyphs for different modes. These thresholds do not establish a calibrated probability of a successful contact.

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
   effective minimum, live evidence is insufficient; fallback may still supply a
   rating, otherwise no path rating is shown. Users can make
   their own view stricter with `SET PATHSAMPLES <count>`, but cannot lower the
   cluster default. Five-minute propagation logs report this as `low_count`.

8. **Check receiver diversity**: In receiver-cap enforcement and cap-shadow
   candidate evaluation, the selected capped evidence must include enough live
   attributed receiver slots for the configured sample floor and receiver cap.
   Five-minute propagation logs report this as `low_receiver`.

9. **Check confidence**: If the combined data weight is below the minimum
   threshold (default 0.5), live evidence is insufficient; fallback may still
   supply a rating. Five-minute propagation logs report this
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

Sufficient fresh observed evidence remains the live result. On 80m–10m,
when SondaML is enabled, eligible sparse live p50 can be fused with the prior
when Bayesian fusion is enabled. Without a usable p50, the prior-only closed
and reliability-gated open paths apply. A missing glyph can have several causes,
including disabled display or prediction, missing location, or insufficient
evidence; it does not by itself mean the path is closed. Native 160m uses a
separate solar-darkness fallback, and 6m remains live-evidence only.

Current releases have removed runtime VOACAP. A legacy enabled
`voacap_fallback` configuration fails startup; a disabled legacy mapping is
ignored with a warning.

### Reading the hourly outlook

**Check your build.** Release `261230r82f2` includes SondaML FR and has
nine default outlook bands (80m through 10m). If `HELP SHOW PROP` mentions
160m, the node supports the outlook described below (ten bands by default). The presence of
160m CW spot ratings alone cannot tell you which outlook the node supports.

FR learned from WSPR reports in 2014–2025, including comparisons between
receivers hearing the same transmission. It estimates signal strength
relative to noise on a 100 W WSPR reference scale and the spread of
those estimates. GoCluster uses v4.4 for the entire path outside FR’s
limits. See the [model comparison](../../docs/decisions/ADR-0464-sondaml-fr.md).

For each great-circle route, 21 points including the endpoints contribute
to 31 inputs covering frequency, geography, sunlight, season and space
weather. At a short-path distance of 4,000 km or more, GoCluster also
evaluates long path and adds the two estimated signal powers. A pair of
equal signals contributes about 3 dB more together than either alone.
This calculation cannot identify the actual arrival direction or separate
groundwave from skywave. The `Hear` and `Heard` rows describe which station
receives, independent of the routes included.

`SHOW PROP <call|prefix|grid> [band] [mode]` uses SondaML without live spot
reports. With path reliability and SondaML enabled, `SHOW PROP JO22` shows
160m first, followed by the configured 80m–10m bands. The mode defaults to
CW. To see just 160m, try `SHOW PROP JO22 160m CW` or `SHOW PROP JO22 160m FT8`.

### Compare bands on the propagation clock

In the live web console, select a DX callsign on a supported band. The
[clock in spot details](../../cloudflare/gocluster-pilot/README.md#read-the-spot-card-outlook)
uses the spotted mode and compares every band the node forecasts, including
bands hidden by filters. The default is ten rings from 160 m inside to
10 m outside. Hour 00 UTC is at the top. Select a cell to see the date,
hour and both directions. The clock uses the Path colours, with a dashed
outline for closed and a dotted outline for no rating.

The Path rating above it describes the original spot and can include live
evidence. The clock uses the model alone. Older nodes and consoles with
outlook support show only the spotted band. See
[ADR-0470](../../docs/decisions/ADR-0470-propagation-clock.md).

### Read the SHOW PROP text table

Columns start at the current UTC hour and cover the configured horizon
(24 hours by default). With one band, `Hear` shows how well you might hear
the DX after applying `SET NOISE`, `Heard` shows how well the DX might hear
you, and `Both` combines the two. With all bands, each row shows the combined
rating. A dot (`.`) means the model predicts a closed path. **On 160m the
model can substantially underestimate signals from distant stations.**
It can still be worth listening during an hour marked closed.

The 160m outlook uses a fixed 1.836 MHz for every supported mode. It works
independently of the live CW blend and the sunlight fallback. Requests leave
the live spot-rating cache untouched. See
[ADR-0465](../../docs/decisions/ADR-0465-sondaml-160m-outlook.md) and
[ADR-0427](../../docs/decisions/ADR-0427-show-prop-grid-and-machine-record.md).

Later hours assume current space weather relaxes toward typical levels at
historically measured rates. Uncertainty grows with time because the outlook
cannot predict new storms or solar-wind arrivals. When weather feeds are
late, the current-hour estimate can differ from live spot ratings. The
difference can reach several dB during storms or when a feed is hours stale. See
[ADR-0426](../../docs/decisions/ADR-0426-show-prop-projected-space-weather.md).

The **Path Predictions** panel shows `160m outlook` totals since startup.
Each 160m forecast window counts once as `ready`, `unavailable` or `failed`,
even when an all-band request covers 24 hours. These totals track whether
the model returned a window. They say nothing about forecast accuracy.

### Live 160m ratings

With the shipped settings, GoCluster blends recent reports with SondaML
when there are too few reports for a live 160m CW rating
(`prop_prior_fallback.cw_160m`). At least one recent report must be CW.
This blend can rate the path from UNLIKELY to HIGH. It never returns CLOSED.
A Workable or Favorable rating can reflect recent reception between your
surrounding area and the DX region. It may incorporate reports from other modes
and the reverse direction. Actual reception depends on your station, local
noise, antennas and the individual DX station.
See [ADR-0453](../../docs/decisions/ADR-0453-160m-cw-sparse-blend.md).

For other insufficient 160m evidence, native fallback uses a civil-darkness proxy:
endpoint daylight produces CLOSED, civil twilight produces UNLIKELY, and a
sufficiently dark path can produce LOW. Unknown geometry remains insufficient.
It is not a signal-strength prediction and cannot produce HIGH or MEDIUM.
`PATH=CLOSED` and `PATH=UNLIKELY` are distinct; select both with
`PATH=UNLIKELY,CLOSED`. Beacon predictions use the receive leg only.

### Reading live path diagnostics

`SET DIAG PATH` may show `ppcap`, `ppaln`, `ppup` or `ppop` for prior-only
closed, sparse-aligned, gated sparse-upgrade or no-p50 open results, alongside
`ppbay` / `ppbayc` for fusion and `cw160` for the 160m CW blend; beacon
receive-only forms use a `b` prefix.
Existing propagation log names and `voacap_*` counters can remain for report
compatibility despite retirement of the VOACAP runtime. `Native 160m fallback
(5m)` records endpoint and darkness outcomes.

## How to Use This Information

### Making Quick Decisions

The glyphs help you prioritize. If you see:
- **`>` or `=`**: Go for it! These are solid opportunities.
- **`<`**: Worth trying, especially if you need that entity or grid.
- **`-`**: Probably not worth your time unless it's a rare one.
- **Closed glyph**: SondaML or the native 160m fallback estimates the band is closed for this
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

**Ratings from live reports alone.** With the shipped station minimum of 21,
a path with 24 recent report units can qualify for a live rating if it passes
the other checks. With `SET PATHSAMPLES 30`, the same path falls below your
minimum. GoCluster may then blend those reports with SondaML, use another
available fallback or leave the path unrated. The rating can rise or fall,
even to CLOSED. This can change which spots pass your PATH filters.

Older reports count less. For example, 21 fresh units become 10.5 after one
half-life. Raising the minimum does not guarantee better accuracy. Choose a
number above the cluster default or use `SET PATHSAMPLES DEFAULT` to restore
the node's station and beacon defaults.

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

**Sparse fusion diagnostics**: `SET DIAG PATH` identifies fused paths with
`ppbay` and fused closed results with `ppbayc`; beacon receive-only variants
have a `b` prefix. Inspect the selected evidence and current effective config
before interpreting a blank or weak path.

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
- **Minimum observation count**: How much recent report evidence a rating from live reports alone requires. Enforced receiver caps also require sufficient receiver diversity.
- **Minimum weight**: The minimum signal weight for a rating from live reports alone.
- **Receiver contribution caps**: Whether capped receiver evidence is off, shadowed, or enforced, how many receiver slots are tracked in fine/coarse buckets, and how many decayed effective observations one receiver can contribute per bucket
- **Sparse-path Bayesian fusion** (`prop_prior_fallback.bayesian_fusion`): When live evidence is fresh but below the live sample floor (including below a user's `SET PATHSAMPLES` override and on sparse beacon RX-only paths), fuses the SondaML prior `(SNR, sigma)` with the sparse live median (`p50`) weighted by receiver diversity (using admitted support in enforce mode, raw usable support in off/shadow). Well-observed live paths remain 100% pure live; empty or stale paths remain on the prior-only rules. `SET DIAG PATH` tags fused paths as `ppbay|post|p50/prior` (or `ppbayc|...` when posterior is closed; prefixed with `b` for beacon RX). Setting `bayesian_fusion.enabled: false` restores the discrete fallback after restart; configuration is loaded at startup.

- **160m CW blend** (`prop_prior_fallback.cw_160m`): `sparse_blend_enabled` turns it on, `obs_sigma_db` sets how much live reports count against the model (smaller trusts reports more), and `center_frequency_mhz` sets the model frequency for the live CW blend only. It uses the receiver correlation and prior limits from `bayesian_fusion`. Turning off `bayesian_fusion` or `prop_prior_fallback` also turns it off. `SET DIAG PATH` shows `cw160|blend|p50/model`. Omit the block or set `sparse_blend_enabled: false`, then restart, to return to the sunlight rule.

## The Bottom Line

Path ratings combine available recent reports and, when configured, a forecast. A favorable rating can still fail, and a weak rating can still yield a contact. A blank does not establish closure.

Happy hunting!

---

*For technical implementation details, see the source code in `pathreliability/` and the configuration file `path_reliability.yaml`.*
