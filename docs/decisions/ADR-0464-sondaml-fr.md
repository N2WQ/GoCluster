# ADR-0464: SondaML FR as the default propagation model

- Status: Accepted
- Date: 2026-12-29
- Decision Origin: Design

## Context

A replay compared three frozen models over 307 scored hours on 14 dates.
For 1,384,114 heard CW signals without a usable live median, FR reduced mean
absolute signal error from 16.31 to 10.24 dB versus v4.4. With live ratings
included, the change was 16.42 to 15.69 dB. These are means of hourly
errors. Hours within a recording are correlated.

Among those same no-median CW reports, the share rated CLOSED fell from
22.69% to 7.77%. Ratings above the observed tier rose from 5.10% to 8.68%.
Among reports below HIGH, the overrating rate rose from 31.31% to 53.27%.
These are report counts expressed as percentages. A path with no report
might have had no transmitter or no listening receiver. The observations
cannot measure the rate of false openings.

## Decision

Use FR as a monitored trial wherever GoCluster already invokes SondaML.
This includes ordinary and beacon ratings, sparse blends, eligible 160 m
CW, the SHOW PROP outlook and the default offline replay. Keep sufficient
live evidence, native 160 m eligibility, cache identity, mode translations,
weather timing and fusion unchanged. The model estimates strength at a
100 W WSPR reference. Its fitted spread does not establish contact odds.

FR continues model F with a training comparison between receivers in
different locations. Training included inferred misses. It uses HFPR v4,
31 inputs, 21 samples per enabled arc including both endpoints and no
D-RAP input. Both embedded weight files and the existing ocean mask must
match their pins at startup. The payload CRCs are 0xa464c2c5 for FR and
0x08ab5d77 for v4.4. Complete SHA-256 identities live in
[the loader](../../internal/propprior/loader.go).

For every new prediction, reject invalid requests as before. Use FR at
1.8 through 30 MHz and UTC Unix seconds 0 through 4102444800 inclusive,
preserving fractional time. Normalize longitude +180 to −180 before
ordering endpoints for FR. The long arc is enabled at a short distance
of at least 4,000 km after float32 conversion. Exclude routes within
1 km of exact antipodes or with any sample on either enabled arc within
1 km of a geographic pole, including equality. Longitude is ambiguous at
a pole and the bearing becomes unstable near an antipode.

Outside that domain, evaluate the entire original request with v4.4.
Never mix weights across arcs. This is a deterministic rule at inference.
An existing cache hit retains the result from its original computation.
A failed computation still follows the existing unavailable-result rules.

Ordinary replay also recognizes an exact copy of FR supplied by file
contents. It requires the reviewed mask and applies the same exclusions.
Other custom files remain single-model runs. The special CW and 160 m
replays still require embedded weights. Check the policy in the replay
report alongside the primary checksum.

## Alternatives considered

1. Retain v4.4 across all routes. It overrated fewer weak signals but
   missed more heard CW signals.
2. Limit FR to selected modes. This would reduce exposure on untested
   routes but leave other users on a different default. The owner chose
   a common model for the trial.
3. Change the solar wind timing at the same time. This would prevent
   attributing prediction changes to the model alone.

## Consequences

### Benefits

A single model selection rule covers live and offline consumers. Engines
can use either set of weights without loading any external model file.
There is one additional 116,284-byte embedded file and one additional
immutable four-layer model per loaded pair. No per-path state is added.

### Risks

FR exceeded the one-point overrating warning versus F by 0.046 percentage
points and failed an earlier test of ranking reported signals against
inferred omissions. Sparse FT8 error rose from 7.29 to 7.42 dB versus
v4.4. The evidence for weak RTTY signals is limited. The replay did not
establish accuracy for 160 m, beacons, SSB or future outlooks. The
ADR-0453 overrating limits for 160 m CW remain 12% at or beyond 3,000 km
and 10% nearer. Compliance with those limits is unverified for FR.
Review fresh evidence against those limits and check weak-signal errors
by band before making a longer-term decision.

### Operational impact

Deploying a new executable changes affected ratings and can change which
spots pass PATH filters. No configuration migration is required. The
startup log identifies the loaded policy when SondaML is enabled. For a
full rollback, restore the previous known-good executable and restart.
Replacing a disk weight file does not change the running model.

## Verification

The FR test cases use the separately evaluated NumPy checkpoint, fixed
weather, integer UTC times and a tolerance below 0.0001 dB. The original
1,000 reference cases continue to exercise v4.4. Tests distinguish
whole-path selection from mixing arcs, swapping endpoints, skipping an
enabled long arc or testing a disabled one. Numerical agreement cannot
validate field performance.

## Links

- Supersedes the default model selection in [ADR-0403](ADR-0403-sondaml-v44-weights-cutover.md).
- See [ADR-0393](ADR-0393-sondaml-live-cache-isolation.md),
  [ADR-0408](ADR-0408-bayesian-sparse-path-fusion.md) and
  [ADR-0453](ADR-0453-160m-cw-sparse-blend.md).
- [FR reference tests](../../internal/propprior/fr_test.go) and
  [160 m replay](../../cmd/prop_loro/cw160_replay_test.go).

## Release impact

```yaml
id: sondaml-fr-default
title: SondaML FR propagation ratings
audience: [server]
summary: SondaML uses FR for path ratings and SHOW PROP. The executable also includes v4.4 for paths outside FR's limits.
reason: FR estimated heard CW signals more accurately in a historical comparison.
operator_action: recommended
recommendation: Check the startup model policy after upgrading and monitor weak signals and 160 m CW.
impact: FR can rate weak signals too highly. More spots may pass PATH filters. No configuration change is needed.
references: [ADR-0464, ADR-0403, ADR-0453]
```
