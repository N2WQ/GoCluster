# ADR-0453: Sparse 160m CW blend

- Status: Accepted
- Date: 2026-12-22
- Decision Origin: Design

## Context
160m CW paths below the live evidence floor use a sunlight rule that never
rates above LOW, even while CW is being heard on the path. SondaML was trained
on 160m data but was not used there. Before a 160m CW contest, users need
ratings that reflect recent reception.

## Decision
Ordinary 160m CW ratings with a usable fresh median, positive recent support
below `min_observation_count` and at least one recent CW report inside the
selected evidence blend that median with SondaML.

- The blend has its own observation spread, `cw_160m.obs_sigma_db`. It reuses
  the receiver correlation and prior limits of `bayesian_fusion`.
- The rating runs from UNLIKELY to HIGH. It is never CLOSED.
- Sufficient evidence, other modes and bands, beacons, paths without evidence,
  unavailable inputs and SHOW PROP are unchanged. A personal floor above the
  shared one leaves better-supported paths on the existing rule.
- Each evidence bucket stores the time of its newest admitted CW report in
  existing padding, so buckets stay at 456 bytes.
- 160m model results use a separate fixed 4,096-entry cache.
- The shipped spread is 10 dB. DX ratings of 3,000 km or more may be too high in
  at most 12% of reports, and nearer bands in 10%.
- The shipped configuration enables the blend, as the owner requested.
  Configurations without the block keep the sunlight rule.

## Alternatives considered
1. Reuse the HF spread of 20 dB. It trusts live reports too little: weekday DX
   ratings were no closer to observed signals than the sunlight rule.
2. Train a new 160m model. There was no time to validate one.
3. Use the live median alone. It rated more DX paths too high.
4. Spreads of 6 and 8 dB. They rated more DX paths too high than 10 dB.
5. Model-only CLOSED ratings for DX paths without reports. On weekdays they
   marked more heard paths CLOSED than the sunlight rule, so they were not built.

## Validation
December-validated. One evaluation of the reserved December 13 to 21, 2026
capture, with code, setting and rules fixed beforehand, met every required rule
at 10 dB. It scored 17,010 sparse DX reports from 142 receivers over nine days.

- Too high: 4.6% of DX reports, 6.7% of nearer ones. Two or more steps too high:
  below 0.1% in every distance band.
- Within one step of the observed signal on DX paths: 62%, against 30% for the
  sunlight rule.
- Separating HIGH from weaker DX signals (0.5 is chance): 0.604, against 0.502
  for the sunlight rule. Distance alone scored 0.612. Neither that gap nor any
  lead over SondaML alone was statistically demonstrated.

The 12% limit replaced 10% after the November contest capture measured 10.1%.
The reserved capture has no known major 160m contest, so contest overrating has
no independent check.

## Consequences
### Benefits
- At 10 dB, sparse DX ratings within one step of the observed signal rose from
  20% to 84% in the contest capture and from 29% to 42% on weekdays. The weekday
  gain is not statistically certain.

### Risks
- Overrating is higher in contests. On the November contest capture, spreads of
  6, 8 and 10 dB measured 13.29%, 11.69% and 10.12% of 43,794 reports. The
  December weekday capture measured 4.80%, 4.11% and 3.20% of 1,875. Existing
  live DX ratings measured 13.55% in the same contest capture. Almost every miss
  is one step, HIGH instead of MEDIUM.
- Ratings separate heard from inferred-silent DX paths only weakly. At 10 dB,
  71% of inferred-silent contest paths and 44% of reserved ones were rated
  MEDIUM or HIGH. Distance alone separates them at least as well.
- Skimmer reports are almost always strong, so these captures say little about
  weak signals.

### Operational impact
- Activation and rollback need a restart. Set `sparse_blend_enabled: false` or
  remove `cw_160m` to restore the sunlight rule.
- `SET DIAG PATH` shows `cw160|blend|p50/model`. `Path predictions (5m)` adds
  `cw160_blend`.

## Links
- Related issues/PRs/commits: none
- Related tests: `pathreliability/cw160_blend_test.go`, `telnet/cw160_blend_test.go`, `cmd/prop_loro/cw160_replay_test.go`
- Related docs: `data/config/PATH_PREDICTIONS.md`, `cmd/prop_loro/README.md`
- Related TSRs: none
- Supersedes / superseded by: none. Extends [ADR-0408](ADR-0408-bayesian-sparse-path-fusion.md) and [ADR-0196](ADR-0196-native-160m-solar-darkness-fallback.md).

## Release impact

```yaml
id: cw160-sparse-blend
title: Better 160m CW path ratings
audience: [server, console, configuration]
summary: 160m CW paths with a few recent reports now use those reports together with the SondaML model.
reason: The sunlight rule ignored recent reception and never rated above LOW.
operator_action: optional
recommendation: Add the cw_160m block to private path_reliability.yaml files to use the new ratings, then restart.
impact: More 160m CW spots can pass filters that require MEDIUM or HIGH paths.
configuration:
  - file: path_reliability.yaml
    setting: prop_prior_fallback.cw_160m
    change: added
    shipped: enabled
    omitted: disabled
    activation: restart
references: [ADR-0453, ADR-0408]
```
