# TSR-0164 - Skimmer skew correction applied in the wrong direction

Status: Monitoring
Date Opened: 2026-12-19
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: skew, RBN and PSKReporter ingest, spot frequency
Trigger Source: Chat request
Led To ADR(s): none
Tags: skew, frequency, rbn, pskreporter

## RCA Summary
- What happened: `skew.ApplyCorrection` multiplied each listed skimmer's
  reported frequency by SM7IUN's correction factor. That roughly doubled the
  skimmer's frequency error instead of removing it.
- Why: SM7IUN's published factor is reported frequency divided by reference
  frequency. The true frequency is therefore the reported one divided by the
  factor. SM7IUN's README tells skimmer operators to multiply their skimmer's
  own `FreqCalibration` setting by the factor; that instruction combines two
  calibration factors and does not apply to reported frequencies.
- What fixed it: `ApplyCorrection` now divides by the factor. Tests pin the
  direction with values derived from SM7IUN's definition.
- How we know: SM7IUN's generator source, the author's calibration definition,
  an out-of-sample RBN archive check and an independent derivation agree.
- Operator/support answer: after this upgrade, spots from skimmers listed in the
  SM7IUN table (about 55 at 1 ppm or more) move by about twice their listed skew
  toward other skimmers' frequencies. That is expected and is not a station
  move.

## Triggering Request
- Request date: 2026-12-19
- Request summary: review a peer agent's skimmer frequency-correction proposal;
  the review found the direction defect, and the owner approved a surgical fix
  (Scope Ledger v1).
- Request reference (chat/issue/link): owner chat, `Approved v1`.

## Symptoms and Impact
- What failed or looked wrong? Listed skimmers' corrected frequencies sat
  farther from other skimmers' reports of the same station than their raw
  frequencies did.
- User/operator impact: click-to-tune frequencies from listed skimmers were off
  by about twice their skew, for example about 260 Hz at 14 MHz for a 9.3 ppm
  skimmer and about 820 Hz at 28 MHz for 14.7 ppm. The wider disagreement
  between skimmers can also trigger false frequency-change repeats in secondary
  dedupe.
- Scope and affected components: every corrected path through the shared
  function: non-human RBN lines (CW, RTTY and the RBN FT4/FT8 feed) and
  PSKReporter CW/RTTY.

## Timeline
1. 2026-02-26 - ADR-0031 selects table entries by absolute skew; the direction
   of application is not recorded in any decision.
2. 2026-12-19 - Archive analysis shows multiplying worsens listed skimmers;
   SM7IUN's source confirms the factor definition.
3. 2026-12-19 - Independent derivation and scope review agree; owner approves
   the fix.

## Hypotheses and Tests
1. Hypothesis A - The factor is a multiplier from reported to true frequency.
   - Evidence/commands: SM7IUN `rbnskew.c` accumulates
     `pipeline[i].freq / (10.0 * freq)` (skimmer over reference) and publishes
     the mean as the factor; skew is `1e6 * (factor - 1)` ppm. The calibration
     page defines the factor as reported over real frequency. The author's
     worked example (28023.2 kHz reported, 28023.0 real, factor 1.000007137)
     only works by division.
   - Outcome: Rejected
2. Hypothesis B - Dividing by the factor moves reports toward the truth.
   - Evidence/commands: the 2026-12-19 table (built from 2026-12-18 data) was
     scored on the 2026-12-17 RBN archive. Each CW report from a listed skimmer
     was compared with the median of other skimmers reporting the same DX on the
     same band in the same minute. Share more than 150 Hz off: raw 1.7%,
     multiply 12.0%, divide 0.2%. Measured skimmer offsets track the table's
     skew with slope about 1.0. CQ WW CW archives from 2024 and 2025 show the
     same direction.
   - Outcome: Supported
3. Hypothesis C - RBN archive frequencies are already corrected upstream.
   - Evidence/commands: raw offsets match the table's skew in sign and size, so
     the archive carries uncorrected skimmer readings.
   - Outcome: Rejected

## Findings
- Root cause (or best current explanation): the factor's direction was
  inverted when the correction was implemented, probably by following the
  README instruction meant for the skimmer's own calibration setting.
- Contributing factors: the only direct unit test used a factor of 1.0, and the
  caller tests encoded the multiplied result as their expected values.
- Why this did or did not require a durable decision: no accepted decision
  chose a direction; the fix restores the meaning defined by the data source,
  so no decision changes and an ADR is not needed.

## Decision Linkage
- ADR created/updated: none
- Decision delta summary: none
- Contract/behavior changes (or `No contract changes`): corrected frequencies
  for listed skimmers now follow SM7IUN's definition. Which spots are corrected,
  the table selection, rounding and refresh are unchanged.

## Verification and Monitoring
- Validation steps run: new and corrected expectations in `skew`, `rbn` and
  `pskreporter` tests failed on the multiply code and pass after the fix; the
  full Go lane, record checks and code-map checks ran on the final state.
- Signals to monitor (metrics/logs): fewer secondary-dedupe frequency-change
  repeats involving listed skimmers; operator reports of skimmer frequency
  disagreement.
- Rollback triggers: evidence that SM7IUN changed the factor's meaning.
- Residual risks: RBN FT4/FT8 and PSKReporter CW/RTTY use the CW-derived factor
  by callsign, and their effect was not measured. Archive studies spanning the
  upgrade see a one-time shift of about twice the skew for listed skimmers.
  Nothing monitors SM7IUN's convention.

## References
- Issue(s): none
- PR(s): none
- Commit(s): this change
- Related ADR(s): [ADR-0031](../decisions/ADR-0031-skew-selection-min-abs-skew.md),
  [ADR-0045](../decisions/ADR-0045-10hz-frequency-resolution-fixed-telnet-mode-column.md)
- Related docs: [TSR-0149](TSR-0149-receiver-reference-lookups.md),
  [Frequency skew correction](../../skew/skew.go),
  SM7IUN rbnskew source (github.com/bjornekelund/rbnskew)

## Release impact

```yaml
id: skew-correction-direction
title: Correct skimmer frequency corrections
audience: [server]
summary: Skimmer frequency corrections now move reports toward the true frequency instead of away from it.
reason: The published correction factor was applied in the wrong direction, roughly doubling listed skimmers' frequency error.
operator_action: none
impact: Spots from skimmers listed in the correction table shift by up to several hundred Hz toward other skimmers after upgrade.
references: [TSR-0164, TSR-0149]
```
