# ADR-0446: Ordinary replay runs the live CW retention safeguards

- Status: Accepted
- Date: 2026-12-21
- Decision Origin: Design

[ADR-0447](ADR-0447-cw-own-support-retention.md) supersedes decisions 4 and 5:
unchanged replay needs all three safeguard switches off, and the own-support
flags now override the shipped own-support safeguard.

## Context

The live cluster ships two RBN CW call-retention safeguards that can keep an
incoming call instead of the resolver's rename: frequency separation, and
distinct bursts with incoming WPM and 60-second decay confirmation
([ADR-0367](ADR-0367-cw-call-retention-on-experimental-branch.md),
[ADR-0368](ADR-0368-opt-in-cw-call-retention.md),
[ADR-0369](ADR-0369-cw-call-retention-shipped-defaults.md) and
[the CW branch inventory](../cw-call-correction-branch.md)).
Ordinary `rbn_replay` ran neither. Its archive reader ignored the keying
speed, its spots lacked the RBN CQ arrival time, raw frequency and speeds that
the safeguards read, it built no burst history, and its resolver kept no
decay comparison. Contest-log scoring of replay
([ADR-0445](ADR-0445-custom-scp-replay-clock.md), `cmd/callcorr_truth`)
therefore measured a pipeline without them, and any proposed extra guard
could not be measured on top of what live already does.

Copying the safeguards into replay would let the copy drift from live. The
owner asked that replay call the shared live code, including the live 50%
receiver-family split of the burst history.

## Decision

1. The safeguard decision moves from `internal/cluster` to
   `correctionflow.EvaluateCWRetention`. Live keeps thin adapters with the
   same names, reasons, order, side effects and allocations; license and
   temporal callbacks are plain functions with pointer context, so a live
   decision builds no closures. A frozen copy of the pre-move live code
   (`internal/cluster/cw_retention_legacy_test.go`) is the oracle that
   `internal/cluster/cw_retention_differential_test.go` compares against.
2. Ordinary replay honours the supplied configuration's
   `cw_frequency_separation_enabled` and `cw_burst_wpm_enabled` under live's
   conditions. It:
   - reads the archive `speed` column;
   - marks CQ-class CW rows as skimmer reports with arrival time = archive row
     time, raw frequency = archive frequency and speed `N WPM` for 1–200;
   - feeds an admitted row to the burst history before its evidence is built,
     and captures the decay prior before the evidence is queued;
   - asks the shared code at the immediate decision, at a held temporal
     release and at an overflow release, with live's caller facts at each.
   A retention is terminal: the original call is emitted and no later replay
   method may rescue the spot.
3. Every retention read happens 1 ms after the row's archive second. Replay
   steps its resolver at whole archive seconds; live decides strictly after
   the publications it reads, and a read at the same instant would see each
   publication as evidence loss.
4. With both keys false, ordinary replay makes the same decisions as before.
   Study modes never run the safeguards or the experiments below.
5. Replay-only experiment flags, refused in study modes and recorded in the
   manifest: `-cw-burst-all-families` (burst history admits every receiver
   family), `-own-support-guard K`, and `-own-support-gap-hz G` with
   `-own-support-gap-k K2`. They apply to the live safeguards' population
   (RBN skimmer CQ CW reports) and never keep an original that fails
   licensing. The own-support guards count distinct receivers other than the
   focal receiver whose current positively weighted evidence reports the
   original in the decision bucket or its configured neighbors, and abstain
   on evidence loss. The gap guard compares the median latest known
   frequency of those receivers with the median latest known frequency of
   the winner's receivers (any receiver, including the focal one); it
   abstains with fewer than K2 known original frequencies or no known winner
   frequency. An even count uses the mean of the middle two. Either guard
   retaining keeps the original.
6. The replay manifest gains a `cw_retention` record (switches, experiment,
   clock offset, retentions by reason, decay outcomes split by whether a
   neighboring bucket held evidence, burst-history size and evictions).
   It is absent when nothing ran. A `-custom-scp-seed` source must record the
   same switches and experiment; the run derives its own from configuration
   and flags before the seed check. Per-spot output gains an optional `retain`
   reason. `callcorr_truth` reads the manifest to state whether the
   safeguards ran.

This supersedes ADR-0445's statement that ordinary replay outputs were
unchanged: with the shipped configuration, ordinary replay now keeps the
calls the live safeguards would keep.

## Live and replay differences that remain

1. Burst timing uses archive seconds; live uses arrival time.
2. Reads are 1 ms after the row's second, so exact-age boundaries are
   exclusive; live uses processing time.
3. Replay's resolver steps synchronously, so live's staleness abort never
   fires in replay, and the focal report is not yet in the resolver at the
   immediate decision.
4. Stabilizer-delayed delivery is not simulated; replay applies the V-only
   rule whenever the stabilizer is configured and a recent-band store exists,
   and does not recheck separation at a delayed release.
5. Replay has no skew correction, so separation uses the raw archive
   frequency where live uses the corrected one.
6. Replay records burst history and decides on every admitted row. Live first
   rejects invalid or unknown-CTY calls, applies spotter checks, and thins
   decisions by flood control and dedup.
7. Live hands a vetoed winner to the family suppressor; replay has none.
8. Retained calls feed CustomSCP and temporal history in both, but the
   downstream cascade can differ.
9. Licensing uses today's license data for past dates (look-ahead), and
   replay checks the original with its own DX license rule, which does not
   consult live's per-country license-check switch.

## Alternatives considered

1. Mirror the safeguards in replay. Rejected: two copies drift, and the
   owner asked for the shared code.
2. Evaluate retention at the row's second. Rejected: every decay read would
   report evidence loss in replay.
3. Leave the safeguards out and note it in reports. Rejected: an extra guard
   could not be measured against what live already keeps.

## Consequences

### Benefits

- Replay scores describe the shipped CW retention behaviour.
- Candidate guards can be measured on top of it without touching live.

### Risks

- The differences above mean replay counts approximate live counts.
- Experiment flags change replay results; the manifest and the scorer note
  say which ran.

### Operational impact

- None on the live cluster. Live decisions, reasons and outputs are
  unchanged.

## Links

- Related tests: `internal/cluster/cw_retention_differential_test.go`,
  `internal/correctionflow/cw_retention_test.go`,
  `cmd/rbn_replay/cw_retention_test.go`,
  `cmd/callcorr_truth/replay_caveat_test.go`
- Related docs: [rbn_replay](../rbn_replay.md),
  [CW branch inventory](../cw-call-correction-branch.md),
  [callcorr_truth](../../cmd/callcorr_truth/README.md)
- Related ADRs: ADR-0367, ADR-0368, ADR-0369, ADR-0445, ADR-0447
- Supersedes: ADR-0445's statement that ordinary replay outputs are unchanged

## Release impact

```yaml
id: replay-live-cw-retention
title: Offline replay runs the live CW call-retention safeguards
audience: [internal]
summary: Offline RBN replay now keeps the CW calls that the live frequency-separation and burst/WPM safeguards keep, and can measure extra replay-only guards.
reason: Replay scoring left out safeguards the live cluster ships, so it could not measure them or anything added on top.
operator_action: none
impact: Ordinary replay results change when the configuration enables the safeguards; with all three off they are unchanged. The live cluster is unchanged.
references: [ADR-0446, ADR-0445, ADR-0367, ADR-0368, ADR-0369, ADR-0447]
```
