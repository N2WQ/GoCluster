# ADR-0445: CustomSCP uses the replay clock in offline replay

- Status: Accepted
- Date: 2026-12-21
- Decision Origin: Design

## Context

`rbn_replay` replays one past UTC day. The CustomSCP store keeps a 60-day
observation horizon and a 395-day static horizon. Before this decision those
horizons were measured from the machine wall clock on both the record path
(`RecordSpot`) and the load path (`OpenCustomSCPStore`), and replay started the
store's wall-clock cleanup worker.

Replaying any day older than 60 days therefore recorded evidence that was
already "expired" and refused it, so the store stayed empty. This was found
while preparing the contest-log truth baseline: the CQ WPX CW 2026 days
(2026-05-30/31) replayed in December 2026 got no CustomSCP history, while the
CQ WW CW days (2026-11-28/29) did. Any decision that consults CustomSCP could
therefore differ depending on when a day was replayed.

[ADR-0296](ADR-0296-legacy-history-clock-and-capacity.md) already moved legacy
replay history to evaluation time and stopped its wall cleanup worker, but
left CustomSCP's clock policy separate. [ADR-0289](ADR-0289-future-static-membership-eligibility.md)
keeps `StaticContains` a process-clock lookup for live use.

## Decision

1. `spot.CustomSCPStore` gains two explicit-clock methods:
   - `RecordSpotAt(sp, now)`: records with `now` as the evaluation instant.
     A spot with a zero timestamp is recorded at `now`.
   - `OpenCustomSCPStoreAt(opts, loadAt)`: loads persisted evidence using
     `loadAt` for both horizon cutoffs.
   A zero instant means wall time. `RecordSpot` and `OpenCustomSCPStore` keep
   their behaviour by calling these with `time.Now().UTC()`. There is no clock
   field and no `CleanupAt`.
2. Replay (ordinary and study modes) opens the store at the replay day's start
   and records each spot at the replay evaluation time. Replay starts no
   CustomSCP cleanup worker and runs no replay-time cleanup; retention within
   one replayed day is bounded by the store's existing key and spotter caps.
   Because nothing expires, replays whose seeded history spans more than the
   60-day observation horizon are not supported.
3. The replay manifest records the clock mode, load instant, loaded keys and
   end-of-day CustomSCP statistics.
4. An optional `-custom-scp-seed` copies the CustomSCP history of a completed
   replay of the previous UTC day (same inputs, replay clock) into the new
   run, so day 2 of a contest can start with day 1's history. A run deletes
   any earlier manifest in its output folder before replacing the store, and
   closes the store before writing its manifest, so only a completed run's
   store can be used as a seed.

## Replay clock audit

Before this decision every other wall-clock read on the replay path was
checked for dependence on the replayed date's age. None depends on it:
adaptive HighestState is live-only; the resolver uses process-elapsed time
only for cap-loss idle retirement (run-speed dependent when cap loss occurs,
not date dependent; it stayed at zero in the 2026-05-30/31 and 2026-11-28/29
runs); temporal, driver and snapshot paths fall back to wall time only for a
zero timestamp; license checks use historical time; and the callsign cache TTL
only caches pure normalization.

## Alternatives considered

1. Keep wall time and replay only recent days. Rejected: results would depend
   on the date of the run, and contest truth sets older than 60 days could not
   be replayed.
2. A replay clock callback inside the store's cleanup worker. Rejected for the
   same reasons ADR-0296 rejected it for legacy history: a background worker
   driven by replay time adds lifecycle and ordering coupling for no benefit.
3. A clock field on the store. Rejected: every call site would share mutable
   clock state; explicit instants keep live and replay call sites independent.

## Consequences

### Benefits
- A replayed day produces the same CustomSCP history whenever it is run.
- Contest-log truth baselines can use older archives (CQ WPX CW 2026).

### Risks
- Runs that give receivers a location (study mode's CTY-derived grids) can
  change for days older than 60 days, because CustomSCP evidence is now
  present; earlier study numbers for such days are not comparable with new
  ones. Ordinary replay has no receiver locations, and the shipped CustomSCP
  gates need at least two distinct receiver cells, so its outputs do not
  change: replays of 2026-05-30/31 and 2026-11-28 before and after this
  decision produced identical gates, intervals and threshold hits.
- Without cleanup, one replayed day's store grows until its existing caps.

### Operational impact
- None for the live cluster: live paths keep wall time and the cleanup worker.

## Links
- Related tests: `spot/custom_scp_replay_clock_test.go`,
  `cmd/rbn_replay/custom_scp_replay_clock_test.go`,
  `cmd/rbn_replay/custom_scp_seed_test.go`
- Related docs: [rbn_replay](../rbn_replay.md),
  [callcorr_truth](../../cmd/callcorr_truth/README.md)
- Related TSRs: none
- Supersedes / superseded by: extends ADR-0296 and ADR-0289; supersedes none

## Release impact

```yaml
id: callcorr-truth-harness
title: Contest-log truth scoring for call correction
audience: [internal]
summary: Offline replay can now be scored against contest logs, and replayed days keep the same call history whenever they are run.
reason: Call-correction accuracy needs independent truth; replaying days older than 60 days previously dropped all CustomSCP history.
operator_action: none
impact: Study runs of days older than 60 days can differ from earlier runs; ordinary replay outputs measured unchanged. The live cluster is unchanged.
references: [ADR-0445, ADR-0296]
```
