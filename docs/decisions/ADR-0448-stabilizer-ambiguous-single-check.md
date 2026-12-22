# ADR-0448: Single stabilizer check for resolver-ambiguous spots

- Status: Accepted
- Date: 2026-12-22
- Decision Origin: Owner selection, Approved Scope Ledger v4

## Context

A correction-candidate spot whose resolver is split or uncertain is held
twice. The fixed-lag temporal decoder
([ADR-0038](ADR-0038-fixed-lag-temporal-decoder-main-replay-parity.md)) holds
it for 15 seconds. If it is still ambiguous at release, the stabilizer holds
it again for the reason `ambiguous_resolver`. That hold uses the
`stabilizer_ambiguous_max_checks` budget
([ADR-0029](ADR-0029-stabilizer-targeted-ambiguity-and-lowp-delay.md)), which
shipped as 0 and so fell back to `stabilizer_max_checks` (12 checks of
5 seconds). The nominal worst case was 75 seconds.

Replay proxy counts of CW spots whose first stabilizer decision was ambiguous
after a temporal hold: 41,559 of 8.01 million on 2026-11-28 (0.52%) and 1,336
of 435 thousand on 2026-12-16 (0.31%). Replay evaluates the neighbourhood
selection and does not run stabilizer rechecks, so these figures are proxies
and lean high.

## Decision

1. Ship `call_correction.stabilizer_ambiguous_max_checks: 1`. A spot whose
   exact resolver bucket is split or uncertain, or whose selection has lost
   evidence, gets one
   5-second stabilizer check, then the timeout action. With the shipped
   `release` action, such a spot that stays ambiguous goes out about 20
   seconds after arrival instead of up to 75 (see decision 3 for exceptions).
2. No code change. The key stays required (an omitted key fails startup) and
   0 still falls back to `stabilizer_max_checks`.
3. Dynamic reason budgets
   ([ADR-0341](ADR-0341-stabilizer-live-output.md)) are unchanged, so:
   - a hold for another reason that turns ambiguous at a later check now
     takes the timeout action at that check. This includes kept CW calls
     ([ADR-0447](ADR-0447-cw-own-support-retention.md)): a split or uncertain
     kept call gets one check (owner decision D1);
   - a spot whose reason changes from ambiguous to another reason at a recheck
     continues under that reason's budget, so this is not a hard 20-second cap.
4. The stabilizer's ambiguity input stays the exact bucket. A spot that the
   temporal decoder held only because the neighbourhood selection is split or
   uncertain is not ambiguous to the stabilizer and keeps today's path (owner
   decision D2).
5. The other budgets are unchanged: `p_low_confidence` 3 checks,
   `unknown_or_nonrecent` and `edit_neighbor_contested` 12 checks.

## Alternatives considered

1. Keep 0 (fallback to 12 checks): keeps the 75-second double hold.
2. Give every spot released by the temporal decoder a single check whatever
   its reason (D2 option b): a full collapse, but new code, and it would also
   cut the low-P, unknown and edit-neighbour holds the owner left unchanged.
3. Fix the budget at admission so only spots that enter the stabilizer as
   ambiguous get one check (D1 option b): new code; ADR-0341 deferred this.

## Consequences

### Benefits

About 55 seconds less nominal worst-case delay for spots that stay ambiguous,
and lower stabilizer queue occupancy.

### Risks

- Quality is unmeasured. Ambiguous spots go out with their glyph at that check
  (`?`, `S` or `P`); some that later evidence would have renamed or abstained
  now go out, and their accepted-observation learning happens earlier. Replay
  cannot measure this and the console counters show hold counts, not
  correctness. The owner's acceptance stands in for the field evidence the
  pipeline.yaml calibration note asks for.
- The live population is unknown: ambiguity can appear only after the temporal
  decision, at a recheck, or through CW-decay selection loss, and an uncertain
  exact bucket inside a confident neighbourhood is ambiguous live but not in
  replay.
- When the temporal decoder refuses a spot (`max_pending` or `max_active_keys`)
  or is disabled, an ambiguous spot gets only the single 5-second check.
- With a private `stabilizer_timeout_action: suppress`, still-ambiguous spots
  are dropped from telnet, archive, ring and peer output after about 20 seconds
  instead of about 75.
- Voice (USB/LSB) correction candidates get the same budget.
- Check counts are nominal; queueing time is not counted.

### Operational impact

Private configurations keep their explicit value until edited. Rollback: set
the key to 0 and restart. The startup summary shows `ambiguous_checks=1`.

## Links

- Refines: [ADR-0029](ADR-0029-stabilizer-targeted-ambiguity-and-lowp-delay.md)
  (shipped ambiguity budget),
  [ADR-0020](ADR-0020-stabilizer-max-checks-retries.md),
  [ADR-0341](ADR-0341-stabilizer-live-output.md) (with the shipped value, a
  low-P hold that weakens to ambiguous ends at that check).
- Related: [ADR-0038](ADR-0038-fixed-lag-temporal-decoder-main-replay-parity.md),
  [ADR-0447](ADR-0447-cw-own-support-retention.md).
- Config: `data/config/pipeline.yaml`.
- Tests: `config/call_correction_stabilizer_test.go`,
  `internal/correctionflow/stabilizer_shipped_config_test.go`,
  `internal/cluster/stabilizer_ambiguity_single_check_test.go`.
- Docs: [live stabilizer output](../../spot/README.md#live-stabilizer-output).
- Supersedes: none.

## Release impact

```yaml
id: stabilizer-ambiguous-single-check
title: Shorter hold for split resolver spots
audience: [server, configuration]
summary: Spots whose resolver is still split or uncertain after the 15 second temporal hold now get one 5 second stabilizer check instead of up to twelve, so they are delivered after about 20 seconds instead of up to 75.
reason: Such spots were held twice, by the temporal decoder and again by the stabilizer, which delayed them for up to 75 seconds.
operator_action: optional
recommendation: Private configurations keep their current setting. To adopt the shipped policy, set the value to 1 and restart. To restore the longer hold, set it to 0 and restart.
impact: "Split or uncertain spots, including kept CW calls that are split or uncertain, go out sooner with their current glyph and may later prove wrong. With a private suppress timeout action they are dropped sooner. Spots held only because neighbouring frequency buckets disagree are unchanged. Support-agent docs impact: Required."
configuration:
  - file: pipeline.yaml
    setting: call_correction.stabilizer_ambiguous_max_checks
    change: changed from "0" to "1"
    shipped: "1"
    omitted: startup fails
    activation: restart
references: [ADR-0020, ADR-0029, ADR-0038, ADR-0341, ADR-0447]
```
