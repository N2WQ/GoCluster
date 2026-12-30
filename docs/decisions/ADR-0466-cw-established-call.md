# ADR-0466: Protect established CW calls and score CW skimmers by near misses

- Status: Accepted
- Date: 2026-12-30
- Decision Origin: Owner approval, Approved Scope Ledger v6

## Context

Three safeguards already keep an RBN CW call that ordinary correction would
rename ([ADR-0369](ADR-0369-cw-call-retention-shipped-defaults.md),
[ADR-0447](ADR-0447-cw-own-support-retention.md)). Contest logs showed two
remaining problems:

- A genuine station was still renamed when another station with a somewhat
  similar call and more reports was close in frequency.
- The CW skimmer score was the share of all of a skimmer's copies that were
  exactly right. It therefore charged a skimmer for unrelated calls, and the
  0.95 cutoff ignored 123 of the 242 skimmers in one contest weekend.

Two changes were designed on development days and then tested once on unseen
data, CQ WW CW 2025 and five ordinary days in December 2026
([study](../../scripts/research/call-correction-v19/README.md)).

| Unseen data | Before | Both changes |
| --- | ---: | ---: |
| Contest: genuine stations renamed (spots) | 2,233 | 563 |
| Contest: near busts fixed | 71.8% | 76.8% |
| Ordinary days: good fixes | 11,498 | 12,135 |
| Ordinary days: wrong renames counted | 603 | 471 |

The ordinary-day drop in wrong renames is uncertain: 206 to 16 fewer among the
renames that differ, depending on how missed mistakes are estimated.

## Decision

1. **Established call.** A fourth and last safeguard runs in the shared
   `correctionflow.EvaluateCWRetention` when the other three decline. It keeps
   the incoming call when CustomSCP holds that call on that band from at least
   3 receivers in its freshest age tier (12 hours). The reason is
   `cw_established_call_retained`, with the same downstream effects as the
   other retentions. It sets no confidence.
2. **Exemption.** It does not apply when the two calls are similar under the
   resolver's neighborhood rule (Morse distance 1, slash and truncation
   families). A one-letter bust can collect three receivers of its own.
3. **Population and license.** RBN skimmer CQ CW reports, like the other
   safeguards. The original must pass the license check own support uses.
4. **Independence.** It reads only history, similarity and license. Unlike own
   support it still runs when frequency evidence is missing, lost or newer than
   the decision, and it works when it is the only safeguard switched on.
5. **Switch.** Optional `call_correction.cw_established_call_enabled`, explicit
   boolean. The supplied `pipeline.yaml` enables it; omitted or `false`
   disables it; null and non-boolean values are rejected. It needs
   `custom_scp.enabled`. Without that it does nothing and startup logs one line.
   The numbers are fixed in code.
6. **CW scores.** `data/rbn/priors/spotter_reliability_cw_near_miss.txt` scores
   a skimmer as right copies / (right copies + one-letter misses). The supplied
   `spotter_reliability_file_cw` names it. Skimmers with fewer than 1,000 CW
   spots are listed at 1.0000, which counts them fully. The general and RTTY
   tables do not change.
7. **Old CW table.** `spotter_reliability_cw.txt` stays unchanged and every
   release package must contain it, because private configurations name it and a
   missing named file stops startup.
8. **Totals.** The system log gets one cumulative line at the stats interval:
   all CW call decisions and those skipped for lost evidence (both include
   stabilizer rechecks), and calls this
   safeguard kept at first decision and on stabilizer rechecks.
9. **Replay** runs the shared rule and follows the switch.
   `-established-call-guard` forces it on. The manifest records `established_call`
   as `config` or `flag`, and a CustomSCP seed must match it.

This extends [ADR-0385](ADR-0385-cw-retention-telnet-visibility.md): this
safeguard, too, can supply a fresh veto on a temporal or stabilizer release.

## Alternatives considered

1. Put the new scores under the old file name, so that private configurations
   receive them without the safeguard. Rejected: tested alone on development
   days, counted wrong renames on ordinary days rose from 333 to 364, which
   missed limits written before the result was read
   ([limits](../../scripts/research/call-correction-v20/scores-only-limits.md)).
2. Replace the general table as well, as the trial did. Rejected: RTTY uses it
   for skimmers without an RTTY score, and 326 of 1,528 RTTY rows changed on
   one day.
3. YAML thresholds. Rejected, as in ADR-0447.
4. Ship the study's second look. Rejected: it met its contest limits, but the
   test cannot show that it is safe on ordinary days. It stays replay-only.

## Consequences

### Benefits

- In the unseen contest, renames of genuine stations fell by 75% while more
  busts were fixed.
- With the supplied settings and the trial's pinned inputs, replay reproduces
  every tested CW row and leaves every RTTY row as it was
  ([parity](../../scripts/research/call-correction-v20/README.md)).

### Risks

- A bust that is not similar to the right call is protected for as long as
  three receivers keep a verified record of it.
- Receivers are counted by name, so one operator's `-1`, `-2` and `-3` count
  as three.
- Live history also holds human and peer spots, knows receiver locations and
  survives restarts. Replay cannot measure that difference.
- 9 of the 467 listed skimmers are now below the 0.95 cutoff, against 223
  before. More counted skimmers mean more work: contest-day replay took 1.4 to
  1.5 times as long, without resolver drops. On the two contest days 135 of 12.4
  million decisions were skipped because evidence was lost to a size limit;
  before, none were.
- The regular retrain does not produce this score. The table ages until it is
  rebuilt with the study's method.
- About 92% (contest) and 75% (ordinary days) of the calls it keeps would wait
  in the 5-60 second stabilizer hold in replay, usually as `P` or `?`. Fewer
  spots wait overall. With a private `stabilizer_timeout_action: suppress` such
  a call can be dropped.

### Operational impact

- Cost per check is about 1 microsecond with 12 receivers on record, without
  allocation in the lookup.
- A private configuration keeps its behavior until both lines are edited: the
  switch and the CW score file. Edit them together.
- To go back, set the switch to `false`, point `spotter_reliability_file_cw`
  at `data/rbn/priors/spotter_reliability_cw.txt` and restart.
- An older executable ignores the switch with a warning. It can read the new
  table, but it stops at startup if a configured table is not in its folder.

## Links

- Related tests: `internal/correctionflow/cw_established_call_test.go`,
  `internal/cluster/cw_established_call_delivery_test.go`,
  `config/call_correction_selective_test.go`,
  `cmd/rbn_replay/established_call_guard_test.go`,
  `cmd/release_assets/main_test.go`, `cmd/callcorr_truth/replay_caveat_test.go`
- Related docs: [CW safeguards](../cw-call-correction-branch.md),
  [rbn_replay](../rbn_replay.md), [configuration](../../data/config/README.md),
  [operator guide](../OPERATOR_GUIDE.md#cw-call-protection-and-skimmer-scores)
- Related ADRs: ADR-0005, ADR-0368, ADR-0369, ADR-0385, ADR-0446, ADR-0447
- Extends: ADR-0385's release rule

## Release impact

```yaml
id: cw-established-call
title: Fewer real CW stations renamed
audience: [configuration, server]
summary: A CW call that at least three skimmers had verified on the band in the last 12 hours is no longer renamed to a call that is clearly different from it. CW skimmers are also scored only by their one-letter misses, so far fewer are ignored.
reason: In a contest weekend that played no part in the design, renames of real stations fell from 2,233 to 563 spots while more miscopied calls were fixed.
operator_action: optional
recommendation: "To adopt both in a private pipeline.yaml, first copy data/rbn/priors/spotter_reliability_cw_near_miss.txt into place, then set call_correction.cw_established_call_enabled to true and name that file in call_correction.spotter_reliability_file_cw. Change both together, since the new scores alone looked slightly worse on ordinary days."
impact: "Kept calls often show P or ? and can wait up to 60 seconds in the stabilizer. Private settings behave as before until edited. The earlier CW score file still ships. Support-agent docs impact: Required."
configuration:
  - file: pipeline.yaml
    setting: call_correction.cw_established_call_enabled
    change: added
    shipped: enabled
    omitted: disabled
    activation: restart
  - file: pipeline.yaml
    setting: call_correction.spotter_reliability_file_cw
    change: changed
    shipped: data/rbn/priors/spotter_reliability_cw_near_miss.txt
    omitted: general table used for CW
    activation: restart
references: [ADR-0466, ADR-0447, ADR-0446, ADR-0385, ADR-0369, ADR-0005]
```
