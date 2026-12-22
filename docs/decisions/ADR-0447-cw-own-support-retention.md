# ADR-0447: CW own-support call retention

- Status: Accepted
- Date: 2026-12-22
- Decision Origin: Owner selection, Approved Scope Ledger v4

## Context

The live cluster keeps an incoming RBN CW call instead of the resolver's
rename only when frequency separation or burst/WPM with decay confirmation
qualifies ([ADR-0368](ADR-0368-opt-in-cw-call-retention.md),
[ADR-0369](ADR-0369-cw-call-retention-shipped-defaults.md)). Contest-log
scoring of ordinary replay ([ADR-0446](ADR-0446-replay-live-cw-retention.md))
found renames of real calls that many other skimmers had copied correctly.
On the labelled CQ WW and CQ WPX CW 2026 spots, the replay-only own-support
guard (variant d: eight other receivers, or three with a 150 Hz frequency
gap) cut the false-rename rate from 0.435% to 0.111%, while correct busted-
call fixes fell only from 73.57% to 73.43%. On two ordinary days
(2026-12-15/16) it lost 3 of 2,078 likely-genuine fix episodes (0.144%,
against the owner's 1% limit), using the contest logs' union of real calls as
the reference. The owner selected that variant, shipped enabled behind a
switch.

## Decision

1. A third safeguard, own support, runs in the shared
   `correctionflow.EvaluateCWRetention` after frequency separation and
   burst/WPM decline, at every live decision site: immediate, overflow and
   temporal release, and stabilizer release. Replay calls the same code.
2. Population: RBN skimmer CQ CW reports with ordinary correction on, the
   same population as the other two safeguards. The original must pass the
   same license check that frequency separation uses.
3. Evidence: the frequency read that separation uses (decision bucket and its
   configured neighbors), read once at the decision time. Each distinct
   receiver other than the focal one, with positive weight, contributes its
   latest known frequency for the original; receivers of the winner may
   include the focal one. The guard abstains if any present slot lost
   evidence or was published after the decision time.
4. Rules, fixed in code: keep the original when at least 8 other receivers
   report it (`cw_own_support_retained`), or when at least 3 of them have a
   known frequency and their median is 150 Hz or more from the winner
   receivers' median (`cw_own_support_gap_retained`). The comparison is
   binary64 as measured in replay, so a nominal 150.0 Hz gap between some
   frequencies can compute as 149.9999 Hz and decline. An even count uses the
   mean of the middle two.
5. A retention has the same effects as the other two: the original call is
   emitted, the decision counts as a rejected rename under its reason, the
   decision line reports `outcome=retained`, and the rejected winner is
   handed to the family suppressor (ADR-0385). The guard sets no confidence.
6. Switch: optional `call_correction.cw_own_support_enabled`, explicit
   boolean, omitted or `false` disables it, the supplied `pipeline.yaml`
   enables it. Null or non-boolean values are rejected (ADR-0369 pattern).
7. Replay: the guard follows the switch. `-own-support-guard`,
   `-own-support-gap-hz` and `-own-support-gap-k` now override it: any one of
   them replaces the whole rule set, a rule whose flag is omitted is off, and
   flags that leave both rules off disable the guard. All-zero flags are not
   an experiment (study modes still refuse every ordinary replay flag on the
   command line). The manifest records
   the rule set that ran and whether it came from configuration or flags,
   and a CustomSCP seed must match it; a seed written before ADR-0447 with
   own-support flags therefore no longer qualifies. The replay-only reason names
   `own_support_retained` and `own_support_gap_retained` become the shared
   names above; `callcorr_truth` reads both manifest forms.

This supersedes [ADR-0446](ADR-0446-replay-live-cw-retention.md) decision 4
(unchanged replay now needs all three switches off) and decision 5 (the
own-support flags override a shipped guard instead of adding a replay-only
one). It amends [ADR-0385](ADR-0385-cw-retention-telnet-visibility.md):
besides frequency separation, own support can supply a fresh veto on a
temporal or stabilizer release.

## Alternatives considered

1. Count rule only (K=8). Rejected by the owner: the gap rule adds the kept
   calls whose receivers sit on a distinct frequency.
2. Ship the switch disabled. Rejected by the owner: the measured false-rename
   reduction applies to every node using the supplied configuration.
3. YAML thresholds. Rejected by the owner: a switch only; replay flags serve
   measurement.

## Consequences

### Benefits

- Real calls copied by many skimmers are no longer renamed into a
  neighbouring spelling.

### Risks

- Live frequencies are skew-corrected; replay's are raw. The gap rule (about
  15% of guard retentions in replay) is unmeasured on corrected frequencies.
- About 35% of guard-kept spots in replay would be delayed 5–60 s by the
  stabilizer (`P` or `?` glyph) instead of going out at once as a renamed
  call; the delayed recheck uses later evidence and can still rename or
  abstain. With a private `stabilizer_timeout_action: suppress`, a kept call
  that never gains recent support is dropped instead of delivered renamed.
  Replay does not simulate that recheck.
- Live also counts human and peer CW reporters of the original; replay sees
  RBN rows only. Ordinary-day effect is measured only by the quiet-day proxy.
- Cost. A first pass counts distinct original receivers only up to what the
  rules need, so an original with 8 or more receivers is decided in about
  0.3 µs without allocation even at the live bound (16 candidates × 256
  receivers in each of five buckets). The slowest decision is the gap rule
  with 3–7 original receivers against a replacement reported by 256 receivers
  in every bucket: about 0.36 ms and 208 KB, because the winner's evidence must
  be collected and sorted. Calls with a slash, or lowercase input, can
  allocate when their vote key is normalized.

### Operational impact

- Nodes using the supplied configuration keep more original CW calls after a
  restart. A private configuration without the key keeps today's behavior.
- To disable, set `cw_own_support_enabled: false` and restart.

## Links

- Related tests: `internal/correctionflow/cw_own_support_test.go`,
  `internal/cluster/cw_own_support_delivery_test.go`,
  `config/call_correction_selective_test.go`,
  `cmd/rbn_replay/cw_retention_test.go`,
  `cmd/callcorr_truth/replay_caveat_test.go`
- Related docs: [CW safeguards](../cw-call-correction-branch.md),
  [rbn_replay](../rbn_replay.md), [configuration](../../data/config/README.md)
- Related ADRs: ADR-0368, ADR-0369, ADR-0385, ADR-0446
- Supersedes: ADR-0446 decisions 4 and 5; amends ADR-0385's release rule

## Release impact

```yaml
id: cw-own-support-retention
title: Keep CW calls that many skimmers copied
audience: [configuration, server]
summary: A third CW safeguard keeps an RBN skimmer's callsign instead of renaming it when at least eight other skimmers report the same call, or three report it 150 Hz or more from the proposed replacement.
reason: Contest-log checks found real CW calls renamed into a neighbouring spelling although many skimmers had copied them correctly.
operator_action: optional
recommendation: Add call_correction.cw_own_support_enabled to a private pipeline.yaml to choose the behavior explicitly; omitting it leaves the safeguard off.
impact: "Kept calls can be held by the stabilizer for up to 60 seconds as probable instead of being delivered at once under the replacement. An older executable warns about the unknown key and does not run the safeguard. Support-agent docs impact: Required."
configuration:
  - file: pipeline.yaml
    setting: call_correction.cw_own_support_enabled
    change: added
    shipped: enabled
    omitted: disabled
    activation: restart
references: [ADR-0447, ADR-0446, ADR-0385, ADR-0369, ADR-0368]
```
