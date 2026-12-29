# ADR-0462: Let copies of one peer spot share a flood charge

- Status: Accepted
- Date: 2026-12-28
- Decision Origin: Design

## Context

A node with many partners receives the same spot from each of them. Flood control
runs before duplicate removal and charged every arrival. With ten partners, one
spot used ten of a spotter's twelve PEER charges a minute and the third spot in
that minute was refused. Refused arrivals are charged too, so the block held for
as long as spots kept coming.

One week of production records (22-28 December 2026) held 26,484 refused arrivals
from 750 spotters. All were PEER arrivals on the reporting-station rule. The
records cannot show how many different spots were lost, and no figure is claimed.

## Decision

For PEER spots on the reporting-station (`decall`) rule, copies of one spot share
a charge. Every other rule and source still charges each arrival. Limits, actions
and the counting of refused arrivals do not change.

**What is a copy.** These must all match: the spotter as sent, including SSID and
`-#`; the normalized DX call; the original time; the frequency to 10 Hz; and the
original comment without outer spaces. Frame type, hop, origin node and spotter IP
differ by route and are ignored. Any other difference makes it another spot.

**How often a spot is charged.** As often as its busiest single peer delivered it.
Another peer's delivery of a charge already made is free. The same peer sending the
spot again is a repeat and is charged. A free copy adds nothing to the allowance
and is refused only while the spotter is already over the limit.

**Who delivered it.** Each enabled peer has a fixed number from 1 to 64. Its
inbound and outbound sessions share it and it survives reconnects. A delivery
without a number is charged.

**Bounds.** One table holds 8,192 records for one limit window from the first
arrival. A record is a 128-bit seeded fingerprint, a time and small counters, with
no spot text. Each arrival removes at most two expired records, oldest first. Live
records are never evicted. When the table is full or a counter is at its maximum,
the arrival is charged as before. There is no goroutine, timer or setting.

**Visibility.** The console and the system log show free copies and untracked
copies since startup. Flood event records for this rule gain `free_copies`.

## Alternatives considered

1. Raise the limit. The right number depends on how many partners carry a spot,
   and it would also let one spotter flood through one partner.
2. Remove duplicates before flood control. Repeated posts would then cost nothing.
3. Match on calls and frequency only. Different reports, such as `UP 2` and
   `UP 5`, would merge and hide real traffic from the limit.
4. Charge by the busiest peer's total for the spotter. A peer that carries only
   part of the traffic then hides spots that arrived elsewhere.
5. Keep the records in a Go map. The constant insertion and removal cost about
   600 ns per arrival, about three times a fixed array of buckets.

## Consequences

### Benefits

- Being well connected no longer uses up a spotter's allowance.
- A new spot still costs a charge, whichever peer brings it.
- The cost of the table is fixed and visible.

### Risks

- The benefit in production is unproven until the new totals are seen.
- The other three rules still count copies. With ten copies each, a spotter with a
  reported IP is limited after 10 spots a minute, a DX call after 5 reports and an
  origin node after 25 spots. Refusals may now be credited to those rules.
- More arrivals pass: up to 12 per connected peer for one spotter.
- When peers carry the same spots at different times, one peer can pass more in a
  short burst than it could alone. Each different spot is still charged.
- Two separate, fully identical posts that each arrive through a different peer
  are charged once.
- Partner software that changes a matched field makes its copies cost a charge.
- With forwarding on, extra admitted copies make extra license checks, normally
  from the cache. If the data is busy, slow or paused, a later copy of an
  unlicensed spot can be relayed when an earlier one was stopped.

### Operational impact

No setting changes. Restart to apply. To undo, return to the previous version.
Nothing is stored.

### Measurements

Old and new versions ran alternately on one Windows computer with 20 logical
processors. The target was at most 250 ns more per PEER arrival, fingerprint
included.

- **Quiet computer, 10 alternating runs:** a charged arrival cost 180 ns more, plus
  37 ns for the fingerprint of a 64-byte comment. The target is met.
- **Other programs using about half the processors, 60 short runs:** 182 ns more in
  the fastest run and 323 ns in the median, plus about 45 ns. The table is read from
  memory that those programs compete for. The target is not met under such load.
- **A spot with ten copies:** about 350 to 550 ns less per arrival, because free
  copies store nothing for the spotter.
- **Native RBN:** no difference beyond the noise, about 40 ns in the same test.
- **Memory:** a full table keeps 0.8 MB. No arrival allocates more than before.
- **Go map alternative:** about 600 ns more, measured on an earlier build.
- **Whole server:** 2,500 spots, each from eleven peers in 20 seconds, eight pairs of
  runs side by side. The slowest client's 99th percentile changed by a median of
  0.1 ms. Pairs of the old version differed by up to 4.8 ms. All spots were delivered
  and all 25,000 extra copies were free. Other programs were running, so a slowdown
  below about 5 ms would not show.
- Most of those runs, old and new, missed the harness's 5 ms target. This change does
  not address that.

## Links

- Related tests: [rule and limits](../../floodcontrol/peer_copies_test.go), [what is a copy](../../peer/spot_content_test.go), [real peer connections](../../internal/cluster/peer_copies_delivery_test.go), [speed](../../floodcontrol/peer_copies_bench_test.go), [whole path](../../internal/cluster/pc92_runtime_copies_test.go)
- Related docs: [flood configuration](../../data/config/README.md#flood-configuration), [peer README](../../peer/README.md#original-spot-admission-and-relay)
- Refines: [ADR-0062](ADR-0062-shared-ingest-flood-control.md), [ADR-0354](ADR-0354-peer-flood-verdict-and-retirement.md), [ADR-0410](ADR-0410-shipped-flood-suppression.md), [ADR-0425](ADR-0425-flood-event-log.md), [ADR-0460](ADR-0460-faithful-peer-spot-forwarding.md)

## Release impact

```yaml
id: peer-copies-share-flood-charge
title: Copies of a spot from several peers count once
audience: [server]
summary: When several peers deliver the same spot, it now uses one of the spotter's 12 spots a minute instead of one for every copy.
reason: On a node with many peers, copies used up the allowance and later spots from the same operator were blocked.
operator_action: none
impact: Spots that were blocked because of copies can now pass. Limits on the reported IP address, origin node and spotted station still count every copy. The console, system log and flood event log show how many copies were free.
configuration:
  - file: floodcontrol.yaml
    setting: "@text"
    change: changed
    shipped: comment only
    omitted: no effect
    activation: none
references: [ADR-0462, ADR-0062, ADR-0354, ADR-0410, ADR-0425, ADR-0460]
```
