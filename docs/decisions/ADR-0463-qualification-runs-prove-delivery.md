# ADR-0463: Qualification runs must prove their spots arrived

- Status: Accepted
- Date: 2026-12-29
- Decision Origin: Troubleshooting chat, Approved v3

## Context

Most PC92 runtime profiles send 10,000 new spots and 100,000 repeats a minute from
one spotter through one peer. Since commit `7e88be2c` the shipped flood control
refuses more than twelve arrivals a minute from one PEER spotter. `preflight`
then delivered two of 3,334 spots and reported only `test_failed: exit 1`.

The approved rate does not fit the shipped limits dependably. In a simulated five
minutes, traffic spread over 2,500 spotters and eleven peers lost 28,940 of 50,000
spots at 10,000 a minute and none at 8,000. The table that lets copies share a
charge remembers 8,192 spots a minute
([ADR-0462](ADR-0462-peer-copies-share-one-flood-charge.md)).

## Decision

**Count without blocking.** `preflight`, `peer-license`, `diagnostic-full`,
`warm-diagnostic`, `q1`, `q2`, `q3` and Q4 set the four flood actions to `observe`
after loading the shipped file. Limits, windows and table sizes stay as shipped,
so every arrival is still counted. `peer-copies` and `shipped-q1` keep the shipped
actions.

**Fail loudly.** A runtime run fails, with the reason first, when a required spot is
missing, the load differs from the plan, or flood control blocks anything. An
observe profile also fails when nothing was over a limit, because flood control was
then off. `peer-copies` fails when anything was over a limit, untracked or charged
twice. Its test is that charged arrivals equal spots, so a copy refused earlier at
the partner queue no longer fails a correct server.

**Do not trust the run's own total.** The wrapper compares the report with spot
counts written in the plan script.

**Stop when blocked.** Long runs check once a minute and end if flood control has
blocked anything. Other losses run to the end because the missing spot numbers are
evidence.

**Wait for the map.** The full-size map is confirmed after every node instead of
every sixteenth. The server holds 192 waiting records and disconnects a peer that
would exceed that.

## Alternatives considered

1. Spread the load over many spotters, nodes, addresses and peers. At the approved
   rate this works only by overflowing the spotter table or by exact timing. It also
   changes the traffic and cuts the peers certain to receive a spot from 15 to 5.
2. Raise the limits in the fixture. That hides the exception.
3. Turn flood control off. That removes its processing cost from the measurement.
4. Fail only when nothing arrives. The broken runs delivered two spots.

## Consequences

### Benefits

- Short profiles again measure a server that is doing its full work.
- A run that loses spots says how many and names flood control when it is the cause.

### Risks

- A pass in an observe profile says nothing about flood blocking. The ordinary flood
  tests cover that. `peer-copies` shows only that shipped settings pass a load that
  fits them.
- `shipped-q1` cannot pass until the owner chooses a rate that fits the shipped limits
  or accepts observe for it.
- Setup of the full-size map takes longer. Measured traffic is unchanged.

### Operational impact

None. Only qualification builds, their scripts and documentation change. Speed
limits, workloads and durations stay as they were. The guide lists the
profiles whose results made after `7e88be2c` are void until rerun.

## Links

- Refines [ADR-0299](ADR-0299-test-ownership-and-current-source-qualification.md).
- Applies [ADR-0461](ADR-0461-test-reliability-review.md).
- [PC92 qualification](../pc92-qualification.md)

## Release impact

```yaml
id: qualification-delivery-check
title: Load tests prove that their spots arrived
audience: [internal]
summary: Short load tests deliver every spot again, and a load test that loses spots now says so.
reason: Flood control had been blocking nearly all generated test spots, and the reports did not say so.
operator_action: none
references: [ADR-0463, ADR-0299, ADR-0462]
```
