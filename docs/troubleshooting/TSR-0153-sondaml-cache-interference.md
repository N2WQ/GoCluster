# TSR-0153 - SondaML cache interference

Status: Monitoring
Date Opened: 2026-12-01
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: path reliability, SondaML, Telnet
Trigger Source: Chat request
Led To ADR(s): ADR-0393

## RCA Summary

The order of sparse-path ratings could change which subscriber received a
spot. An outlook command could also change a later live rating. Both cases
reproduced on Windows with the shipped configuration and model.

## Triggering Request

On 2026-12-01, the owner shared Rado's Windows reproductions, asked for a
surgical fix, and approved Scope Ledger v2.

## Symptoms and Impact

- At 15:00 UTC on 2026-01-01, a 20 m CW spot to FN65 independently rated HIGH
  (+14 dB) from FN20 and UNLIKELY (−13 dB) from FN31. The two user grids share
  one H3 region. With a shared cache, their `PATH=HIGH` rules both passed or
  both rejected according to which client was evaluated first.
- A 40 m `SHOW PROP` from FN20 to JO22 in simulated feed staleness caused a
  live request ten hours later to report −61 dB instead of −62 dB. Both
  results were CLOSED. In the opposite direction, a live rating at 16:04:45
  UTC replaced the outlook's 16:00 UTC prediction in quiet weather.

## Hypotheses and Tests

- The grid issue reproduced on the same spot, clock and model with evaluation
  order as the only change. Each cold result was stable.
- In the outage fixture, no weather publication occurred between the command
  and the later live request. The completed-bin windows and weather features
  evolved while the publication generation stayed constant. That rules out a
  new publication as the cause of the score difference.

## Root Cause or Best Current Explanation

SondaML scored the exact grid centers while its cache identified each
endpoint by its H3 observation region. The shared cache also accepted both
live inputs and outlooks. An outlook carries weather from its request time,
while a live rating uses conditions evaluated when the spot is rated.

## Decision Linkage

[ADR-0393](../decisions/ADR-0393-sondaml-live-cache-isolation.md) keys the live
cache by exact endpoints and computes outlooks independently per request.

## Verification and Monitoring

Provider tests distinguish request-time and target-time weather against direct
model results. Telnet tests exercise both filter orders and the actual
`SHOW PROP` command. Compare the live fallback miss rate, CPU headroom, spot
delivery latency and queue/drop counts under representative load before a
wider rollout. The reproductions establish local behavior with sparse
observations. Production frequency and impact remain unmeasured.
