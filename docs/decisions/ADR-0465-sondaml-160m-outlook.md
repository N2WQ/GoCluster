# ADR-0465: SondaML hourly outlook on 160m

- Status: Accepted
- Date: 2026-12-30
- Decision Origin: Design

## Context

FR was trained with a nominal 160m frequency of 1.836 MHz. The hourly
outlook shared its band check with ordinary live fallback, which excludes
160m to protect the rules for sparse CW reports and the native sunlight
estimate. As a result, the command rejected 160m before inference.

## Decision

Include 160m in every enabled SondaML outlook. In the all-band grid it
precedes the configured bands, preserving their order. The shipped grid
has ten rows. A private configuration listing only 20m now shows 160m
and 20m. Explicit requests and the console use the same single-band
forecast. Keep the current inputs, model outputs and wire format.

Use 1.836 MHz for all supported modes, even if the optional live CW
settings are absent, disabled or specify another frequency. Keep the
existing grid centers, UTC hours, projected weather, mode offsets,
receive noise adjustment and class boundaries. Apply FR's existing
whole-path v4.4 fallback for excluded geometry. Forecasts remain
independent of live reports and both live caches.

The operator panel counts one result per accepted 160m forecast window.
Ready means all requested hours were computed. Unavailable covers invalid
endpoints. Failed means inference returned an error and the incomplete
window was discarded. Rejected commands never reach the provider.
Three cumulative atomic counters reset on process start. No per-request
data is retained. These counts measure provider health only.

## Alternatives considered

1. Adding 160m to the ordinary frequency list would expose the live fallback
   to paths governed by different evidence rules.
2. Reusing the live CW switch would hide the outlook on some upgraded nodes
   and would couple digital forecasts to a CW setting.
3. A separate switch would allow an independent rollback. The owner chose
   to include the band everywhere SondaML outlooks are active.

## Consequences

### Benefits

Operators can compare the same point-to-point forecast across all ten
bands without changing configuration or supplying new inputs.

### Risks

FR can substantially underestimate distant 160m signals. A forecast of
CLOSED can coexist with a live reception. Reports of decoded signals
alone cannot establish contact probability or future hourly accuracy.
Keep the existing live CW monitoring criteria separate.

### Operational impact

Install the new executable and restart at the normal upgrade. There is
no separate 160m outlook opt-out. Each all-band request adds one bounded
window of 1–24 hourly predictions, doubling the number of predictions
for nodes previously configured for a single band. Other bands retain
their frequencies and all live eligibility rules remain in force.

On a node with five configured bands, a normal all-band reply grows
from nine to ten lines. This reaches the default 30-second automatic
Telnet reading pause. Type `RESUME` to continue sooner. Missed spots
are not replayed. The shipped grid already crossed that threshold.
The automatic pause does not apply to JSON sessions.

## Verification

Compare the first hour on all ten shipped bands against the independently
evaluated NumPy FR checkpoint for JO22 to FN20 at 23:00 UTC on 31 December
2026 with quiet weather. Its 160m prediction is −22.23219442 dB on the
100 W reference scale. The tolerance is 0.0001 dB for float32 inference.
Verify the next UTC day, excluded geometry, CW and FT8 display,
failure accounting, private configurations and isolation from live ratings.

## Links

- Extends [band routing](ADR-0383-propprior-fallback-voacap-cutover.md)
  without changing the live [CW blend](ADR-0453-160m-cw-sparse-blend.md).
- Preserves [cache isolation](ADR-0393-sondaml-live-cache-isolation.md),
  [weather projection](ADR-0426-show-prop-projected-space-weather.md),
  [command format](ADR-0427-show-prop-grid-and-machine-record.md) and
  [model selection](ADR-0464-sondaml-fr.md).
- [Numerical checks](../../pathreliability/prop_prior_outlook_test.go),
  [command tests](../../telnet/prop_prior_integration_test.go) and
  [operator guide](../OPERATOR_GUIDE.md#reading-show-prop).

## Release impact

```yaml
id: sondaml-160m-outlook
title: Hourly SondaML forecasts now include 160m
audience: [server, console, configuration, website]
summary: SHOW PROP lists 160m first. Try SHOW PROP JO22 160m FT8 or open a 160m spot in the console.
reason: The model supports 160m but the command previously rejected the band.
operator_action: none
impact: No configuration change is needed. Live ratings stay the same. The extra row can trigger a Telnet reading pause on custom grids. Type RESUME to continue. Path Predictions counts 160m forecasts. Distant signals can be stronger than predicted.
configuration:
  - file: path_reliability.yaml
    setting: "@text"
    change: changed
    shipped: comment only
    omitted: no effect
    activation: none
references: [ADR-0465, ADR-0464, ADR-0453, ADR-0427]
```
