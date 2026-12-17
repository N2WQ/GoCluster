# ADR-0426: SHOW PROP per-input space-weather projection

- Status: Accepted
- Date: 2026-12-17
- Decision Origin: Design

## Context

`SHOW PROP` held request-time space weather for every outlook hour
([ADR-0393](ADR-0393-sondaml-live-cache-isolation.md)). A storm therefore
stayed at full strength for the whole day. The store's gap policy, built for
feed outages, holds a value for six hours and then halves its distance from
quiet every six hours. A separate, non-steered scientific review on GFZ Hp30,
OMNI2 and F10.7 data (fit 2013-2019, test 2020-2026, 10-day block bootstrap)
measured very different persistence per input: Bz about 4.75 h, Hp30 about
16 h, Dst about 28 h and solar-wind speed about 75 h.

## Decision

Every outlook row, including the row for the current hour, takes its weather
from `SpaceWeatherStore.EvaluateOutlook`, which reads one published state.

- Each target is evaluated at the later of the row hour and the request time.
- Bins up to each series' newest observation keep exactly the values
  `Evaluate` uses, including its handling of gaps inside the history.
- Each later bin is `mean + (last - mean) * exp(-k / tau)`, with `k` counted in
  bins since that series' newest observation:

  | Input | Mean | e-folding time |
  | --- | --- | --- |
  | Hp30 | 1.8 | 16 h |
  | Bz_gsm (signed, rectified afterwards) | -0.1 nT | 4.75 h |
  | Solar-wind speed | 423 km/s | 75 h |
  | Dst | -11 nT | 28 h |
  | Daily observed SFI | held at its last observed day | none |

- The model's windowed features are rebuilt from observed plus projected bins.
- A series with no observation keeps `Evaluate`'s quiet defaults.
- The constants are fixed in code, not configuration.

With complete data up to the request, the current-hour row equals the
request-time weather used before. Live spot ratings keep `Evaluate`.

## Alternatives considered

- Hold request-time weather (previous contract): worst at every lead after
  the first hour.
- Evaluate the gap policy at each row hour: better than holding but keeps Bz
  too long and relaxes solar wind and Dst too fast.
- Gap policy with solar-wind speed held: close to this decision after 12 h,
  no improvement in the first 6 h.
- Reset to quiet values: about 10 dB mean error, mostly from SFI.
- Keep the current-hour row identical to the live rating: a step between the
  first two rows whenever feeds are late.
- An external forecast feed: none is available today.

## Consequences

### Benefits

The input-projection error falls at every tested lead. For disturbed
origins, the mean absolute SNR error is:

| Lead | Hold | This decision |
| --- | --- | --- |
| 6 h | 4.73 dB | 3.80 dB |
| 12 h | 5.65 dB | 4.42 dB |
| 23 h | 6.66 dB | 5.21 dB |

These are errors against the model run on the inputs that actually
occurred, not accuracy against real contacts.

### Risks

- Storm onsets and solar-wind arrivals are never anticipated. Late in a storm
  the outlook reads about 2 dB optimistic.
- Hp3012hMax is under-estimated beyond about 12 h.
- DstRecovery grows while DstNow relaxes and Dst24hMin holds.
- The constants come from definitive data and zero-delay origins; live feeds
  are real-time. The means likely depend on solar-cycle phase.
- When feeds are late, the current-hour row differs from live spot ratings:
  slightly when a feed is minutes to an hour late, by several dB during storms
  or when a feed is hours stale.
- A long-dead feed relaxes to the mean above, not to `Evaluate`'s quiet value.
  During an SFI outage longer than three days, outlook rows hold the last SFI
  while `Evaluate` decays it toward 120.

### Operational impact

No configuration change. Each outlook row adds one bounded window evaluation
with no heap allocation. Rolling back restores held weather.

## Links

- [ADR-0393](ADR-0393-sondaml-live-cache-isolation.md) (SHOW PROP weather clause superseded)
- [TSR-0153](../troubleshooting/TSR-0153-sondaml-cache-interference.md)
- [Projection](../../internal/propprior/spaceweather.go)
- [Projection tests](../../internal/propprior/spaceweather_outlook_test.go)
- [Outlook tests](../../pathreliability/prop_prior_fallback_test.go)
