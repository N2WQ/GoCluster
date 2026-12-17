# ADR-0393: SondaML Live Cache Isolation

- Status: Accepted
- Date: 2026-12-01
- Decision Origin: Troubleshooting chat

Current-contract note: [ADR-0426](ADR-0426-show-prop-projected-space-weather.md)
supersedes only the `SHOW PROP` request-time weather clause below. Outlook
rows now use projected per-hour weather. The live cache decisions remain
accepted.

## Context

The SondaML model uses exact Maidenhead grid centers. Reusing a prediction
by H3 region can change a spot rating and its `PATH` filter result. Live
ratings and outlook rows used the same cache even though their weather inputs
are evaluated at different times. Both failures were reproduced locally.
[TSR-0153](../troubleshooting/TSR-0153-sondaml-cache-interference.md)

## Decision

- Identify a live entry by the unordered pair of exact endpoint centers,
  band and UTC time bucket, with weather generation gating hits. Derive
  endpoint identities from the same grid characters as model coordinates.
  The cache stores raw predicted SNR and uncertainty. Receive noise is
  applied per request.
- Keep the fixed 64-shard, four-way cache. The two endpoint IDs and band fit
  into one 64-bit word alongside the 64-bit time bucket. This preserves the
  pointer-free slot and backing footprint. The configured capacity is
  256 to 262,144 entries, with 16,384 by default. Later live requests in
  the same bucket can reuse the prediction already cached for that bucket.
- For `SHOW PROP`, use weather evaluated at request time for each band's
  hourly calculations. Keep its results in the request. The live cache
  serves live ratings and read-only diagnostic probes of exact live entries.
  Cache telemetry describes this live cache.

## Alternatives considered

- A second bounded cache could reuse outlooks, but would need to distinguish
  forecast origin as well as target hour and would add retained state and
  eviction work. Direct computation has a per-command limit of nine bands
  and 24 hourly predictions per band.

## Consequences

- Nearby locators may share fewer predictions. Repeated outlooks recompute
  their hourly rows, increasing CPU per command. The 216-prediction limit is
  per command. Concurrent sessions can issue separate commands.
- Observed p50 diagnostics may report fewer cache hits because requests for
  outlooks no longer warm the live cache.
- Use the existing configuration and runtime metrics. Confirm latency and
  CPU headroom under representative mixed load before wider rollout.

## Links

- Previous cache decision in [ADR-0383](ADR-0383-propprior-fallback-voacap-cutover.md).
- Reproduction in [TSR-0153](../troubleshooting/TSR-0153-sondaml-cache-interference.md).
- Coverage in `pathreliability/prop_prior_fallback_test.go` and `telnet/prop_prior_integration_test.go`.
