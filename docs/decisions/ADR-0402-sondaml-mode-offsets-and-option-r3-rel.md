# ADR-0402: SondaML Per-Mode SNR Offsets (`T_mode`), Beacon Offset, and Option R3 `REL`

- Status: Accepted
- Date: 2026-12-02
- Decision Origin: Design

## Context

`internal/propprior` (SondaML) outputs `(SnrTotal, SigmaTotal)` on a **100 W WSPR reference scale** (2500 Hz noise bandwidth). Under [ADR-0383](ADR-0383-propprior-fallback-voacap-cutover.md), `PropPriorFallback` applied only a single global `snr_offset_db` (`0.0`) and evaluated `REL = P(SNR >= req_snr_db)` against a single global `req_snr_db` (`-24.0` dB).

Because both SondaML and `mode_thresholds` already share the 2500 Hz reference bandwidth (live ingest `mode_offsets` already strips RBN's `-7 dB` and PSK's `-19 dB`), comparing raw 100 W WSPR predictions directly against CW, RTTY, and SSB thresholds omitted the link-budget and station-population offset between 100 W WSPR transmitters and everyday CW/RTTY/SSB stations. Conversely, naively adding a positive `T_mode` while keeping `REL` evaluated against `-24.0` dB (Option R2) would mix scales and inflate `REL` on closed CW/SSB paths, while letting CW beacons inherit `T_cw` would over-predict weak omnidirectional beacons.

## Decision

1. **Configurable per-mode translation offsets (`prop_prior_fallback.mode_snr_offsets_db`):**
   - Add `mode_snr_offsets_db` (`map[string]float64`) under `prop_prior_fallback` in `data/config/path_reliability.yaml` (required when `prop_prior_fallback:` is present; section remains optional-when-omitted for backward compatibility).
   - Ship conservative everyday-station defaults: `ft8: 0.0`, `ft4: 0.0`, `cw: 8.0`, `rtty: 6.0`, `psk: 0.0`, `usb: 6.0`, `lsb: 6.0`. Unknown or omitted modes default to `0.0` dB; explicit empty mapping `{}` and explicit `0.0` values are valid.
   - Reject `null` mappings, entry-level `null` values, non-mappings, empty keys, case-insensitive duplicate keys, and non-finite or out-of-range values outside `[-20.0, +20.0]` dB.
2. **Separate beacon offset (`prop_prior_fallback.beacon_snr_offset_db`):**
   - Add `beacon_snr_offset_db` (required when `prop_prior_fallback:` is present, finite in `[-20.0, +20.0]` dB, shipped default `0.0`) and `IsBeacon bool` on `VOACAPClosedRequest`.
   - When `IsBeacon` is true (including defensive propagation from `res.BeaconRX` in `telnet/server.go`), SondaML applies `beacon_snr_offset_db` rather than inheriting `mode_snr_offsets_db[mode]`.
3. **Dimensionally consistent Option R3 `REL`:**
   - Evaluate quiet-baseline (pre-`SET NOISE`) `REL` on the shifted SNR `SnrTotal + snr_offset_db + offsetDB` against `mode_thresholds[mode].unlikely`, falling back to `prop_prior_fallback.req_snr_db` (`-24.0` dB) when `mode` has no `mode_thresholds` entry (e.g., `wspr` or unknown/empty mode).
   - For beacons (`IsBeacon: true`), `offsetDB` is `beacon_snr_offset_db` while R3 `reqSNR` uses `mode_thresholds[mode].unlikely` (falling back to `req_snr_db`).
4. **Uniform surface coverage & zero-allocation cache invariance:**
   - Apply `T_mode`, `beacon_snr_offset_db`, and Option R3 `REL` uniformly across live sparse fallback (`CheckForecastDetailed`), `SHOW PROP` (`CheckForecastWindowWait`/`CheckForecastWindow`), `VOACAP p50 compare (5m)` (`CheckCachedForecast`), and offline `cmd/prop_loro` (`processSpot`; band-level negative sampling in `flushHour` has no spot mode and evaluates on `("", false)` quiet baseline).
   - Keep the reciprocal cache keyed and stored on raw unshifted `(SnrTotal, SigmaTotal)` so cache memory and cross-mode sharing remain unchanged, and pre-resolve mode calibration entries in `NewPropPriorFallback` to preserve `0 B/op, 0 allocs/op` on hot-path lookups.
   - Leave legacy `voacap_fallback` and `native_160m_fallback` untouched.

## Alternatives considered

1. **Hardcode `T_mode` in Go:** Rejected because `T_mode` is an empirical/operational calibration parameter (not a pure physics constant) and belongs in `path_reliability.yaml` alongside `snr_offset_db`, `mode_offsets`, and `mode_thresholds`.
2. **Option R2 (`REL` on shifted SNR vs. fixed `req_snr_db: -24.0`):** Rejected as dimensionally invalid; a closed CW path (`-29 dB` raw + `+10 dB` = `-19 dB`) would report `73.4%` REL against `-24 dB`.
3. **Option R1 (`REL` on unshifted SNR vs. `-24.0`):** Valid as a mode-independent physical path-existence gate, but decoupled from mode usability on USB/LSB, FT4, PSK, and beacons. Option R3 was selected for dimensional consistency with per-mode thresholds.
4. **Let beacons inherit `T_cw`:** Rejected because low-power omnidirectional CW beacons do not match everyday/DX CW station link budgets.

## Consequences

### Benefits
- Everyday CW, RTTY, and SSB SondaML sparse-path predictions and `SHOW PROP` outlooks align with real-world everyday station link budgets while remaining YAML-tunable.
- `REL` gates are dimensionally consistent with each mode's `unlikely` floor, and `VOACAP p50 compare (5m)` directly measures agreement with live p50 buckets.
- Zero extra reciprocal-cache memory and `0 allocs/op` hot-path behavior are preserved.

### Risks & Operational Impact
- **Private config migration:** Existing private `data/config.local/path_reliability.yaml` files that already define `prop_prior_fallback:` must add `mode_snr_offsets_db` and `beacon_snr_offset_db` on upgrade (configs that omit `prop_prior_fallback:` remain unaffected).
- **Empirical tuning:** Shipped defaults are conservative everyday starting points, not band-stratified empirical fits, and do not add station-power heterogeneity variance to `SigmaTotal`.

## Links
- Related ADRs: [ADR-0383](ADR-0383-propprior-fallback-voacap-cutover.md), [ADR-0393](ADR-0393-sondaml-live-cache-isolation.md)
- Related tests: `pathreliability/prop_prior_fallback_test.go`, `telnet/prop_prior_integration_test.go`, `config/public_release_config_test.go`, `cmd/prop_loro/loro_test.go`
- Related docs: `data/config/README.md`, `pathreliability/README.md`, `data/config/PATH_PREDICTIONS.md`, `docs/decisions/current-path-voacap-contract-map.md`, `docs/decision-log.md`
- Related TSRs: none
- Supersedes / superseded by: refines SondaML SNR offset and `REL` floor behavior from [ADR-0383](ADR-0383-propprior-fallback-voacap-cutover.md)
