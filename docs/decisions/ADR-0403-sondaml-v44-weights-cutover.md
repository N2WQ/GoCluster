# ADR-0403: SondaML v4.4 Weights Cutover (`0x08ab5d77`)

- Status: Accepted
- Date: 2026-12-02
- Decision Origin: Design

## Context

GoCluster's embedded pure-Go propagation prior (`internal/propprior`, SondaML) previously shipped frozen v4.3 weights (`0x857c390f`) under the `format_version = 4` / 31-feature HFPR binary contract. On the 12.34M-spot CQ WW CW leave-one-receiver-out (LORO) evaluation (`data/prop_loro_weekend/scorecard.md`), v4.3 exhibited a sharp high-latitude cold collapse (`65–70°` geomag MAE `24.50 dB` / `53.18%` FalseClosed; `>=70°` MAE `60.04 dB` / `97.54%` FalseClosed) and a 20m SFI=150 vs. SFI=91 solar-flux inversion.

SondaML v4.4 (`crc32=0x08ab5d77`, `116,284` bytes, `dims=(31,128,128,64,2)`, `sigma_floor=2.0`, `lp_min_dist_km=4000.0`, `mu_floor=-120.0`, unchanged `ocean_mask_0p5deg.bin` CRC `0xc380b37e`) was trained in `hf-prop-lab` as a drop-in `format_version = 4` swap to mitigate the high-latitude negative-weight cliff and solar-flux inversion while preserving zero-allocation inference.

## Decision

1. **Drop-in weights & golden-vector cutover (`internal/propprior/`):**
   - Replace `internal/propprior/assets/prior_weights.bin` with SondaML v4.4 (`116,284` bytes, IEEE CRC-32 `0x08ab5d77`) and `internal/propprior/testdata/golden_test.json` (`1,000` vectors).
   - Update `EmbeddedWeightsCRC32` in `internal/propprior/loader.go` from `0x857c390f` to `0x08ab5d77`.
   - Keep `format_version = 4`, 31-feature schema, `ocean_mask_0p5deg.bin` (`0xc380b37e`), and all inference math unchanged.
2. **Update `cmd/prop_loro` version labels:**
   - Update `"v4.3"` labels/comments in `cmd/prop_loro/report.go`, `cmd/prop_loro/main.go`, and `cmd/prop_loro/engine.go` to `"v4.4"`.

## Verification Evidence

- **Golden parity & runtime invariants (`internal/propprior`):**
  - `TestGoldenParity1000Vectors`: `max_feat_diff=4.441e-16`, `max_out_diff=6.866e-05 dB` (`< 1e-4 dB`).
  - Exact `0.0` reciprocity (`Predict(A->B) == Predict(B->A)`).
  - `TestPredictZeroAllocs`: `0 allocs/op`.
- **12.34M-spot CQ WW CW LORO benchmark (`v4.4 + T_mode` vs. `v4.3` baseline, `runner_calls=0`):**
  - **Overall Pure Prior (`12,341,745` spots):** MAE `13.92` → `13.30 dB` (`-7.73 dB` vs. VOACAP `21.02`), Bias `+2.75` → `+2.14 dB`, ±1 Tier `70.3%` → `72.7%`, `|z|<=1/<=2` `54.4/86.6%` → `59.2/91.1%`.
  - **Fallback-Hit (All Insufficient, `3,526,691` spots):** MAE `14.49` → `13.25 dB`, FalseClosed `14.58%` → `13.61%` (vs. VOACAP `17.74%`), ±1 Tier `78.2%` → `81.9%` (beating VOACAP `81.2%`).
  - **Fallback-Hit (No p50, `516,001` spots):** MAE `15.96` → `13.98 dB`, FalseClosed `19.23%` → `15.94%` (vs. VOACAP `22.30%`), ±1 Tier `65.8%` → `72.4%` (beating VOACAP `69.0%`).
  - **`ByModeNonPolar` CW (`2,349,442` spots):** MAE `20.80` → `16.21 dB`, FalseClosed `16.43%` → `12.50%` (beating VOACAP `16.68%`).
  - **`GeomagCliff`:** `60–65°` All HF MAE `14.70` → `12.95 dB` / FC `16.12%` → `12.57%`; `65–70°` All HF MAE `24.50` → `18.47 dB` (beating VOACAP `21.45`) / FC `53.18%` → `33.02%`; `>=70°` All HF MAE `60.04` → `47.37 dB` / FC `97.54%` → `88.86%`; North-NA ↔ EEU 20m FC `19.37%` → `8.46%` (beating VOACAP `12.73%`).

## Alternatives considered

1. **Stay on v4.3 (`0x857c390f`) with `T_mode` only:** Rejected because v4.4 delivers substantial high-latitude (`60–70°`, North-NA ↔ EEU) and Fallback-Hit MAE/±1-Tier/`|z|` gains as a zero-code-risk drop-in binary swap.

## Consequences

### Benefits
- Beats VOACAP across every Fallback-Hit metric (MAE, FalseClosed, ±1 Tier) and improves `60–70°` high-latitude accuracy and uncertainty calibration (`|z|<=2` `86.6%` → `91.1%`) with zero runtime overhead.
- Instant rollback requires only restoring the previous `prior_weights.bin`, `golden_test.json`, and `EmbeddedWeightsCRC32`.

### Residual Risks & Tradeoffs
- **Non-polar FT8 (`T_ft8 = 0.0`):** MAE shifted slightly from `11.24` → `12.04 dB` (still `-9.16 dB` better than VOACAP `21.20`) and FalseClosed rose from `5.00%` → `8.11%`.
- **Extreme polar (`>=70°`) and `20m NA↔JA`:** Improved over v4.3 (`-12 dB` MAE at `>=70°`, `-2.9 pts` FC on `20m NA↔JA`), but a cold gap remains relative to VOACAP (`88.9%` vs. `44.8%` FC at `>=70°`; `29.5%` vs. `5.5%` FC on `20m NA↔JA`).

## Links
- Related ADRs: [ADR-0383](ADR-0383-propprior-fallback-voacap-cutover.md), [ADR-0393](ADR-0393-sondaml-live-cache-isolation.md), [ADR-0402](ADR-0402-sondaml-mode-offsets-and-option-r3-rel.md)
- Related tests: `internal/propprior/golden_test.go`, `internal/propprior/loader_test.go`, `pathreliability/prop_prior_fallback_test.go`, `telnet/prop_prior_integration_test.go`, `cmd/prop_loro/loro_test.go`
- Related docs: `docs/decision-log.md`, `docs/decisions/current-path-voacap-contract-map.md`
- Related TSRs: none
- Supersedes / superseded by: updates the embedded SondaML weights artifact from [ADR-0383](ADR-0383-propprior-fallback-voacap-cutover.md)
