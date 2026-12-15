# ADR-0408: Conjugate Gaussian Bayesian Fusion for Sparse HF Skywave Paths

- **Status:** Accepted
- **Date:** 2026-12-10
- **Related:** ADR-0383, ADR-0402, ADR-0403, `pathreliability/`, `telnet/server.go`, `internal/cluster/bootstrap.go`, `data/config/path_reliability.yaml`

## Current operational annotation

Path configuration is loaded at startup. Disabling Bayesian fusion in the
configuration takes effect after restart, not immediately in a running process.
Use `SET DIAG PATH` for `ppbay`/`ppbayc` diagnostics. `ActiveUnits()` uses
cap-admitted support in enforce mode and raw usable support in off/shadow.
The decision text below is retained as the historical record.

## Context

Previously, when a live HF skywave path (`80m`–`10m`) had fresh sparse observations (`HasP50 == true`, `Source == SourceInsufficient`), GoCluster applied discrete fallback rules against SondaML (`PropPriorFallback`):
- Prior `CLOSED` unconditionally overrode live sparse spots to `#` (`CLOSED`), even when 10+ live signals were being heard.
- Otherwise, sparse `p50` was only emitted if it matched SondaML's exact class (`Aligned`) or SondaML was 1 tier stronger and passed the `REL` gate (`SparseUpgrade`). All other disagreements fell back to blank `INSUFFICIENT`.

Arrival-causal offline holdouts on two separate multi-day events — CQ WW CW (`12.33M` held-out spots, `SFI=91`) and an ordinary 45-hour weekday capture (`12.94M` held-out spots, `SFI=119–121`, FT8/WSPR/FT4/CW) using the `v4.4` control prior — showed that conjugate Gaussian Bayesian fusion on sparse paths (`Bayes_SpOnly`, `σ_obs = 20 dB`, `ρ = 0.5`):
- Cut fallback MAE from `10.21` to `8.26 dB` on weekday (`12.92 → 9.95 dB` on CQ WW).
- Cut fallback false `CLOSED` from `11.0%` to `3.4%` (`13.6% → 3.7%` on CQ WW).
- Eliminated `20.0%` blank `INSUFFICIENT` cells on sparse paths, raising unconditional `±1`-tier coverage from `56.7%` to `76.2%` (`+19.5 pp`).
- Improved all 9 HF bands (`80m`–`10m`) and slashed `20m NA↔JA` (`17.88 → 9.84 dB`) and `>= 70°` polar (`22.62 → 13.71 dB`) fallback MAE by `8–9 dB`.

## Decision

1. **Scope (`Bayes_SpOnly`):** Apply conjugate Gaussian Bayesian fusion only when `res.Source == SourceInsufficient && res.HasP50` and `prop_prior_fallback.bayesian_fusion.enabled` is true with a finite positive `PriorSigmaDB`. Well-observed live paths (`SourceCombined`) remain 100% pure live; zero-observation and all-stale paths (`!HasP50`) retain existing prior-only `CLOSED` / `REL`-gated `OPEN` / `INSUFFICIENT` behavior.
2. **Routing Precedence:** Run Bayesian fusion **before** the legacy prior-only `ClosedForDB(voacapDB, ...)` short-circuit on both two-way (`pathResultWithClosedFallbackTrace`) and beacon RX-only (`pathResultWithBeaconReceiveFallback`) paths, as well as below per-user `SET PATHSAMPLES` floors.
3. **Math & Sample Inputs:**
   - Use decayed, cap-admitted `obsUnits = res.ObservedRecentSupport.ActiveUnits()` (never undecayed lifetime `ObservationCount`) and `R = max(1, res.ReceiverCount)`.
   - Effective sample size: `n_eff = n / (1 + rho * max(0, n/R - 1))`.
   - Clamp `sigma_0` to `[prior_sigma_floor_db, prior_sigma_ceil_db]` (`[4, 30]` dB); compute precision-weighted posterior `(postMu, postSigma)`.
   - Classify `postMu` with `ClosedForDB` (emitting `SourceBayesianFused`, `Class = "CLOSED"`, `Glyph = cfg.GlyphSymbols.Closed`, skipping solar R/G overrides, matching `PATH=CLOSED`) or `ClassForDB` (emitting `SourceBayesianFused` open).
   - Preserve observed `P50DB`, `HasP50`, and observed sampling provenance while recording `PosteriorDB`, `PosteriorSigmaDB`, and prior `VOACAPFT8SNRDB` distinctly.
4. **Configuration & Rollback:** Add optional-when-omitted `prop_prior_fallback.bayesian_fusion` (`enabled`, `obs_sigma_db`, `receiver_corr`, `prior_sigma_floor_db`, `prior_sigma_ceil_db`) to `data/config/path_reliability.yaml`. Setting `enabled: false` (or omitting the block) restores the prior discrete fallback behavior immediately without code changes.
5. **Diagnostics & Telemetry:** Emit `ppbay`/`ppbayc` (`bppbay`/`bppbayc` for beacon RX) in `SHOW DIAG` and log `bayesian_fused` / `bayesian_closed` (+ beacon RX and sparse-trace) counters in 5-minute propagation logs (`internal/cluster/bootstrap.go`).

## Consequences

- Sparse HF paths transition smoothly from the SondaML prior at `n = 0` to live evidence as `n` and receiver diversity grow, eliminating sharp cliff artifacts and prior-only false closures when live signals are actively being decoded.
- True false-opening rate on confirmed dead paths remains unmeasured by spot-only captures; `bayesian_fusion.enabled: false` provides instant operator rollback.
- Prior weight selection (`v4.4` control vs. future SondaML retraining) remains orthogonal and decoupled from Bayesian fusion.
