# `cmd/bandmap_eval`

Standalone offline replay and calibration CLI for `internal/bandmapclean`.

## Why Standalone (`docs/code-quality.md` / `ADR-0316`)

`cmd/rbn_replay` is intentionally single-UTC-day, aborts on any timestamp
regression, and couples tightly to call-correction, H3 path, and ULS license
studies. `cmd/bandmap_eval` imports `internal/bandmapclean` directly (100%
train/serve parity) to stream multi-day RBN history archives alongside Cabrillo
Run-vs-S&P logs without destabilizing `cmd/rbn_replay`. It is retained as a
reusable calibration tool for CW, RTTY, and Phase 2 PSKReporter evaluation.

## Ground-Truth Oracle Defaults

- **Cluster rules per `(call, band, txID)`:** `±1 kHz`, inter-QSO gap `<= 6m`
  (all CLI-configurable).
- **Labels:**
  - `Long-Run`: `>= 10` QSOs, or `>= 15m` duration with `>= 5` QSOs.
  - `Short-Run`: `3..9` QSOs.
  - `Ambiguous`: `2` QSOs (excluded from both Run and S&P denominators).
  - `S&P`: `1` isolated QSO.
- **Non-CAT exclusion:** Logs with `>= 50%` QSOs on band-edge frequencies or
  zero intra-band frequency variance across `>= 10` QSOs are excluded and counted.
- **Parser:** Cabrillo parsing lives in `internal/cabrillo`, shared with
  `cmd/callcorr_truth`. A differential test there checks that parsed QSOs and
  run intervals for the cached CQ WW CW and CQ WPX CW 2026 logs match the
  pre-move parser (it skips when the cache is absent).
- **Cache & output:** Defaults to gitignored `.tmp/bandmap_eval/` (existing
  archives in `data/rbn/` are read read-only when present).
