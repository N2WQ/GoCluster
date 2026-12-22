# Offline propagation evaluator

`prop_loro` evaluates captured observations offline. It does not change the running cluster. Collect input as described in [propagation capture](../../docs/propagation-capture.md), and keep its callsigns and grids appropriately protected.

From the repository root, using a complete configuration directory and H3 tables:

```powershell
go run ./cmd/prop_loro -capture-dir data/prop_capture -config data/config -out-dir .tmp/prop-loro
```

The command writes `scorecard.json` and `scorecard.md`. Review the manifest, input and configuration identity, row counts and `invariants.valid` before interpreting results. Capture paths and filenames alone do not establish identical input bytes. A successful exit alone does not mean those invariants passed. The model CRC32 is a checksum of the selected weights, not a unique or cryptographic proof of version or lineage. Embedded weights are the default. `-weights` selects an external HFPR format-4 file and `-ocean-mask` selects its mask; the loader validates both.

## Options

- `-capture-dir`, `-config`, `-out-dir`: capture, cluster configuration and report directories. Defaults are `data/prop_capture`, `data/config` and `data/prop_loro_out`.
- `-holdout-unit receiver|fine_cell`, `-k`, `-fold`: deterministic holdout partition; defaults are receiver, five folds and fold zero.
- `-warmup` defaults to 30 minutes. `-exclude-cold-sw` defaults true. Optional `-start` and `-end` select inclusive RFC3339 UTC arrival times.
- `-max-neg-per-band-hour` caps sampled non-heard pairs. `-adj-res2` enables the adjacent-res-2 comparison; `-exact-res2-only` evaluates unstarved exact res-2 without neighbor pooling.
- `-cw-comparison` runs a separate one-hour protocol. See [CW comparison](CW.md) for its constraints and output. The CW route does not apply `-exact-res2-only`; do not interpret the combined flags as that experiment.

## 160m CW replay

`-cw160` replays 160m CW only. It withholds each of five receiver groups in its
own run, rates held-out reports and inferred-silent paths with the production
code, and writes `cw160_rows.csv.gz` and `cw160_summary.json`. The rows contain
callsigns and coordinates. Score them with
`python scripts/research/cw160/evaluate.py ROWS OUT.json` (NumPy and Polars).
Add `--baseline-from DEV_ROWS` to fit the distance-and-sunlight comparison on
development rows; captures from 2026-12-13 onward require it.
An inferred-silent path is not proof that the band was closed.

Run `go run ./cmd/prop_loro -h` for the current defaults and flag descriptions.

## Cohorts and interpretation

The North-NA cohort is 42–56°N and 92–58°W, inclusive; Mid-NA is 34°N inclusive to 42°N exclusive and 84–70°W inclusive. The Eastern Europe box is 39–55°N and 18–40°E inclusive. A corridor pairs one endpoint in a North- or Mid-NA box with one in Eastern Europe; direction is interchangeable.

The active-pair metrics use decoded positive rows and sampled non-heard cell pairs from active transmitter and receiver cells in the same band-hour. Non-heard pairs can repeat and do not establish a simultaneous transmission, failed reception or closed path. Different units, sampling and traffic affect AUC, Brier and threshold rates. These scores describe the constructed proxy sample; they do not establish a physical false-open rate, calibrated QSO probability, a lower bound on openings or general model ranking. Positive-only results also reflect decoded paths and station characteristics. Related reports are not independent trials.

Prior forecasts, scorecard counts and output classifications describe the configured evaluator, not independent scientific validation. Existing JSON field names are retained for compatibility; read the Markdown caveats when interpreting them.
