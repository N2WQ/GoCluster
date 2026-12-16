# ADR-0423 - Optional CW observation agreement

- Status: Accepted
- Date: 2026-12-16
- Decision Origin: Design

## Context

On 83,332 decoded CW reports, adding 6.75 dB to the HIGH cutoff of the
agreement method reduced MEDIUM reports called HIGH from 2,785 to 1,583
against the archived production reference. Balanced recall reached 47.94%
on weekends and 49.00% on weekdays. The owner accepted this tradeoff below
the original 60% goal. The study used quiet receivers, short hourly replays
and previously examined captures. Its results do not establish live accuracy.

## Decision

The optional boolean `cw_agreement_enabled` in `path_reliability.yaml` is
off when absent or false. Enable only after fresh replay and live performance
qualification. Restart for configuration changes. Keep existing noise, sample,
receiver, freshness, fallback and solar override rules.

Use both live ingest routes and the existing arrival order. Limit the extra
history to 80, 60, 40, 30, 20, 17, 15, 12 and 10 metres. CW history includes
the existing beacon weight policy, while beacon forecasts and calibration
exclude the new treatment and beacon inputs respectively. Prefer a CW median
with at least three active report units and two contributing receivers. This
selects evidence before ordinary display and fusion gates.

Otherwise adjust only a live mixed-mode median. Within each completed UTC
five-minute arrival interval, compare each receiver's CW mean to the median
of at least three other receivers' mixed-mode means on the same directed
coarse path and band. Clip each difference to +/-24 dB and round to hundredths.
Divide the sum in dB by the residual count plus 100 across the last six
completed intervals. Start empty and count idle intervals. Never reopen a
completed bin. The study had 30 or 35 minutes of calibration depending on
the scoring minute. The rolling rule always uses at most 30 minutes.

For ordinary CW with a live median and a final MEDIUM or HIGH result, compare
the final unrounded FT8-equivalent dB against the following HIGH cutoffs.
Use the selected distribution's weighted quartiles. A spread of at most 6 dB
requires 13.75 dB, a wider spread requires 12.75 dB and unavailable spread
requires 14.75 dB. Treat censored tails and inadequate support or receiver
diversity as unavailable. Equality is HIGH. Apply this only to the class and
glyph after fusion, preserving the underlying signal and reliability values.

## Alternatives considered

Agreement alone inflated MEDIUM reports. Adaptive thresholds with distinct
receiver votes and band calibration lowered balanced recall relative to the
uniform shift. Accumulating residuals since startup would retain old conditions.

## Consequences

The threshold reduces overestimation but misses many true HIGH signals. The
weekend study counted 9,088 correct HIGH results versus 9,830 previously.
Validate both Eastern splits on new data before activating. Check prediction
latency, CPU, lock contention at bin boundaries and memory under sustained load.

One private store retains at most 262,144 fine and coarse buckets combined.
Each bucket owns up to 12 receiver slots and one fixed histogram. One working
bin holds at most 131,072 fixed-size path/receiver entries and at most as many
path keys. Rollover scratch scales with the largest group, with six scalar
summaries retained. Map overhead, compaction overlap and garbage collection
add to payload size. These limits do not bound the entire process.

Overflow discards the private epoch, increments a reset counter and preserves
the shared predictor. The minute maintenance log reports reset changes.
Serve the original method through the partial bin and at least six full clean
intervals, extended for configured stale lifetimes. Repeated overflow restarts
recovery. The recovered epoch deliberately starts fresh. Disable and restart
to roll back. No new persistent files, timers or background workers are needed.

## Links

- [Recent report support](ADR-0309-recent-report-support-and-receiver-units.md)
- [Sparse Bayesian fusion](ADR-0408-bayesian-sparse-path-fusion.md)
- [Operator guidance](../../data/config/PATH_PREDICTIONS.md)
- [Boundary and recovery tests](../../pathreliability/cw_agreement_test.go)
