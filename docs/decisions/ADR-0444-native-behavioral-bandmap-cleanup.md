# ADR-0444: Native Behavioral Bandmap Cleanup for RBN CW and RBN RTTY

- **Status:** Accepted
- **Date:** 2026-12-20

## Context

Empirical replay across 56M+ RBN spots and 2,331 continentally balanced SOAB
Cabrillo logs (CQ WW CW 2025/2026, CQ WPX CW 2025/2026, CQ WW RTTY 2025/2026,
CQ WPX RTTY 2025/2026, 9A CW 2026, CWT Wednesdays, and winter/summer non-CWT
weekdays) showed that 99.6% of RBN CW contest spots arrive tagged `CQ`, and
every skimmer software family leaks ~5.7%–6.4% Search-and-Pounce (`S&P`)
clutter. Static skimmer blocklists penalize improving decoders while leaving
residual S&P clutter intact.

## Decision

1. **Zero-allocation behavioral engine (`internal/bandmapclean`):** Evaluate
   `(MultiSkim || FreqOwner) && !Hopping` on a fixed, pointer-free preallocated
   slab (`65,536` mode-isolated `(DXCall, Band, Mode)` entries, `~35 MiB`),
   with 2-spot `FreqOwner` QSY confirmation (`>= 30s` single-spot fallback) and
   a per-`(band, mode)` Schmitt-trigger quiet-band guard (`enter=15 / exit=10`
   for CW, `6/4` for RTTY) plus WARC (`30m/17m/12m`) bypass that keeps tracker
   state warm.
2. **Live RBN receipt clock (`spot.Spot.RBNReceivedAt`):** Capture local read
   time for live RBN CW and RTTY lines so 30s/90s/120s/180s windows avoid
   live RBN `HHMMZ` 60-second quantization without altering `RBNCQReceivedAt`
   semantics.
3. **Pipeline placement & downstream isolation:** Run `applyBandmapCleanupStage`
   inside `outputPipeline.run()` (single-goroutine owned, zero hot-path locks)
   **after `prepareFanoutSpot`** (keeping SondaML/H3 `pathPredictor`,
   `pathReport`, and `propCapture` completely unaffected) and **before
   `deliverSpot`**. Suppressed spots skip `telnetStabilizer`, `RingBuffer`,
   `Archive`, Telnet broadcast, peer publish, and grid writeback, while
   recording `WHOSPOTSME` and `CustomSCP` (`V`-only) on the fresh early-return
   branch without feeding uncorroborated `?` spots into legacy `recentBandStore`.
4. **Dark-launch rollout & config compatibility:** Ship `bandmap_cleanup` in
   `data/config/pipeline.yaml` with CW in `shadow_mode: true` and RTTY
   `enabled: false` (since 45.45-baud RTTY S&P exchanges are copied by 2+
   skimmers, yielding only 11%–22% S&P rejection). Omitting `bandmap_cleanup`
   in older private configs remains disabled with zero behavior change.
   PSKReporter CW/RTTY remains deferred to Phase 2.

## Consequences

- Operators get zero-intervention shadow telemetry (`Bandmap cleanup:` periodic
  logs backed by lock-free `stats.Tracker` atomics) with `~185 ns/op, 0 allocs/op`
  and bounded `~35 MiB` pointer-free memory before any enforcement cutover.
- Production cutover (`cw.shadow_mode: false`) requires a separate follow-up
  after live shadow telemetry review.
