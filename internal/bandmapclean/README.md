# `internal/bandmapclean`

Bounded-memory, zero-allocation causal behavioral classifier for suppressing
Search-and-Pounce (`S&P` / `DE`) clutter on RBN CW and RBN RTTY spot streams.

## Ownership & Concurrency

- **Single-goroutine owned on the hot path:** `Classifier.Classify` performs no
  mutex locks, spawns no goroutines, and starts no timers.
- **Mode isolation:** State is keyed by `(DXCall, Band, Mode)` so CW and RTTY
  behavior never collides, while sharing one fixed slab.
- **Strict bypass for disabled/ineligible traffic:** When `ModeConfig.Enabled`
  is false, or when a spot is a beacon, non-CW/RTTY, or malformed, `Classify`
  returns immediately with zero state mutation.

## Bounded Retained State

All retained memory is allocated once in `New(cfg)` using pointer-free value
arrays/slices so the Go garbage collector performs zero pointer scanning:

- `callTable.entries`: `MaxTrackedCalls` (default `65,536`, max `1,048,576`)
  flat `callState` slots (`~32.5 MiB` at default cap).
- `callTable.table`: power-of-two open-addressed hash table (`>= 2x` slab cap)
  with backward-shift deletion (`~2.0 MiB` at default cap, zero tombstones).
- `Classifier.density`: fixed `40`-slot per-`(band, mode)` physical skimmer
  rolling window (`512` skimmers/slot, `~320 KiB`).

## Signals

1. **`MultiSkim`:** In-place 8-slot distinct physical skimmer corroboration
   within `±CorroborationTolHz` and `CorroborationWindowSec`. Physical skimmer
   identity mirrors `internal/correctionflow.CWReceiverFamily` zero-alloc.
2. **`FreqOwner`:** Anchor-relative continuous dwell (`±OwnerTolHz`), requiring
   `OwnerIntervalSec` initially, `OwnerQSYDwellSec` after any QSY, and resetting
   anchor + QSY flag after `> OwnerExpirySec` silence.
3. **`Hopping`:** 16-slot compressed frequency-transition ring (`±HoppingTolHz`
   with fixed anchor), ignoring strictly older out-of-order spots and
   same-second jitter, with exact sliding-window revisit expiry via
   `lastRevisitOriginSec`.
4. **Quiet-band & WARC guard:** Per-`(band, mode)` Schmitt-trigger hysteresis
   (cold-starting `quiet`, immediate silence-gap reset) plus configurable WARC
   bypass (`30m`, `17m`, `12m`), always warming behavioral state while bypassed.
