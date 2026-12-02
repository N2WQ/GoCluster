# ADR-0398: Bounded Spot Grid H3 Lookup

- Status: Accepted
- Date: 2026-12-02
- Decision Origin: Design

## Context

The output pipeline and PSKReporter path-only ingest fill H3 IDs on each
spot. Spot-owned IDs prevent repeat work for one spot. Local profiles found
material CPU cost in resolving the same grid on later spots.

## Decision

The spot hydration boundary owns one process-lifetime, direct-mapped lookup.
The fixed 4,096-slot array uses 64 KiB on amd64. A slot stores the whole packed
Maidenhead key and the positive fine and coarse IDs resolved so far. A fixed
64-bit mixer spreads keys before the slot mask is applied. The lookup
calculates a missing resolution with the existing encoder outside the lock.
Publishing over a different key replaces the slot. Publishing for the same
key preserves the other resolution.

Canonical four- and six-character grids use distinct keys. Spot normalization
runs first. [ADR-0399](ADR-0399-six-character-live-locators.md) caps new live
locators before they reach hydration. Inputs outside the lookup grammar use
the original encoder with the full input. Zero results are never stored. The lookup relies on the H3
mappings installed once at startup. A process restart starts with an empty
lookup.

## Alternatives considered

- Memoizing at every H3 encoder would also put the lookup on filter,
  replay, and command paths. Spot hydration accounts for most of the
  measured encoding cost and supplies the narrower ownership boundary.
- Computing both resolutions on each miss would add conversion work to the
  fine-only fanout path. The two IDs populate independently.

## Consequences

The lookup has one fixed backing array, one lock, and three fixed counters.
Concurrent misses can repeat a calculation. Collisions reduce reuse while
the existing encoder remains the source of the returned ID.

The system-stats ticker reports cumulative hits, misses and bypasses.
Hits count positive IDs found on the first read. Misses count eligible
requests whose requested resolution is absent at that read. Bypasses count
requests sent directly to the encoder for input outside the lookup's grid
grammar, including empty grids that reach it. A populated spot-owned ID takes
precedence over the shared lookup and contributes no request. See the [Grid To H3 Mapping section](../../pathreliability/README.md#grid-to-h3-mapping)
for interpreting the counters.

## Links

- Related tests: `internal/cluster/path_grid_lookup_test.go`
- Related decisions: [ADR-0146](ADR-0146-h3-path-cell-duplicate-work-removal.md)
  for per-spot ownership and [ADR-0344](ADR-0344-required-shared-geography.md)
  for mapping startup.
- Extends the process-wide retention boundary of ADR-0146 while preserving the
  spot-owned fields and their invalidation contract.
