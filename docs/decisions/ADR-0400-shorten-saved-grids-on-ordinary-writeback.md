# ADR-0400: Shorten saved grids on ordinary writeback

- Status: Accepted
- Date: 2026-12-02
- Decision Origin: Design, Approved v7

## Context

Skipping writeback for shortened grid copies removes a path that can keep an
actively reused reported locator from aging out. Short locators already use
ordinary writeback to refresh the saved row when the cache admits an update.

## Decision

Pass shortened reported grids to ordinary writeback under the same rules as
other short grids. A successful writeback can replace the saved canonical
locator with six characters, add an observation, and advance `UpdatedAt`.
`FirstSeen` and the existing metadata merge rules continue to apply. Missing
and derived grids and corrected DX locations keep their existing exclusions.
Held spots retain the existing terminal writeback ordering, including when
another report arrives during the hold.

## Alternatives considered

- A separate retention timestamp could keep the suffix, but would add stored
  metadata and a new check to the deletion path.
- A bulk migration would shorten locators regardless of whether they are used.

## Consequences

The existing cache, write queue, storage and deletion rules govern retention.
The next eligible reuse can shorten a saved row as part of a normal write.
Historical archives and saved user preferences retain their source values.
Reverting restores the earlier policy for later writes. Recovering previously
discarded suffixes requires the original input.

## Links

- Supersedes the legacy-copy writeback exclusion in
  [ADR-0399](ADR-0399-six-character-live-locators.md).
- Related tests: `internal/cluster/grid_precision_delivery_test.go` and
  `internal/cluster/corrected_grid_delivery_test.go`.
- Related docs: [Grid output contract](../domain-contract.md#live-stabilizer-output-boundary).
