# ADR-0399: Six-character live locators

- Status: Accepted
- Date: 2026-12-02
- Decision Origin: Design, Approved v4

[ADR-0400](ADR-0400-shorten-saved-grids-on-ordinary-writeback.md) supersedes
the legacy-copy exclusion from ordinary report writeback below.

## Context

GoCluster has used at most six Maidenhead characters for grid centers and H3
cells. PSKReporter and historical records can supply longer strings. The owner
selected six characters as the maximum precision for newly used locators.

## Decision

Apply the limit to PSKReporter spot materialization, new grid report admission,
and legacy locations copied onto new spots or newly resolved for telnet.
Existing short handling applies through six characters. A longer value supplies
its first six characters when they form a valid locator. An invalid prefix
supplies no grid, so ordinary backfill and path-only missing-grid handling apply.

Keep the full legacy value and its provenance together inside grid authority.
An ordinary or corrected spot uses a shortened copy. A per-endpoint marker
travels with the existing stabilizer envelope so copying a legacy grid cannot
advance report authority. A genuine new report uses normal admission and merge
rules. Saved preferences keep their configured value while a new effective
session or resolved SHOW PROP target uses at most six characters.

## Alternatives considered

- A cache-only prefix would improve lookup reuse while keeping extra precision
  in new records and structured output.
- A stored-data migration would shorten historical records regardless of whether
  the cluster still uses them. Projecting on new use preserves their provenance.

## Consequences

Valid long locators produce the same location and both H3 cells and qualify for
the existing bounded lookup. The output boundary carries only a small flag per
endpoint through existing queue capacity. Legacy readers retain full precision.
New records omit the suffix. Reverting restores the prior behavior for future
traffic. Recovering discarded suffixes requires the original input.

## Links

- Supersedes new locator precision in [ADR-0343](ADR-0343-corrected-grid-precedence.md)
  and [ADR-0345](ADR-0345-grid-active-work-authority.md).
- Related cache decision: [ADR-0398](ADR-0398-bounded-spot-grid-h3-lookup.md).
- Related tests: `internal/cluster/grid_precision_delivery_test.go`,
  `internal/cluster/corrected_grid_delivery_test.go`, `pskreporter/report_presence_test.go`,
  `telnet/grid_command_test.go` and `telnet/show_prop_test.go`.
