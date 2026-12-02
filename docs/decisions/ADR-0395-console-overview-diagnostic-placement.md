# ADR-0395 — Console Overview Diagnostic Placement

- Status: Accepted
- Date: 2026-12-01
- Decision Origin: Operator review of terminal Console v2, approved Scope Ledger v1

## Context

The Overview page displayed detailed operational counters alongside daily
status. Ingest, Pipeline, and Events repeated the same summaries. Grid worker
diagnostics also appear in headless statistics, and active VOACAP already shows
its current input in Path Predictions.

## Decision

- Show heap, system memory, and goroutines on Overview. Keep GC timing on
  Events. Show path-only updates and stale reports on Overview and Events. Keep
  all eight path-only counts on Ingest and the periodic headless output.
- Show the stabilizer matrix on Overview, Events, and Pipeline. Keep the three
  stabilizer and correction counters on Pipeline and in headless output.
- Report the four Grid work counters in periodic headless statistics. The
  Caches & Data Freshness footer shows CTY, FCC, and Skew. Active VOACAP shows
  the current SSN on the existing Path Predictions input line.
- Show the H3 snapshot's UTC date on Overview. Put the cached/unavailable
  marker on the following spacer row so it fits alongside ordinary counts on
  narrow terminals. Periodic path logs retain exact sample timestamps.

One statistics tick supplies the compact view and the dedicated page details.
The renderer publishes immutable pane text on the existing frame scheduler.
Detail pages follow the configured page list. Overview reclaims seven rows
through three fewer Pipeline Quality rows and four fewer cache rows.

## Consequences

The default Overview can show more of the source and connection panes.
Troubleshooting that needs the Grid work counters uses the headless statistics.
The individual detail pages remain available when enabled.

This decision refines the display clauses of
[ADR-0040](ADR-0040-overview-v2-observability-contract-refresh.md),
[ADR-0190](ADR-0190-voacap-ssn-overview-visibility.md),
[ADR-0200](ADR-0200-voacap-unsupported-platform-startup-skip.md),
[ADR-0343](ADR-0343-corrected-grid-precedence.md), and
[ADR-0345](ADR-0345-grid-active-work-authority.md).
See the [dashboard guide](../../ui/README.md) for current locations.
