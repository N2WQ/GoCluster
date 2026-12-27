# TSR-0170 - CW retention allocation counts vary in race builds

Status: Monitoring
Date Opened: 2026-12-27
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: CW retention tests
Trigger Source: Chat request
Led To ADR(s): none

## RCA Summary

The Windows race run reported 36 allocations for frequency retention
against 35 in the frozen implementation. There was no race warning.
Both measurements varied, sometimes in the opposite direction.

## Symptoms and evidence

On Go 1.27.1, the original comparison failed in six of 25 race runs
with the dedupe code from `baee13da` and six of 25 with the missing-SNR
repair. The CW test calls both retention implementations directly.

## Root cause or best current explanation

Allocation profiles with every allocation sampled showed calls to
`regexp.newOnePassMachine` through receiver callsign validation. In the
unwired separation case, 1,020 decisions allocated 2,118 such machines.
The ordinary build used 34 allocations per decision on each side.

Go's `regexp` package reuses machines through `sync.Pool`. Under the
race detector, Go 1.27.1 randomly discards one in four pool returns on
average. The two windows can therefore straddle 36. `testing.AllocsPerRun`
truncates each mean to an integer, so even a small difference could
appear to be a whole allocation per decision.

## Fix and verification

The [test](../../internal/cluster/cw_retention_differential_test.go)
measures 128 batches of eight decisions per path. It compares the
difference at whole-allocation precision after subtraction. A measured
increase of half an allocation per decision or more fails. The check
targets recurring per-decision allocations and cannot rule out smaller
intermittent costs. It also verifies both separation paths actually
retained the call.

The revised test passed 25 repetitions each with and without the race
detector. A temporary build forced one extra escaping allocation per
live decision. All eight cases rejected it twice in each build mode.
The fault was confined to a test overlay.

## Decision linkage

[ADR-0446](../decisions/ADR-0446-replay-live-cw-retention.md) continues
to require the live adapter to avoid extra allocations. Both the live
implementation and frozen reference are unchanged.

## Release impact

```yaml
id: cw-retention-allocation-sampling
title: More reliable CW retention allocation checks
audience: [internal]
summary: The test compares batches of CW decisions and verifies that frequency retention runs.
reason: Cache variation in race builds could look like an extra allocation on every decision.
operator_action: none
references: [TSR-0170, ADR-0446]
```
