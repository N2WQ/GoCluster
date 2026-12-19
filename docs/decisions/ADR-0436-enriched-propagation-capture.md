# ADR-0436: Separate enriched propagation captures

- Status: Accepted
- Date: 2026-12-19
- Decision Origin: Design

## Context

The propagation evaluator and frozen studies depend on the original hourly
14-column spot files. Those files lack the transmitter identity and frequency
needed to investigate recent reports of the same station.

## Decision

For enabled capture, keep the original files and produce full companion rows
under `enriched/`. Append a stable hash of the DX identity at admission and
the best available source frequency rounded to hertz. Document the fallback
and zero values in the [capture guide](../propagation-capture.md).
Keep one weather stream. Leave prediction and replay behavior unchanged.

The original consumer forwards each dequeued row to a bounded second worker
without waiting for compression or disk writes. Each owns its own two hourly
slots. Drain the primary queue, close the companion queue, finish the original
files and join the companion before shutdown completes.

## Alternatives considered

1. Expanding the original schema would break strict readers and could mix
   formats on a same-hour restart.
2. Joining extra fields by row number could silently misidentify stations
   after a dropped row.
3. A shared synchronous writer would stall both outputs during a slow write.

## Consequences

### Benefits

Both streams stand alone, and old readers continue to discover their files.

### Risks

The hash can collide and is guessable. Frequency and identity alone cannot
prove that two reports describe the same transmission. A shared full disk
can affect both streams. A stalled filesystem can delay shutdown.

### Operational impact

Budget for two compressed copies, another bounded queue, one worker and up
to two extra open spot files. Protect and retain both trees together. Follow
the capture guide for loss diagnostics, restart and rollback.

## Links

- [Writer](../../internal/cluster/prop_capture.go) and [companion](../../internal/cluster/prop_capture_dx.go)
- [Capture tests](../../internal/cluster/prop_capture_dx_test.go)
- [TSR-0151](../troubleshooting/TSR-0151-propagation-capture-hour-rollover.md)

## Release impact

```yaml
id: enriched-propagation-capture
title: Extra propagation data for station comparisons
audience: [server]
summary: Enabled propagation capture now saves a separate copy with a transmitter identifier and frequency.
reason: Operators can compare reports of the same station while existing tools keep reading the original files.
operator_action: recommended
recommendation: Before restarting with capture enabled, allow space for a second copy and restrict access to both folders.
impact: The extra files use more disk space, compression time and memory. Capture stays off unless a capture directory is set.
references: [ADR-0436, TSR-0151]
```
