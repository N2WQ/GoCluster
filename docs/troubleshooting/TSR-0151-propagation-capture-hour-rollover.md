# TSR-0151 - Propagation capture CPU spikes at hour rollover

Status: Monitoring
Date Opened: 2026-11-29
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: propagation capture, gzip, runtime profiling
Trigger Source: Operator report
Led To ADR(s): none

## RCA Summary

When propagation capture is enabled, files are named by the spot's UTC
observation hour. In CQ WW traffic, spots from the outgoing hour arrived
alongside fresh rows for up to about five minutes. The single-output writer
closed and reopened its file on each switch, allocating a compressor and file
buffer and creating another gzip member. The writer now owns up to two files
and finishes the older stream on the existing flush tick while both are open.

## Triggering Request

On 2026-11-29, the owner asked to investigate Rado's CQ WW profile finding
and approved a local capture-writer patch. Production monitoring remains open.

## Symptoms and Impact

- In the 2026-11-28 13:00 EST one-minute profile for clean revision
  *f28b1f0e*, the rotation stack used 3.63 of 19.99 sampled process CPU
  seconds (18.16%). The capture writer accounted for 7.28 GiB of sampled
  allocations over the surrounding 16 minutes 42 seconds.
- The two adjoining UTC hour archives contained 16,942 and 17,736 gzip
  members with a median of two rows per member. Sampled writer live heap
  rose during the boundary and fell below the sampling threshold in the
  following profile.

## Timeline

1. 2026-11-28 13:00 EST — CPU samples captured during the hour-boundary burst.
2. 2026-11-29 — Profiles, capture files, timestamp routing, and replay
   compatibility checked. The patch was implemented from main at *6a9f0860*.

## Hypotheses and Tests

- Rotation churn was supported by inclusive CPU samples for the rotation
  method, an *alloc_space* delta from the same process, and the gzip member
  counts in the two files.
- Persistent writer heap growth was unsupported by the subsequent live-heap
  snapshots. Allocation volume measures work over an interval. Live heap
  measures memory still in use at the sample time.

## Root Cause or Best Current Explanation

One output slot forced a gzip restart every time adjacent observation hours
alternated in the worker queue.

## Fix or mitigation

The writer finishes the outgoing stream at forward rollover. A later row
can reopen that hour and append a short member. If a third hour arrives
while both outputs are open, the less recently used output closes before
another opens. The same worker owns the two file handles, compressors, and
buffers. Between flushes, an abrupt stop can leave an unfinished tail in
either file. The replay reader can use completed rows already visible in
such a tail. Use an orderly stop to finish both files before a rollback.

## Decision Linkage

This is a local writer-lifetime change. The UTC timestamp rule, CSV fields,
file names, and gzip reader behavior carry forward.

## Verification and Monitoring

- Five matched 4,096-row alternating benchmarks on Windows reduced
  gzip members from 4,096 to 18 and median allocated bytes per row from
  880,317 to 3,868. The Go benchmark reported 23 allocations per row before
  and fewer than one per row after. Seven paired 131,072-row same-hour
  controls wrote one member on both builds with medians of 630 ns per row
  before and 473.2 ns per row after.
- Three paced 20,480-row capture-worker replays per build reproduced the
  savings with every expected row and zero drops. Median inclusive sampled
  writer CPU was 2.27 s before and 0.03 s after. This is a local matched
  workload measurement.
- A 512-hour churn probe found about 0.53 MiB of additional live heap with
  both outputs open and a return near the starting heap after drain.
  The replay reader consumed all 256 rows in the two files emitted by
  the candidate qualification fixture.
- After rollout, compare hour-change writer CPU and allocation profiles
  at similar traffic rates. Check for capture queue drops, warnings
  tagged with the affected file hour, and archives that fail to replay
  after an orderly stop. Revert the writer change if either archive loses
  rows or ordinary-hour capture regresses.

## References

- [Capture writer](../../internal/cluster/prop_capture.go)
- [Writer tests and benchmarks](../../internal/cluster/prop_capture_test.go)
- [Replay reader](../../cmd/prop_loro/inputs.go)
- [Profiled revision](https://github.com/N2WQ/GoCluster/blob/f28b1f0e/internal/cluster/prop_capture.go#L351-L404)
