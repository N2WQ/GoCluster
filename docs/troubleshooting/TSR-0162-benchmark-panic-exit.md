# TSR-0162 - Benchmark child exits before panic output

Status: Monitoring
Date Opened: 2026-12-19
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Benchmark lifecycle tests
Trigger Source: Chat request
Led To ADR(s): none
Tags: testing, benchmark, panic, race

## RCA Summary

- The December 19 [nightly race job](https://github.com/N2WQ/GoCluster/actions/runs/50492147618/job/155796893305)
  reported a normal test failure for an intentionally crashing child.
- Root cause: Go can signal benchmark completion while a panic is unwinding.
  The outer test can then exit before the runtime prints the panic.
- Fix: Keep the failing panic child alive for the runtime to terminate.
  Treat expiration of that wait as a failure. Require the injected panic
  and evidence that all four readers retired before clock cleanup.
- This affects test qualification. No running server needs intervention.

## Symptoms and evidence

Ordinary CI passed at `0dc25622`. On Linux with Go 1.27.1 and the race
detector, the panic child logged work entry, four retired readers and
domain cleanup, then `fixed-benchmark-refused: incomplete` and exit 1.
The log contained no data race warning. It records the order of those
messages, but cannot establish the exact timing of the goroutines.

## Findings

Go's `testing.B.run1` sends its completion signal from a defer. After
`runN` runs cleanup, this signal can wake the caller before the runtime
finishes processing the panic. With one iteration the benchmark can return
without repeating the callback. A panic prevents assignment of the callback
result, so the [benchmark helper](../../internal/testsupport/fixed_benchmark.go)
correctly refuses incomplete work. The test executable can exit at that
point. Accepting incomplete work as proof of a panic would hide a missing
fault injection.

## Decision linkage

The [reader lifetime contract](TSR-0097-path-sharding-measurement-clock.md)
and shared benchmark helper are unchanged. No new architecture decision.

## Verification and monitoring

The [child test](../../internal/testsupport/fixed_benchmark_test.go) keeps the
existing ten-second test timeout and twenty-second parent watchdog. Only
the panic case waits on early failure. The missing-panic control uses an
expired limit to exercise the failure path. A virtual clock checks that
the guard waits until one second before the deadline. The separate incomplete case
must still exit normally with a test failure. The parent checks the runtime
exit status, ordered markers and exact panic line.

On Windows, the lifecycle and panic evidence tests passed in ordinary and
race builds. Each build repeated the panic, missing-panic and incomplete
cases 20 times each at GOMAXPROCS 1 and 4. Check the next hosted Linux race
run for recurrence. Investigate any timeout, data race warning, missing
reader evidence or different panic independently.

## Release impact

```yaml
id: benchmark-panic-exit
title: More reliable benchmark cleanup tests
audience: [internal]
summary: The nightly test now waits for the expected panic after checking that all four readers stopped.
reason: A test process could exit early and block release qualification.
operator_action: none
references: [TSR-0162]
```
