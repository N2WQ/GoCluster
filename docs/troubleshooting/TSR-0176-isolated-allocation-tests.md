# TSR-0176 - Unrelated allocations can fail archive and PC92 checks

Status: Monitoring
Date Opened: 2026-12-30
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Archive and peer tests
Trigger Source: Chat request
Led To ADR(s): none

## RCA Summary

On December 29 [Nightly Race](https://github.com/N2WQ/GoCluster/actions/runs/52556517234/job/162612290341)
counted two allocations in the warmed archive encoder check. There was no
race warning. The [following nightly](https://github.com/N2WQ/GoCluster/actions/runs/52778470572)
passed with the same archive tree. Neither result identifies which code
allocated. The PC92 test had the same demonstrated exposure, with no
corresponding hosted failure identified.

## Root cause or best current explanation

Both tests read process-wide counters. On Linux with Go 1.27.1, a temporary
probe synchronized a separate 8 KiB allocation between the two reads.
In ordinary and race builds the original checks reported one allocation
and 8,208 bytes respectively. With each measurement in a fresh process,
the same overlapping allocation in the parent passed both checks.

Two separate temporary defects still failed under that interference.
One escaping byte in the 1,025th measured encoding caused a count of one.
Splitting the 65,000-colon input before checking its shape consumed
1,040,400 bytes. The limits remain zero in 2,048 warmed encodings and
4,096 bytes for rejecting the malformed entry.

## Fix or mitigation

The [archive](../../archive/encoding_scratch_test.go) and
[PC92](../../peer/pc92_scratch_regression_test.go) tests reuse the
[saved executable helper](../../internal/testsupport/subprocess.go).
They require the measurement's completion message, test success and a
clean exit. No matching test, a skipped measurement, early successful
exit and a stalled child all failed the controls. Timed-out children
were reaped.

## Verification and monitoring

Isolation excludes other tests in the parent. Runtime work in the child
still counts. Investigate any new failure before changing the assertion.
See [the timing inventory](../runbooks/test-timing-inventory.md#allocation-measurements)
and [TSR-0099](TSR-0099-global-heap-counter-observers.md).

## Release impact

```yaml
id: isolated-allocation-tests
title: Isolate archive and PC92 memory checks
audience: [internal]
summary: Two allocation tests run their measurements in separate processes with the same limits.
reason: Memory used by other tests could trigger a false failure.
operator_action: none
references: [TSR-0176]
```
