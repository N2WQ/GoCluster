# TSR-0165 - Peer allocation test counts unrelated heap activity

Status: Monitoring
Date Opened: 2026-12-20
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Peer allocation tests
Trigger Source: Chat request
Led To ADR(s): none
Tags: peer, TotalAlloc, rounding, race

## RCA Summary

The [nightly race job](https://github.com/N2WQ/GoCluster/actions/runs/50631218561/job/156230215980)
failed the peer allocation check on December 20. There was no race warning.
The check attributed all heap allocations in its sampling interval to the
buffers under test. The failure alone does not establish a memory regression.
No operator action is required.

## Symptoms and evidence

The [release race job](https://github.com/N2WQ/GoCluster/actions/runs/50602180463/job/156139777899)
passed earlier on the same commit `097000d9` with Go 1.27.1 on Linux amd64.
The nightly run measured 8,648 bytes while creating 128 buffers of 17 bytes.
Each rounds to 24 bytes, giving 3,072 bytes of backing. The test allowed an
extra 4,096 bytes, bringing its limit to 7,168 bytes. The log cannot attribute
the 5,576 bytes beyond the expected backing.

## Root cause or best current explanation

Disabling automatic garbage collection leaves `TotalAlloc` process-wide.
Other allocations can trip the check. Conversely, the allowance can hide a
shortfall of 32 bytes per buffer in this check. See the separate observations
in [TSR-0099](TSR-0099-global-heap-counter-observers.md).

## Fix or mitigation

The [peer test](../../peer/allocation_charge_test.go) grows a fresh nil byte
slice for each request. With zero starting capacity, Go 1.27.1 uses the
requested length before rounding. The test checks the resulting capacity
against independently derived values, then requires the production reservation
to cover that capacity without slack.

On amd64, compare `reflect.Value.Grow` and `runtime/slice.go` with
`runtime/msize.go`, `runtime/malloc.go` and `runtime/mcache.go`. For the
sampled byte slices, both the ordinary and race paths follow the size classes
in `internal/runtime/gc/sizeclasses.go` through 32,760 bytes and whole
8,192-byte pages above it. The ordinary build can also use the specialized
small allocation table in `runtime/malloc_tables_generated.go`.

## Verification and monitoring

Two temporary faults failed separately on Windows amd64. Subtracting one
byte from the reported charge exposed 23 bytes against 24. Limiting the
observed capacity to the request exposed 17 bytes against 24. Both faults
were removed. Investigate a capacity mismatch before changing expectations.
Recheck raw allocation paths on toolchain or architecture changes because
slice growth can round a request before passing it to the allocator.

## Decision linkage

The [owned allocation contract](../decisions/ADR-0230-pc18-pc92-authority-and-bounds.md)
is unchanged. This samples rounding for pointer-free buffers. It does not
establish the [aggregate memory bound](../pc92-allocation-proof.md) or RSS.

## Release impact

```yaml
id: peer-allocation-test
title: More reliable peer memory checks
audience: [internal]
summary: The peer test checks each buffer against its memory reservation.
reason: Unrelated heap activity could cause nightly and release checks to fail.
operator_action: none
references: [TSR-0165]
```
