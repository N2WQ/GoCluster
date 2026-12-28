# TSR-0172 - Custom SCP same-batch eviction

Status: Monitoring
Date Opened: 2026-12-27
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Custom SCP observation persistence
Trigger Source: Chat request
Led To ADR(s): none

## RCA Summary

At capacity, a portable spot can update its exact family and then evict
that family while adding the base call. The disk scan missed a new
reporter waiting in the same batch. Reopening could restore the wrong
family even though the key count was correct.

## Evidence

On `dc3d8849`, the [regressions](../../spot/custom_scp_cooldown_batch_test.go)
found both observation rows immediately after one portable spot at a
one-key limit. Startup removed the extra row, hiding the defect.

With two keys, an exact-family report at three minutes old and another
call at one minute old, adding a new receiver at two minutes old left
three rows. The original receiver disappeared as expected. On reopen,
the evicted portable family displaced the base call. Refreshing an existing
receiver instead passed on the old code because the scan found its key.

## Root cause or best current explanation

[Recording](../../spot/custom_scp_store.go) uses a write-only Pebble batch.
An iterator on the database sees committed keys only. A full store alone
does not establish exposure. The portable family must be the next victim
under the [newest retained receiver ranking](../decisions/ADR-0358-custom-scp-capacity-index.md).
No production incident was established.

## Fix or mitigation

Remember the one possible earlier observation in the recording batch.
When its full key matches the victim, stage its deletion before scanning
committed rows. Skip a duplicate only when that deletion succeeded.
A scan error can still leave unread committed rows. Independent static
membership remains intact. There is no historical database sweep.

## Verification and monitoring

Compare raw keys, receiver timestamps and cells with memory immediately
after recording and again after reopening at the same evaluation time.
The tests cover a changed-cell refresh, an injected table read failure,
adjacent bands and modes, and concurrent cleanup at capacity. Capacity
counters alone cannot detect a family substitution. For future live
performance checks, compare CPU and mutex profiles during similar
eviction activity and check that eviction and expiry counts follow
the observation keys.

## Decision linkage

This restores [single-batch persistence](../decisions/ADR-0381-custom-scp-refresh-cooldown-and-pebble-batching.md)
and preserves [database ownership](../decisions/ADR-0279-custom-scp-cleanup-and-database-ownership.md)
and the [replay clock](../decisions/ADR-0445-custom-scp-replay-clock.md).

## Release impact

```yaml
id: custom-scp-same-batch-eviction
title: Preserve Custom SCP eviction across restarts
audience: [server]
summary: Custom SCP removes a pending receiver report when the same portable spot evicts its observation group.
reason: Restarting a full store could restore an evicted portable call and displace the base call.
operator_action: none
impact: The fix prevents new mismatches of this kind and leaves existing database contents in place.
references: [TSR-0172, ADR-0279, ADR-0358, ADR-0381, ADR-0445]
```
