# ADR-0460: Forward peer spots unchanged and only when accepted

- Status: Accepted
- Date: 2026-12-28
- Decision Origin: Design

## Context

Earlier spot forwarding caused trouble because partners received changed
comments. Relayed frames have carried original content since ADR-0239, but two
gaps remained. A local `DX` command still sent peers the parsed comment, in
capitals and without its mode or report words. The relay also passed on spots
that this node itself refused, and reports from automated receivers.

A node that forwards adds to every partner's traffic. It should pass on only
what it accepts, say what it lost, and never let that check slow its own feeds.
One worker validates every feed, so a slow license lookup would delay them all.

## Decision

**Comments.** Peers receive the `DX` command's comment as typed after editing. A
missing comment is sent as one space, which DXSpider also does. The typed
comment travels beside the parsed one and is not stored. A record without it is
refused rather than filled from the parsed comment.

**Accepted spots only.** A spot rejected for its callsigns, country or spotter
license is no longer relayed. After flood admission, the relay also applies the
existing DX-license policy to the call and comment as received. A local spot
whose call was corrected gets the same check on the typed call. Rejection stops
only the copy for peers.

**No skimmer transit.** Frames whose spotter call ends in `-#` stay local. They
are refused before their relay key is recorded, so a human copy still passes.

**Bounded lookups.** Each of the two paths may spend 50 ms on one database check
and 250 ms in 30 seconds. Reaching either limit pauses database checks for 30
seconds. A check never opens a database or waits for a lock inside the program.
A locked file counts as busy and does not start a pause. With no answer the spot
is published. Cached answers still apply during a pause, and any answer that
arrives in time is used.

**Visible losses.** License totals appear on the console and in the system log.
Each peer session counts spots refused by a full queue and spots discarded when
it closes. The peer log shows the first refusal, one total a minute and final
totals.

Forwarding stays off in the shipped configuration. Flood limits, and how copies
are charged, do not change.

## Alternatives considered

1. Rebuild the comment from the parsed spot. That is the fault being fixed.
2. Hold spots until a license answer arrives. A slow disk would stall every feed.
3. Refuse spots when license data is unavailable. A failed refresh would silence
   US and Canadian spots.
4. Give the relay its own lookup worker. It adds a queue, ordering rules and
   shutdown work for a lookup that normally takes well under a millisecond.
5. Disconnect a slow peer. A short stall would cost the whole session.

## Consequences

### Benefits

- Partners receive the words the operator typed.
- This node no longer passes on spots it refuses to show.
- Operators can see lost and unchecked spots.

### Risks

- Unlicensed calls can be forwarded while license data is missing, busy or slow.
- More than about 1,000 uncached US or Canadian calls in 30 seconds can use up the
  allowance on a healthy disk. The rest are then forwarded unchecked.
- A lookup stuck in the operating system cannot be interrupted. The feed stops
  waiting on time, but the lookup keeps the file open until it ends. Each license
  database allows two at once, so they cannot pile up.
- A valid spot can be lost if this was the only route to a partner and the
  license data is wrong.
- CC Cluster's handling of a one-space comment has not been tested. DXSpider's has.

### Operational impact

No setting changes. Comments, corrected-spot checks and loss records apply after
upgrade even with forwarding off. To undo the relay, set `forward_spots: false`
and restart. To undo the rest, return to the previous version.

### Measurements

Measured 2026-12-28 on a 20-thread Windows PC with the `peer-license` profile in
[PC92 qualification](../pc92-qualification.md), which gives the node two threads.
Commit `5d31a819` and this change ran at the same time in eight pairs, because
unrelated work on the PC made separate runs incomparable. The allowance, fixed
beforehand, was 0.5 ms at p99 to enqueue and 2.5 ms to first byte.

| p99, median of eight runs | Before | After | Median paired difference |
|---|---|---|---|
| Arrival to client enqueue | 17.3 ms | 17.3 ms | -1.3 ms |
| Arrival to first byte | 29.5 ms | 29.0 ms | -2.0 ms |

- No required delivery was missing in any run.
- Two copies of the old code differed by up to 6.1 ms in three control pairs. The
  test shows no slowdown but cannot resolve one as small as 0.5 ms.
- An earlier set of six back-to-back pairs exceeded the allowance, with a median
  difference of 4.4 ms. Its pairs ranged from -28.5 to +16.5 ms and the second run
  was always the faster one. The side-by-side runs replaced it.
- Timed directly in one run, 99% of 36,674 relay checks took under 0.6 ms and the
  longest took 5.4 ms.
- Both versions miss the 5 ms and 25 ms targets under this load. This change does
  not address that.
- About 1,470 of 18,350 checks per run (8%) were skipped on the time limit. The
  spots were relayed. Each run brought about 1,670 new US calls in 20 seconds.

## Links

- Related tests: [comments](../../internal/cluster/dx_comment_peer_delivery_test.go), [license delivery](../../internal/cluster/peer_license_delivery_test.go), [limits](../../internal/cluster/peer_license_guard_test.go), [lookups](../../uls/bounded_lookup_test.go), [losses](../../peer/spot_forwarding_loss_test.go), [speed](../../internal/cluster/pc92_runtime_mixed_test.go)
- Related docs: [peer README](../../peer/README.md#what-is-not-relayed), [operator guide](../OPERATOR_GUIDE.md#forwarding-spots-to-peers)
- Supersedes in part: [ADR-0239](ADR-0239-peer-original-validation-and-relay.md), [ADR-0284](ADR-0284-original-content-peer-publication.md), [ADR-0354](ADR-0354-peer-flood-verdict-and-retirement.md)

## Release impact

```yaml
id: faithful-peer-spot-forwarding
title: Peers receive DX comments exactly as typed
audience: [server]
summary: DX comments reach other clusters exactly as typed, and forwarding skips spots this node rejects, unlicensed US and Canadian calls, and skimmer reports.
reason: Partners received changed comments, and forwarding passed on spots the node itself refused.
operator_action: optional
recommendation: Read the forwarding section of the operator guide before setting forward_spots to true. It stays off by default.
impact: A corrected spot whose typed call is unlicensed is no longer sent to peers. The console and logs gain license check totals, and the peer log reports spots lost to slow peers.
references: [ADR-0460, ADR-0239, ADR-0284, ADR-0354]
```
