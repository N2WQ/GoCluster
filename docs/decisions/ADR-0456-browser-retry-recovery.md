# ADR-0456: Keep browser retries independent of sign-in checks

- Status: Accepted
- Date: 2026-12-25
- Decision Origin: Troubleshooting chat

## Context

The public console and the older Access-protected address serve the same
page. A failed WebSocket opening gives the browser no reliable indication
that sign-in expired. A separate request to the home page can hang or
return an unrelated refusal. A manual redirect hides its destination.

## Decision

After a failed opening, the console uses the ordinary retry schedule
immediately. Only the protected origin offers a link to reopen the page
in the same tab. The link appears during the wait and after exhaustion.
Starting another attempt, stopping or switching to Replay clears it.
Cloudflare still enforces access. The browser has no confirmed sign-in
loss signal and never infers one from a failed connection.

Manual stops and confirmed terminal failures, including session replacement,
still stop retries. The eight delays, jitter and reset after one uninterrupted
minute of Live service remain unchanged.

## Alternatives considered

A timeout would bound the extra wait but retain a request that cannot
confirm expiry. Disabling the check without guidance would leave users of
the protected address without a direct way back to sign-in.

## Consequences

### Benefits

Recovery can proceed even when the home page is unreachable.

### Risks

A genuinely expired session may use all eight retries before the user
reopens the page. This decision adds no deadline to a pending handshake.

### Operational impact

Publish the matched browser assets and reload open tabs. The console
ignores the former `gocluster-access-check` setting on all hosts.
Custom hosts receive ordinary retries without the protected address's link.
No node restart or Access policy change is needed.

## Links

- Extends [ADR-0379](ADR-0379-browser-replacement-and-telnet-nop.md).
- [Failure evidence](../troubleshooting/TSR-0167-browser-retry-stall.md)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)
- [Browser tests](../../cloudflare/gocluster-pilot/test/responsive.cjs)

## Release impact

```yaml
id: console-retry-recovery
title: The console keeps retrying when a connection fails to open
audience: [console]
summary: The console schedules its next attempt without waiting for a separate sign-in check.
reason: A slow or blocked home page could stall recovery or cause a false sign-in warning.
operator_action: none
impact: Refresh open tabs after the console update. The protected address offers a link to reopen the page if sign-in is needed. The usual eight retries still apply.
references: [ADR-0456, TSR-0167, ADR-0379]
```
