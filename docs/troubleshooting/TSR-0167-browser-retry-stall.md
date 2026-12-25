# TSR-0167 - Browser retries stall before the socket opens

Status: Monitoring
Date Opened: 2026-12-25
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Browser console recovery
Trigger Source: Chat request
Led To ADR(s): ADR-0456

## RCA Summary

The browser waited for a separate home page request before scheduling a
retry. A slow request left the console saying Connecting. A 401, a 403
or a redirect could incorrectly tell users that their sign-in had expired.
The console now schedules the retry directly. The protected address offers
a link to reopen the page.

## Triggering Request

On December 25 the owner asked for a review of a morning audit and a fix
for interrupted recovery. The original cause of brief disconnects is unknown.

## Symptoms and Impact

The first connection could stall. An established connection could also
drop, retry once, then stall when that attempt failed before opening.
In the latter case the console marked the displayed data stale.

## Timeline

1. On December 25 the deployed script matched the bundle at `db04aa47`.
2. Local browser simulations reproduced the failure with that bundle.
3. Targeted checks exercised the corrected path in the candidate assets.

## Hypotheses and Tests

- A blocked home page request could delay recovery. With the response held
  for two simulated minutes, no retry was pending. A simulated 403 stopped
  retries with a sign-in error. A rejected request allowed a retry.
- An established socket closing could itself trigger this check. The first
  retry proceeded without an HTTP request. The next failure before opening
  reached the check.
- Cached settings could conceal a failed recovery. The browser test delays
  the next profile response and verifies a changed revision and grid.

## Root cause or best current explanation

The extra request had no application deadline. Its response could not
establish why a socket had failed. The previous tests replaced the check
and loaded a local file, bypassing the actual HTTP behavior.

## Decision Linkage

[ADR-0456](../decisions/ADR-0456-browser-retry-recovery.md) keeps the existing
retry limits and removes the dependency on the home page.

## Verification and Monitoring

Run the [browser tests](../../cloudflare/gocluster-pilot/test/responsive.cjs)
with simulated sockets. The original bundle failed the opening and recovery
cases. The corrected bundle retried and loaded the new profile.
After publication, verify the served asset and distinguish a socket still
opening from one that has closed. Revert the release if retries stall after
close, overlap or override a confirmed session replacement.

## References

- [Production verification and rollback](../../cloudflare/gocluster-pilot/PRODUCTION.md)
- [Browser replacement investigation](TSR-0146-session-eviction-retry-and-telnet-nop.md)
