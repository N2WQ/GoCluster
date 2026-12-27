# TSR-0171 - Delayed reports hid recent filter matches

Status: Monitoring
Date Opened: 2026-12-27
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Browser console filters
Trigger Source: Audit and local browser reproduction
Led To ADR(s): ADR-0458

## RCA Summary

One delayed Live report could make the Rules preview show zero matches
while the band strip still counted recent spots. This affected estimates
in the browser. It did not change the applied rules or node delivery.

## Symptoms and evidence

At `50d24d8c`, a simulated node sent 100 reports aged one second, then one
aged four minutes. After 11 minutes and one second without traffic, Chrome
still held all 101. The meter fell from 101 of 101 to 0 of 0 while the
band strip showed 100. A draft that should have shown 50 of 100 also
showed zero. Replay kept all 101 because it dates reports on receipt.
This was a local reproduction. Hosted incidence is unknown.

## Root cause or best current explanation

The browser stores reports in arrival order. The meter stopped at the
first expired timestamp, assuming every earlier arrival was older.
It also checked only the immediate predecessor for overflow. An expired
report in that position hid the warning even with 4,001 eligible reports.

## Fix and verification

The meter checks each report independently, looking past gaps until it
finds another eligible report beyond the limit or exhausts the buffer.
The [browser regressions](../../cloudflare/gocluster-pilot/test/filters.cjs)
verify the mixed draft, per-rule counts, receipt times, expiry and warning.
The corrected local preview showed 50 of 100 and 100 of 100 after discard.

## Decision Linkage

[ADR-0458](../decisions/ADR-0458-filter-preview-window.md) defines the
time boundaries and which reports count toward the limit.

## Verification and Monitoring

Check the [served bundle](../../cloudflare/gocluster-pilot/PRODUCTION.md)
and allow the meter to refresh. Compare the same draft and retained
reports. A capped preview can legitimately differ from the band strip.
Recheck with a delayed final arrival if counts unexpectedly drop to zero.
