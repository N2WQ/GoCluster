# TSR-0156 — PC92 membership rejected on self-reference

Status: Monitoring
Date Opened: 2026-12-14
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: peer
Trigger Source: Chat request
Led To ADR(s): ADR-0411

## RCA Summary

A peer can remain in PC9x and accept K yet miss local users when it rejects
an entire membership record containing its own callsign.

## Root cause or best current explanation

In isolated tests the [83bb149 receiver](https://github.com/EA3CV/DXSpider/blob/83bb14958536748a81ba22bb205536ab761250d1/perl/DXProtHandle.pm#L2982-L2999)
rejected mixed A/C/D containing its own callsign before applying other
members. Changing the numeric identity alone reproduced the same loss.
Removing only that member restored user visibility. The older 3e9b362
receiver accepted the mixed configuration.

## Fix or mitigation

Run the [two-revision checks](../../peer/testdata/dxspider/README.md).
Compare receiver route membership after the full C/A and after the separate
user A. Check the next hop independently. A successful local flush, a green
connection or an accepted K cannot establish membership. For local pressure
inspect the supplemental admission counters in [peer operations](../../peer/README.md#pc18-and-pc92-compatibility-profile).
Avoid disclosing user IPs or credentials in diagnostic reports.

[ADR-0411](../decisions/ADR-0411-peering-identity-and-visibility.md) keeps the
full topology and supplements mixed records. An extra A cannot remove stale
users after a missed D. Verify the receiving implementation and its actual
membership before declaring recovery. No production incident is inferred.
