# TSR-0174 - License file left open after a slow lookup

Status: Monitoring
Date Opened: 2026-12-28
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: FCC and ISED license lookups
Trigger Source: Chat request
Led To ADR(s): none

## RCA Summary

A US or Canadian license lookup that took longer than five seconds could
leave the license file open until the node restarted. Windows then refuses
to replace the file, so every later refresh fails and the old data stays in
use. No production incident was established.

## Evidence

The fault was first seen in the peer license checks of
[ADR-0460](../decisions/ADR-0460-faithful-peer-spot-forwarding.md), which
avoid it by not canceling their statements. On `40846c8a` it was reproduced
in ordinary lookups through `LookupForADIF`, with the real five-second limit
and an answer that arrived just after it. Replacing the file then failed with
"Access is denied" after the database had been closed. Opening a license file
and the replay readiness check were exposed in the same way.

A lookup that was still running at five seconds already made its caller wait
until it ended. SQLite notices an interruption only at certain steps, and a
lookup by callsign passes few of them.

## Root cause or best current explanation

In `modernc.org/sqlite` v1.36.1, `stmt.query` returns the context's error when
the context has ended, even if it already holds a result. It drops that result
without closing it. The statement is never finalized, and SQLite keeps the
file open for it after `sql.DB.Close`. The driver closes the result from
v1.40.1 on, by source reading only.

## Fix or mitigation

[Ordinary lookups](../../uls/license_check.go) and the opening checks now let
a running statement finish and never pass it a context that can be canceled.
Waiting for a pool connection still stops at the limit, no further statement
starts after it, and [Canadian event rows](../../uls/ised_lookup.go) are not
read past it. A late answer is still "unavailable" and is logged once.

Rejected alternatives:

- Finish the statement on another goroutine. It would limit the caller's wait
  on a stuck disk, but needs its own limits and does not improve the leak fix.
- Upgrade the driver. It also replaces the SQLite engine and support library
  for builds, lookups and tools, so it needs its own change and tests.

## Verification and monitoring

[Tests](../../uls/lookup_release_test.go) cancel inside each lookup statement
and check that the file is released, on Windows by removing it and on Linux
through `/proc/self/fd`. A context that records who asks for its cancellation
signal covers the statements that cannot be stopped from inside. A sweep of
short time limits was tried and rejected: on Ubuntu as few as 4 of 400 limits
took effect.

If a refresh keeps failing with "Access is denied" or "being used by another
process", look for another program that holds the license file.

Limits that remain:

- A lookup still stuck during the 60-second replacement window can fail that
  one refresh.
- Refresh, import and the console's database-size reading still pass a
  cancelable context. It ends only at shutdown, when the process releases
  every file.
- A panic inside the SQLite library can keep its connection and the file in
  use until restart. This now also applies while reading further rows. No
  such panic is known.

## Decision linkage

No contract changes. The five-second budget in
[ADR-0354](../decisions/ADR-0354-peer-flood-verdict-and-retirement.md) and the
source ownership in
[ADR-0254](../decisions/ADR-0254-canadian-ised-license-and-state-reuse.md)
stay as they are.

## Release impact

```yaml
id: license-file-left-open
title: Release license files after a slow lookup
audience: [server]
summary: A US or Canadian license lookup that takes longer than five seconds no longer leaves the license file open.
reason: On Windows an open file could block every later license refresh until the node restarted.
operator_action: none
impact: Lookup answers, limits, retries and log messages stay the same.
references: [TSR-0174, ADR-0254, ADR-0354, ADR-0460]
```
