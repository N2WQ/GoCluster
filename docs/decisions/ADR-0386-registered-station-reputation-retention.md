# ADR-0386: Registered Session Ownership of Station Reputation

- Status: Accepted
- Date: 2026-11-28
- Decision Origin: Troubleshooting chat

## Context

The station sweep could discard state for an established session after idle
expiry or under shard pressure. The next manual post recreated ordinary
probation without a login lookup. The manual DX caller also normalized the
sender before passing it to a Gate that normalizes, which could select a
different key for a repeated portable suffix with a numeric SSID.

## Decision

Each registered Telnet or browser slot protects its baseline station. The
registry adds a reference before publishing a newly occupied slot and releases
it after actual removal. A same-transport replacement reuses the slot. Pending
registration and displaced cleanup have no reference of their own. A login can
hold a reference before its enrichment finishes. Registration itself establishes
no allowance or trust. Manual DX passes the registered identity to the Gate,
which applies the same normalization as login. Existing display and history
identities follow their current contracts.

Both sweep passes keep protected entries. Inactive entries remain eligible for
idle expiry and pressure trimming. Protection counts toward the shard's soft
target. A stable sweep can end above the target when there are more protected
entries than the target. Concurrent cleanup can leave a newly inactive entry
eligible for a later sweep. The final removal leaves the existing timestamps
and deadlines intact.

The registry and call shards take a short protection lock. A sweep holds that
lock for each deletion decision and deletion, with no reverse lock path. The
table owns one bounded string key and count per registered baseline. The runtime
connection ceiling bounds the protected population, including replacements.
Direct server callers with no positive connection ceiling use existing expiry
behavior. The table snapshot reports protected stations and references separately
from the registry and the ordinary state map.

Station state retains bounded copies of the four diagnostic strings, at most
256 bytes each. Historical ASN and country data stay in the existing store and
continue to drive login decisions. Production posting has the finite band
catalog plus the unknown band. These bounds describe the newly protected state,
while inactive state still uses the periodic sweep and map backing can reflect
prior peaks. Process RSS also includes allocator activity and other components.

## Alternatives considered

1. Refresh idle timestamps on session traffic. A quiet session could still
   expire, and the capacity pass could still delete it.
2. Recreate state on demand from login or disk evidence. This would need to
   recover shared counts and deadlines and could put I/O on the posting path.

## Consequences

A continuously registered station keeps its login diagnostics and allowance
through both sweeps. Normal quota-window advancement and login risk tightening
still apply. Concurrent login enrichment keeps its existing publication order.
A late publication from a displaced session leaves registration accounting to
the registry. Rollback uses the previous executable with the existing history.

## Links

- Refines [ADR-0271](ADR-0271-shared-station-reputation.md).
- [TSR-0150](../troubleshooting/TSR-0150-connected-station-reputation-expiry.md)
- [Station reputation contract](../domain-contract.md#station-reputation)
- [Gate tests](../../reputation/station_slots_test.go) and [wire tests](../../telnet/reputation_slots_test.go)
