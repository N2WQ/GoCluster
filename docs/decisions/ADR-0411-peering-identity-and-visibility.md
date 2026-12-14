# ADR-0411 — Peering identity and user visibility

- Status: Accepted
- Date: 2026-12-14
- Decision Origin: Design

## Context

The configured compatibility numbers did not identify the executable.
DXSpider 83bb149 requires four version digits and rejects an entire mixed
membership record containing its own callsign. Different authoritative
snapshots for the same origin can replace one another downstream.

## Decision

Use the [service identity and migration rules](../../peer/README.md#pc18-and-pc92-compatibility-profile).
Freeze the identity before startup. This replaces the numeric settings in
[ADR-0230](ADR-0230-pc18-pc92-authority-and-bounds.md) and refines the peer
portion of [ADR-0236](ADR-0236-date-only-build-version.md). Local version
reporting, build workflow and PC19 stay independent.

Keep one complete topology. Only after required records, offer the eligible
users separately at the configured hop count. Preserve the C/A baseline and
flush receipt. After interrupted recovery use current surviving users, keeping
withdrawals ahead of additions. No per-peer retry history. Optional writes
use spare origin timestamps and existing queue bytes and slots, leaving room
for a Telnet reply. Withdrawal shares the original two-second stop deadline.

## Alternatives and consequences

Recipient-specific C records make downstream membership path-dependent.
A users-only C deletes legitimate node edges. Sending A before C can exhaust
a full receiver before C removes departed users. Required-first supplements
improve discovery while adding bounded traffic and queue occupancy. Alternate
paths can reorder messages, and missed withdrawals can leave stale users.
Peer acceptance requires receiver evidence. Replace the numeric scheme before
January 2047. Rolling back requires the matching older YAML and executable.

## Validation

Use the [receiver procedure](../../peer/testdata/dxspider/README.md) and
[TSR-0156](../troubleshooting/TSR-0156-pc92-self-reference.md).
Exercise UTC boundaries, startup failure, configuration migration, interrupted
recovery, mixed withdrawals, timestamp and queue pressure and full fan-out.
Reconsider supplements when affected receivers handle self-references reliably.
