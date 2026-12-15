# ADR-0412: Automatic public IPv4 in PC92

- Status: Accepted, discovery ownership superseded by [ADR-0414](ADR-0414-console-ipv4.md)
- Date: 2026-12-14
- Decision Origin: Design

## Context

An EC2 node or a node behind NAT can have only a private interface address.
Peers should learn the public IPv4 without depending on a manual update.

## Decision

Extend [ADR-0411](ADR-0411-peering-identity-and-visibility.md) with
[automatic discovery](../../peer/README.md#public-ipv4-discovery). The manager
owns lookup lifetime. Only the protocol controller decides what to publish.
A session remembers the address generation attempted on its last admitted K,
so discovery between handshake and registration cannot strand the peer.
Keep stored membership baselines and capacity checks independent of the lease.

## Alternatives considered

A static address needs maintenance after reassignment. HTTPS alone can
identify a shared gateway even when AWS knows an instance-specific address.
Making lookup synchronous would put a remote service on the handshake path.

## Consequences

The default enables external requests on upgrade. The fallback cannot prove
inbound reachability and a previous address can stay visible during outages.
The local lease expires after 24 hours. Remote retention depends on receiver
behavior. Operators can disable discovery and advertisement together in
[peering configuration](../../data/config/README.md#public-ipv4-advertisement).

### Ownership and bounds

Discovery adds one permanent cancellation parent to the
[existing manager ownership model](../pc92-v15-ownership-validation.md).
It consumes no transport credits. One worker runs one source at a time,
with a single retry timer, one connection per fixed destination, an 8 KiB
response header limit, a 1024-byte token limit and a 64-byte address limit.
Each read allows one extra byte to detect overflow. No idle connections,
token history or response bodies are cached. Dial and TLS deadlines bound
detached transport work. OS DNS activity may outlive a canceled caller.

A single atomic pointer retains a fixed-size address, timestamp, generation
and literal source. The writer and controller can briefly hold previous
snapshots across replacement. The controller tracks one expiry generation
and one 64-bit generation per session. The existing bounded pending-K index
coalesces notifications. The additional diagnostic reason raises the fixed
limit to 20 in 32 buckets. The index allocation test still requires the
1 MiB envelope. These are ownership limits, not a process-memory guarantee.

## Validation

See [worker tests](../../peer/external_ip_test.go), [protocol boundaries](../../peer/pc92_external_ip_test.go)
and the [DXSpider receiver fixture](../../peer/pc92_interop_test.go). A missed
change after registration, blocked shutdown or lost mandatory membership
invalidates this design.
