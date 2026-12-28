# Support Card: Peer Connectivity

## Match

Use for failed peering, CCCluster startup stalls, repeated peer disconnects or
questions about PC20, PC22 and startup pings. Also use when an inbound partner is disconnected
before the login prompt or refused because of its address.

## First Safe Check

Separate remote login rejection from an incomplete protocol handshake. Request
redacted peer family, deployed version, connection state and bounded wire/log
evidence. Keep private hosts, passwords and topology redacted.

## Must Include

- Duplicate-stream refusal happens before peering; freeing a stream does not
  prove the subsequent handshake succeeded.
- Outbound ccluster answers PC20 after initialization with fresh configuration
  (PC9x A/K or legacy PC19), then PC22 and completes establishment. Outbound
  DXSpider still requires remote PC22. Inbound family paths remain unchanged.
- Handshake PC51 replies follow existing destination rules and priority output.
  Pings do not establish authority or extend fixed deadlines.
- Bannerless startup eligibility remains; local initialization is not proof of
  remote identity. Startup A/K cannot replace mandatory established C/A recovery.
- Clock/publication/admission/control-queue gates can close otherwise valid
  sessions. Reconnection alone cannot cure a still-failing gate.
- A wire simulation, a production-session test and a deployed cluster result
  support different claims. Short successful sessions do not prove complete
  CCCluster interoperability or sustained-resource qualification.

- An inbound close with no login prompt can mean no partner is accepted from
  that address, or that address has three unfinished logins. Read `reason` and
  `outcome` in the peer log.
- `outcome=observed` is a warning. The address did not stop the login, though
  setup can still fail later. `outcome=refused` is a refusal.
- A partner's `allow_ips` replaces its `host` in both settings.
  `enforce_peer_address` affects passwordless records without `allow_ips`.
- Hostname partners recover after DNS returns without a restart.

## Must Avoid

- Do not tell an operator to copy a logged address into `allow_ips` until the
  partner confirms it. The caller may be an impostor.
- Do not suggest allowing a proxy or NAT address shared by every caller.
- Do not add diagnostic PC18 banners or suggest extending timeouts as the fix.
- Do not attribute every failed login to protocol compatibility.
- Do not infer establishment from TCP reachability, PC18 or initial A/K alone.

## Sources

- [Peer control plane](../../peer/README.md#control-plane)
- [Inbound peer addresses](../../docs/OPERATOR_GUIDE.md#inbound-peer-addresses)
- [ADR-0459](../../docs/decisions/ADR-0459-inbound-peer-address-checks.md)
- [ADR-0260](../../docs/decisions/ADR-0260-cccluster-outbound-handshake.md)
- [TSR-0045](../../docs/troubleshooting/TSR-0045-cccluster-outbound-handshake.md)
- [PC92 qualification](../../docs/pc92-qualification.md)
