# ADR-0459: Check inbound peers by address instead of a secret

- Status: Accepted
- Date: 2026-12-28
- Decision Origin: Design

## Context

An inbound partner was identified by the callsign it typed. Anyone could type
a configured callsign unless the peer record had `allow_ips` or a password.
Most records already name the partner's `host`, but inbound login ignored it.

Every connection also received a login prompt and took one of 128 pending
places shared with outbound dials. One remote computer could hold them all.

## Decision

Give each enabled inbound partner one expected address, using the first of:

1. its own `allow_ips`, which replaces `host` and always applies;
2. no address check when it has a password;
3. its `host`, either an IP address or the addresses its name resolves to;
4. none.

`peering.acl.enforce_peer_address` decides what a mismatch means for the last
two. False, the shipped and omitted value, admits as before and logs what
enforcement would refuse. True refuses partners that call from elsewhere,
have an unresolved name, or have no address. The global `peering.acl` lists
remain extra filters and never supply a partner's address.

Close a connection before the login prompt when no partner could be admitted
from its address. This uses the login rule, so it refuses nothing that login
would accept. Limit each address to three unfinished logins, grouping IPv6 by
/64. Loopback, private and link-local addresses are exempt because a local
proxy or NAT presents them for every caller. Both controls are always active.

Look up hostnames in one background worker. Startup, the listener and logins
never wait for DNS. Passes run every five minutes, every minute while a name
has never resolved, and after an address refusal, with at most one pass
starting per minute. IPv4 and IPv6 answers are kept separately. A failed
lookup keeps the last good answer without an age limit.

Limit peer-log records for connections that have not become a session to the
first occurrence and one counted summary per minute for each reason and
partner.

## Alternatives considered

1. Enforce at once. Partners whose outgoing address differs from their host
   would lose their link on upgrade.
2. Combine `allow_ips` with `host`. A changed DNS record could then widen a
   restriction the operator wrote exactly.
3. Expire old answers during a DNS outage. The outage would disconnect
   partners whose addresses had not changed.
4. Resolve during login. An unknown caller could then trigger DNS traffic and
   hold a pending place while it completes.
5. Limit connections per unit of time. A reconnecting partner could be locked
   out, and distinct refused addresses already cost no pending place.

## Consequences

### Benefits

- A typed callsign is no longer enough once enforcement is on.
- Refused addresses cannot crowd out partners or outbound dials.
- Partners whose DNS recovers are admitted without a restart.

### Risks

- An address is weaker than a cryptographic identity. Anyone sharing the
  partner's address, or controlling its DNS name, passes this check.
- A password-only partner keeps the login open to every address.
- A partner that drops during login three times can wait about three minutes
  for its places to be released.
- After DNS changes, an old address stays accepted until the next good answer.

### Operational impact

Restart to change the setting. Follow the
[operator guide](../OPERATOR_GUIDE.md#inbound-peer-addresses) before enabling
it. Set it to false and restart to return to the previous admission rule. The
early close and the three-login limit remain.

Address state is bounded by 64 names with 16 addresses for each family. Login
counts are bounded by the 128 pending places. Log state holds one fixed-size
entry for each reason and configured partner.

## Links

- Related tests: [admission](../../peer/admission_test.go), [lookup](../../peer/address_lookup_test.go), [configuration](../../config/peering_address_config_test.go)
- Related docs: [peer README](../../peer/README.md), [configuration](../../data/config/README.md#inbound-peer-addresses)
- Related decisions: [ADR-0396](ADR-0396-inbound-tcp-accept-backoff.md)

## Release impact

```yaml
id: inbound-peer-address-checks
title: Inbound peers can be checked by address
audience: [configuration, server]
summary: Operators can require passwordless peers to connect from their configured host, and one address can no longer fill the peer login queue.
reason: A caller could claim a partner's callsign, and unfinished logins could block other peer links.
operator_action: optional
recommendation: Review address_check entries in the peer log for a few days, then set enforce_peer_address to true.
impact: Each public address may have three unfinished peer logins. Callers that no peer record could accept are disconnected before the login prompt. Repeated peer log entries are counted once a minute.
configuration:
  - file: peering.yaml
    setting: peering.acl.enforce_peer_address
    change: added
    shipped: "false"
    omitted: "false"
    activation: restart
references: [ADR-0459]
```
