# ADR-0414: Standalone public IPv4 discovery

- Status: Accepted
- Date: 2026-12-14
- Decision Origin: Design

## Context

Standalone nodes displayed `IP: --` indefinitely because discovery depended
on starting the peer manager. Existing operators could disable both network
requests and publication by turning advertisement off.

## Decision

Supersede the ownership rule in [ADR-0412](ADR-0412-public-ipv4.md).
An advertising manager owns one serial lookup and shares its lease with
the dashboard. Otherwise an active dashboard can own one private lease.
Each owner cancels and joins its worker before retiring diagnostics.
Keep the same providers, validation, expiry and PC92 publication rules.

## Alternatives considered

Separate simultaneous workers would duplicate requests and could disagree.
Moving all discovery to the runtime would couple peer startup, change
notifications and diagnostics to an externally managed lease.

## Consequences

Standalone consoles now make requests by default. The HTTPS fallback
reveals the outbound address to ipify. An absent discovery key inherits
the existing advertisement setting so explicit opt-outs survive upgrades.
See [controls](../../data/config/README.md#public-ipv4-advertisement),
[runtime tests](../../internal/cluster/console_stats_test.go) and
[discovery and privacy tests](../../peer/external_ip_test.go).
