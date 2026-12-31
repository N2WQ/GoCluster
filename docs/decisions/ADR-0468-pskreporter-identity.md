# ADR-0468: PSKReporter client identity

- Status: Accepted
- Date: 2026-12-31
- Decision Origin: Resilience audit

## Context

[TSR-0177](../troubleshooting/TSR-0177-pskreporter-identity.md) describes
repeated broker takeovers when nodes share a second-based ID.

## Decision

Send the full server.node_id including SSID, a hyphen and the feed start
time in Unix milliseconds encoded in base 36. Retain it through reconnects
and protocol fallback. Percent-encode unsafe bytes, including +, # and
literal percent. Reserve !empty for missing IDs. Only when the encoded
identifier would exceed the MQTT 65,535-byte string limit, replace the
node portion with !sha256- and the hex SHA-256 of the original bytes.

## Alternatives considered

Time alone cannot distinguish simultaneous starts. A random suffix could
also separate duplicate starts but the owner chose deterministic identity.

## Consequences

Distinct ordinary callsigns can start simultaneously. The broker sees the
node identity. Matching node IDs and start milliseconds still collide.
Digest collisions are theoretically possible. Brokers may impose shorter
limits, especially with MQTT 3.1. Local tests cannot establish acceptance
of unusually long IDs on public brokers. No settings change is required.
Reverting restores second-based collision risk.

## Links

- Extends [ADR-0364](ADR-0364-pskreporter-session-recovery.md) without changing retry policy.
- [Packet and delivery tests](../../pskreporter/mqtt_identity_test.go)
- [Runtime recovery test](../../internal/cluster/pskr_recovery_test.go)

## Release impact

```yaml
id: pskreporter-node-identity
title: Keep simultaneous PSKReporter feeds connected
audience: [server]
summary: Nodes with different callsigns or SSIDs can start together without displacing each other on PSKReporter.
reason: Nodes starting in the same second previously shared an MQTT client ID.
operator_action: recommended
recommendation: Give each running node a distinct server.node_id in app.yaml.
impact: The broker sees the node ID and feed start time. Two copies with the same ID starting in the same millisecond can still collide.
references: [ADR-0468, TSR-0177]
```
