# TSR-0177 - PSKReporter clients displacing each other

Status: Monitoring
Date Opened: 2026-12-31
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: PSKReporter MQTT identity
Trigger Source: Resilience audit
Led To ADR(s): ADR-0468

## RCA Summary

At 2114d9bf two nodes preparing MQTT options in the same Unix second used
the same client ID. The [broker](https://www.mqtt.pskreporter.info/#good-to-know)
disconnects the older session. Jitter staggers retries but both clients
keep presenting the same ID. Either node can miss spots and path observations.

## Root cause or best current explanation

The [supervisor](../../pskreporter/mqtt_lifecycle.go) constructs options once.
[Paho](../../third_party/paho.mqtt.golang/message.go) copies the ID into CONNECT.
The [session test](../../pskreporter/mqtt_identity_test.go) applies the duplicate
rule to decoded packets and confirms eviction. No production incident or
live broker reproduction is established.

## Fix or mitigation

[ADR-0468](../decisions/ADR-0468-pskreporter-identity.md) adds node identity
and millisecond precision. Give each active node a distinct server.node_id.

## Verification and monitoring

The local test delivered spots to two distinct nodes at one simulated
start time and kept each receiving while its peer reconnected. For recurring
disconnects compare node IDs and start times, then check subscription
failures and payload age in the [feed guide](../../pskreporter/README.md#connection-and-health).
A lost connection alone cannot establish a collision.
