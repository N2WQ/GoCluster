# TSR-0166 - Geography startup test removes data during logout

Status: Monitoring
Date Opened: 2026-12-20
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Geography startup tests
Trigger Source: Chat request
Led To ADR(s): none
Tags: geography, telnet, profile, cleanup, race

## RCA Summary

Two Linux race runs reached the end of the prediction-off checks and then
failed to remove the test data directory. The fixture closed its socket
without waiting for the server to finish the session's profile work.
The test now verifies registration and a test-only greeting marker, then
waits for logout before shutdown. No operator action is required.

## Symptoms and evidence

The [December 17 rehearsal](https://github.com/N2WQ/GoCluster/actions/runs/50091662644/job/154439973024)
and [December 20 race run](https://github.com/N2WQ/GoCluster/actions/runs/50649144614/job/156286488218)
both recorded the child execution marker, server shutdown and disconnection
of the registered test client. Both ended with `directory not empty` under
`001/data`. The marker precedes deferred cleanup, so it cannot prove a
successful exit.

## Root cause or best current explanation

The [server](../../telnet/configuration_session.go) can save the last
client's profile after socket closure and before removing the client from
the registry. This leaves a window in which the fixture can start deleting
the directory while the server still uses it. Neither log names the writer
that populated the directory. Other writers remain possible.

## Fix or mitigation

The [geography test](../../internal/cluster/geography_startup_test.go)
uses the [existing login checks](../../internal/cluster/telnet_command_pacing_status_test.go) after the prompt.
It arranges [session cleanup](../../internal/cluster/delivery_registration_test.go)
before sending the callsign. The fixture opens one Telnet connection.
Registration precedes admission ticket release. After socket closure,
checking for no pending login and then no registered client covers that
client's profile save attempt before runtime shutdown and directory cleanup.

## Verification and monitoring

On Windows, temporary probes in ordinary and race builds observed one registered
client at the greeting and zero pending logins and clients before shutdown.
An injected partial callsign preserved the write failure and also left both
counts at zero. When the registered socket was held open, the child refused
directory reuse after 15 seconds and exited with status 1 before shutdown.
The parent removed the isolated fault directories after the children exited.
No fault injection remains in the test.

If cleanup fails again, identify the remaining writer before changing the
wait. A login retirement timeout and a failure to load a geography table
require separate investigation.

## Decision linkage

[ADR-0344](../decisions/ADR-0344-required-shared-geography.md) still requires
shared geography on startup. The fixture follows the login sequencing in
[TSR-0135](TSR-0135-ci-fixture-inputs-and-synchronization.md). No change
to server shutdown, registration or persistence policy.

## Release impact

```yaml
id: geography-startup-cleanup
title: More reliable geography startup tests
audience: [internal]
summary: The startup test waits for the test client to finish logging out before removing its files.
reason: Profile saves could overlap cleanup and interrupt nightly or release checks.
operator_action: none
references: [TSR-0166]
```
