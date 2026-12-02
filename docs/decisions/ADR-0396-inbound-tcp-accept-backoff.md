# ADR-0396: Inbound TCP Accept Backoff

- Status: Accepted
- Date: 2026-12-01
- Decision Origin: TCP stack audit, approved scope v3

## Context

The inbound Telnet and peer accept loops immediately repeated failed socket
accepts. A persistent failure could consume CPU and emit a diagnostic on every
attempt. Telnet also repeated accepts on an unexpectedly closed listener.

## Decision

Both loops wait 5 ms after the first retryable failure, then double the delay
to a maximum of one second. Every successful socket accept resets the delay
before admission. The accept loop owns the retry timer. Telnet uses its shutdown
channel. Peer shutdown signals the listener before closing its socket and
beginning withdrawal. Closing the socket still wakes an accept in the kernel.

An active failure streak submits a diagnostic on its first error and on the
next failed attempt at least one minute after the last report. Each failure
report carries the cumulative count and latest error. A successful socket
accept submits one recovery report before admission. Telnet timestamps that
accept before recovery reporting so the existing prelogin deadline still runs
from socket acceptance.

Normal shutdown is quiet. An unexpected closed-listener error ends its accept
loop and submits one system log record. The listener stays closed until the
process restarts. Existing sessions continue under their current owners.

## Alternatives considered

1. Go exposes a deprecated temporary-error classification with platform
   differences. Retrying other accept errors keeps the existing opportunity
   for recovery on each supported platform.
2. A shutdown flag can classify a closure once the loop runs. A wake-up signal
   also interrupts the wait itself while the peer manager's context remains
   live for withdrawal.

## Consequences

Persistent failures produce at most one retry per second at the delay cap and
one progress report per minute per listener. A persistent socket error can
still prevent new connections. Telnet retry and recovery reports use the system
log. Peer reports use the optional peer diagnostic stream. Terminal listener
closure uses the system log for either listener. The logging delivery and
deduplication policies in [ADR-0333](ADR-0333-shared-bounded-runtime-logging.md)
still apply.

## Links

- [Operator guide](../OPERATOR_GUIDE.md#inbound-tcp-listener-errors)
- [Retry timing and reporting tests](../../internal/netutil/accept_test.go)
- [Telnet listener tests](../../telnet/accept_backoff_test.go)
- [Peer listener tests](../../peer/inbound_listener_test.go)
