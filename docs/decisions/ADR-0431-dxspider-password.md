# ADR-0431: Answer DXSpider password prompts during outbound startup

- Status: Accepted
- Date: 2026-12-18
- Decision Origin: Troubleshooting chat

## Context

DXSpider can send both prompts and PC18 on one line. Global password
enforcement also makes an existing account without a password wait for a
blank reply. Waiting for a complete line leaves both sides waiting.

## Decision

Keep configured passwords pipelined. Only before outbound DXSpider local
initialization, if no password was configured, answer the exact unfinished
`login: password: ` once with CRLF. Keep the original bytes and deadline.
Accept that prefix immediately before `PC18^DXSpider Version: ` if the
configured password was queued or this same sentence received the blank
reply. A line ending or overflow consumes the latter permission. Preserve
the existing `login: ` exception, normal PC18 checks and PC22 requirement.

## Alternatives considered

1. Sending an unconditional blank adds unwanted input to ordinary sessions.
2. Searching arbitrary text for PC18 broadens the handshake grammar.
3. Waiting for a terminated prompt stalls the empty-password exchange.

## Consequences

### Benefits

Both password paths can negotiate capabilities before legacy fallback.

### Risks

TCP may split longer text exactly after the prompt. One blank can be queued
before the suffix arrives. The full banner still has to pass validation.
Queue admission proves neither delivery nor authentication.

### Operational impact

A missing required password can cause a rejection on each reconnect.
Correct the private peer configuration. No new setting is required.

## Links

- Supersedes [ADR-0417](ADR-0417-dxspider-login.md)
- [TSR-0158](../troubleshooting/TSR-0158-dxspider-login.md)
- [Session tests](../../peer/dxspider_login_test.go) and [receiver tests](../../peer/pc92_interop_test.go)
