# ADR-0417: DXSpider login prompt before PC18

- Status: Superseded
- Date: 2026-12-15
- Decision Origin: Troubleshooting chat

## Context

DXSpider can write its login prompt without a line ending. GoCluster sends
its callsign without waiting for that prompt, so the first complete line can
contain both the prompt and the capability banner.

## Decision

Only outbound dxspider sessions awaiting local initialization strip one
literal `login: ` from lines starting with `login: PC18^DXSpider Version: `.
Count the entire line against the reader limit first. Apply the usual parser,
family checks, preference, deadlines and PC22 completion rule.

## Alternatives considered

1. Waiting for a prompt would stall peers that send none.
2. Searching text for PC frames would let unrelated text drive negotiation.
3. Ignoring the combined line loses the capability before legacy fallback.

## Consequences

### Benefits

Both tested receiver versions can negotiate PC9x on initial contact.

### Risks

Other prompt spellings remain unsupported. The prefix provides no identity
or authentication assurance.

### Operational impact

Existing sessions keep their negotiated mode. No configuration changes.

## Links

- [Startup rules](../../peer/README.md#control-plane)
- [Boundary tests](../../peer/dxspider_login_test.go)
- [TSR-0158](../troubleshooting/TSR-0158-dxspider-login.md)
- Superseded by [ADR-0431](ADR-0431-dxspider-password.md)
