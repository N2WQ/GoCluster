# ADR-0389: GO Telnet Rule Input Limit

- Status: Accepted
- Date: 2026-11-29
- Decision Origin: Troubleshooting chat

[ADR-0390](ADR-0390-sixteen-go-filter-slots.md) extends numbered headers to
two-digit slot numbers and documents rollback for expanded profiles.

## Context

The full edited line limit applied before dispatch, so the default 128-byte
limit cut off valid expressions that fit the rule compiler's larger budget.
The owner selected an allowance for hand-written GO Telnet rules. See
[TSR-0152](../troubleshooting/TSR-0152-single-slot-browser-and-telnet-rules.md).

## Decision

When the edited line first needs additional bytes, recognize the checked
`PASS RULE` shortcut or numbered `PASS RULE` and `REJECT RULE` headers.
The complete header including all separators fits the configured ordinary
limit. Check the active GO selection at this point. Permit the remaining
raw expression bytes up to the compiler's existing 1,024-byte limit. Erasing
to or below the ordinary limit clears this eligibility. A node with a larger
ordinary limit still accepts framing within that limit and applies the existing
compiler budgets on dispatch.

Use the dispatch-time dialect and slot checks before publication. Login, native
CC, browser command headers, and machine headers keep their existing limits
and recovery. Rejected lines use the existing physical-line recovery path.

## Alternatives considered

1. Raising the general default would widen ordinary commands, native CC,
   and machine and browser headers.
2. Extending partial header prefixes would affect rejection timing for ordinary
   input on nodes configured with very small limits.

## Consequences

With single-space headers, the three GO rule forms can carry 1,024 expression
bytes in 1,034, 1,036 and 1,038 total edited bytes. The configured header limit,
client-side entry limits, and the canonical expression budget still apply.
Profile and machine upload formats are stable across rollback.

## Links

- [Telnet reader](../../telnet/machine_input.go)
- [Telnet rule limits](../../telnet/README.md#filters)
- [ADR-0266](ADR-0266-bounded-human-line-rejection.md) governs whole-line recovery.
