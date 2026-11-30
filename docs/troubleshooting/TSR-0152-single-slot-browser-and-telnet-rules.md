# TSR-0152 - Complex Rules in the Browser and Telnet

Status: Monitoring
Date Opened: 2026-11-29
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Browser rule builder, GO Telnet input
Trigger Source: Operator report
Led To ADR(s): ADR-0388, ADR-0389

## RCA Summary

- What happened: An operator could enter a rule that paired different DX countries with different bands as text, but could not build it visually in one slot. The discussion also exposed a shorter input limit for rules entered in Telnet.
- Why: Each visual OR alternative could contain only one condition. The Telnet reader applied the ordinary line limit to the complete command before the expression compiler saw it.
- What fixed it: The browser now groups AND conditions within each OR alternative. GO Telnet grants the existing expression budget after a valid rule header.
- Operator/support answer: Start a visual rule with **Either/or group**. Use **Add AND condition** inside each alternative. On Telnet, type the complete expression after a valid GO rule header.

## Triggering Request

- Request date: 2026-11-29
- Request summary: Visually create one slot for 160m/P5 or 80m/VK,ZL,LZ, and allow long hand-written GO Telnet rules.
- Request reference: Owner chat and Approved v4.

## Symptoms and Impact

The browser could save the compound expression as text. The visual builder could reproduce its matches using two Show slots, which consumed a second slot and did not satisfy the requested edit model. On a default Telnet session, a valid expression could exceed the 128-byte command line before reaching the compiler.

## Hypotheses and Tests

1. The cluster rejects an OR between compound alternatives. Outcome: Rejected. The original browser compiled the exact expression and round-tripped one slot with a simulated schema-seven peer.
2. The editor cannot represent two AND conditions inside each OR alternative. Outcome: Supported. The expression reopened in text mode and the visual group offered only individual conditions.
3. Browser Apply shares the typed command-length limit. Outcome: Rejected. Apply sends a short header and a separately bounded YAML body in a WebSocket message.

## Findings

- Root cause: The visual model grouped individual conditions under OR but had no representation for an AND alternative. Separately, the Telnet reader enforced the ordinary line limit before dispatching a GO rule.
- The old preview cache used serialized expression text. An unfinished group could disappear from that text and leave the previous preview visible.
- The old text-to-visual conversion dropped quote information before checking the projected expression. A quoted operand could become a wildcard. The projection now checks validity, fidelity and the controls' ability to show the value.
- The Telnet prefix helper already recognized rule text for punctuation and echo. Its permissive recognition is insufficient to grant a longer line.

## Decision Linkage

[ADR-0388](../decisions/ADR-0388-grouped-visual-rule-alternatives.md) defines the visual group boundary. [ADR-0389](../decisions/ADR-0389-go-telnet-rule-input-limit.md) defines the Telnet input allowance.

## Verification and Monitoring

- The browser regression exercises the exact pairs, crossed pairs, empty branches, schema-seven readback, and Filter Lab. Telnet boundary tests exercise complete accepted expressions and whole-line refusal.
- Check the served bundle or node version when operators report the earlier behavior after release. Both changes reuse the existing saved expression format.

## References

- [Web console guide](../../cloudflare/gocluster-site/site/start/web-console/index.html#example-either-or)
- [Telnet rule limits](../../telnet/README.md#filters)
