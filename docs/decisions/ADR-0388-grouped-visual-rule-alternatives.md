# ADR-0388: Grouped Visual Rule Alternatives

- Status: Accepted
- Date: 2026-11-29
- Decision Origin: Troubleshooting chat

## Context

The browser already saved a Boolean expression in one slot. The visual editor
could create OR groups of individual conditions. A rule such as 160m/P5 or
80m/VK,ZL,LZ needs two conditions within each alternative. See
[TSR-0152](../troubleshooting/TSR-0152-single-slot-browser-and-telnet-rules.md).

## Decision

An Either/or group consists of alternatives. Each alternative is one or more
existing conditions joined by AND. The card combines items outside groups
with AND as before. Use the existing compiler and schema-seven expression
field. The visual editor opens an expression only when its structure and
operands can be shown and reserialized faithfully. Other valid expressions
stay editable as text.

Validate draft structure before preview and Apply. An unfinished alternative
stays visible in the draft. The console and Filter Lab use the same visual
model and controls.

## Alternatives considered

1. A second visual mode for compound rules would add a conversion path and
   duplicate controls used by simple rules.
2. A recursive rule editor would expose arbitrarily nested Boolean expressions
   and expand the editing and verification surface.

## Consequences

Both alternatives fit in one slot. Existing expressions, limits, revision
checks and saved profiles use the same protocol. An older browser can edit
the compound expression as text.

## Links

- [Console guide](../../cloudflare/gocluster-site/site/start/web-console/index.html#example-either-or)
- [Browser regressions](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [ADR-0377](ADR-0377-browser-band-strip-filter-scope.md) governs invalid-draft previews.
