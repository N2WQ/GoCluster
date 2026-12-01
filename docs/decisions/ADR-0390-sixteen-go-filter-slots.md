# ADR-0390 Sixteen GO Filter Slots

- Status: Accepted
- Date: 2026-11-30
- Decision Origin: Design

## Context

Ten independently editable Boolean rules can limit how operators organize a
filter even when its expressions fit the existing aggregate budgets. The
owner approved six additional slots and preservation of current filters.

## Decision

Current GO banks use slots 0–15. Existing slot identities, defaults,
expressions, PASS and REJECT precedence, expression budgets, preset ownership
and generation-seven storage format carry forward. A longer slot token adds
one byte to the numbered Telnet command header. It uses the same header and
expression admission as a single-digit token.

Generation seven carries the widened bank through Telnet, schema 7, profiles
and presets. Admission of an expanded bank checks complete GO human responses
and the login filter block, including when GO is inactive. It retains existing
transport, storage and decode budgets. Lower-only GO keeps its existing
admission. Native CC remains a separate bank with its own bounds.

Schema 6 keeps slots 0–9. On an active GO bank with a higher slot, FILTER and
CONFIG direct clients to schema 7 rather than returning or accepting a partial
bank. Shared settings and capability readback remain available. Schema 7
advertises current GO limits independently of the nested schema 6 contract.

The live console discovers support from the optional WebSocket JSON hello
field `goRuleMaxSlot`. It confirms the limit and a complete profile in the
current session before adding new higher slots. It retains every observed rule
when editing an existing expanded bank. Filter Lab uses all 16 slots offline.

## Alternatives considered

- Raising the shared limit alone also widens legacy readers and would expose
  expanded banks to schema 6 whole-list replacement.
- A browser CAPABILITIES request would compete with profile and preset
  operations for the same configuration response reservation.
- A new storage generation adds migration and rollback work to an unchanged
  record shape.

## Consequences and rollout

Stage the compatible console before the expanded node. Reload older open tabs
before operating on expanded profiles or presets. A third-party schema 7
writer that discards higher slots can delete them when it submits a complete
replacement with a fresh revision. Qualify rule-writing clients before use.

Once higher slots are saved, the prior binary can reject an expanded profile,
including one with a higher slot only in an applied baseline. An expanded
preset can also make the shared library unreadable to that binary across SSIDs.
Prefer a compatible binary, or stop writers and use a matched earlier binary,
profiles and shared libraries for rollback. Preserve current files before
restoring the earlier dataset. Restoring it loses later changes.

## Links

- [Boolean rules](../../telnet/README.md#filters)
- [YAML ownership](../cc-dialect.md#yaml-and-backups)
- [Console rollout](../../cloudflare/gocluster-pilot/PRODUCTION.md)
- Extends the current slot limit under [ADR-0317](ADR-0317-boolean-filter-replacement-mvp.md)
  and the header allowance under [ADR-0389](ADR-0389-go-telnet-rule-input-limit.md).
