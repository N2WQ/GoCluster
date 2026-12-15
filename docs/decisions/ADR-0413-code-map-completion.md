# ADR-0413: Code map completion and main publication

- Status: Accepted
- Date: 2026-12-14
- Decision Origin: Troubleshooting chat

## Context

[TSR-0157](../troubleshooting/TSR-0157-stale-published-code-maps.md) records
two stale published maps. A check of working files cannot detect a generated
file omitted from a selective commit.

## Decision

Every authorized change includes the generated Markdown required by the
[validation rule](../../VALIDATION.md#code-maps). Apply the same rule to
Small changes without adding a separate Scope Ledger item. Preserve unrelated
work and use the [runbook](../dev-runbook.md#code-map-completion) for ordering.

Extend the [shared hooks](ADR-0409-commit-titles.md) to check each outgoing
main tip before LFS. Only the destination branch matters. Verify raw Git
objects in a temporary directory using the trusted installed generator.
Require its source to match the committed generator, allowing CRLF conversion.
Reject unverifiable inputs. Preserve [platform-independent inventory](ADR-0229-full-build-tagged-code-map-coverage.md)
and the existing release and CI checks.

## Alternatives considered

Repeating the procedure in each ledger misses Small changes. Inspecting the
index or HEAD misses explicit refspecs. Checking all historical commits would
prevent a follow-up correction from repairing a stale ancestor. Checking tags
would also affect historical releases without maps.

## Consequences

Local main pushes incur temporary disk use and a Go check. Installed copies
require [refresh](../runbooks/commit-titles.md#main-code-map-check) after
generator or checker changes. The current generator consists of one Go source
file. Extending that layout, the manifest format or supported snapshot limits
requires reviewing the checker too. Hooks are clone-local and bypassable.
Hosted CI continues to check the published tip.

## Links

- [Actual push fixtures](../../scripts/test_push_maps.py)
- [Installation and recovery fixtures](../../scripts/test_hook_refresh.py)
