# ADR-0467: Check whitespace before updating main

- Status: Accepted
- Date: 2026-12-30
- Decision Origin: Troubleshooting chat

## Context

[TSR-0175](../troubleshooting/TSR-0175-main-whitespace.md) records two
pushes where hosted validation caught whitespace in new files.

## Decision

Extend the [shared hooks](ADR-0409-commit-titles.md). For each update to an
existing main branch, validate titles, check the exact two commits supplied
by Git for whitespace and verify the [maps](ADR-0413-code-map-completion.md)
before handing the original push to Git LFS. Reject the entire push if
verification fails. Use the advertised destination even for a force push.

Use an empty temporary bare repository with access to the local objects and
attributes from the outgoing tree. This keeps local diff settings, checkout
state and replacement refs out of the comparison. Enforce bounded time and
diagnostics. Keep branch creation, deletion and other refs unchanged.
Preserve the [hosted checks](ADR-0227-push-to-main-ci-validation-backstops.md).

## Alternatives considered

Checking the index misses explicit commit pushes. Checking only the last
commit misses earlier additions. Checking every intermediate commit would
prevent a local follow-up from repairing the range without rewriting history.

## Consequences

Existing installations need a [refresh](../runbooks/commit-titles.md#check-and-enable).
The check requires local evidence of the old tree and Git support for
`--attr-source`. It adds a local comparison to main updates. Other clones
and pushes that bypass hooks still depend on hosted validation.

## Links

- [Hook fixtures](../../scripts/test_commit_titles.py)
- [Local push and LFS fixtures](../../scripts/test_push_maps.py)

## Release impact

```yaml
id: main-whitespace-check
title: Check whitespace before updating main
audience: [internal]
summary: The shared Git hook checks the full change being pushed to an existing main branch.
reason: New files with extra spaces or blank lines reached GitHub twice.
operator_action: none
references: [ADR-0467, TSR-0175]
```
