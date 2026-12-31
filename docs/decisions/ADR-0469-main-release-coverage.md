# ADR-0469: Check release coverage before updating main

- Status: Accepted
- Date: 2026-12-31
- Decision Origin: Troubleshooting chat

## Context

[TSR-0178](../troubleshooting/TSR-0178-missing-release-entry.md) records an
unclassified cleanup that passed the previous local checks. Under
[ADR-0433](ADR-0433-release-outcomes.md) any unexplained commit since the
last release can block the next one.

## Decision

Extend the [shared hook](ADR-0409-commit-titles.md) for updates to an
existing main branch on any remote. After titles, [whitespace](ADR-0467-main-whitespace.md)
and [maps](ADR-0413-code-map-completion.md), verify the entire unreleased
history of the exact outgoing tip before Git LFS. Reject the whole push
if coverage fails or cannot be verified. Preserve branch creation,
deletion and other refs.

Use the [local release rule](../runbooks/release-impact.md#before-updating-main)
with committed Git objects, installed checker and parser sources, and
offline Go dependencies. Supervise the worker and its child processes
with a deadline. Keep CI's published release comparison independent.

## Alternatives considered

A trailer requirement alone would reject implicit entries and miss
incorrect labels. Checking only new commits would miss an existing
omission. Calling GitHub during every push would add an API dependency.

## Consequences

The check catches omissions before publication and permits a later
correction without changing history. It adds local work and needs
current tags, a populated Go module cache and a
[refreshed installation](../runbooks/commit-titles.md#main-release-coverage).
Stale tags can produce a different result from CI. Other clones and
pushes that bypass hooks remain subject to hosted checks.

## Links

- [Release coverage](../../scripts/release_coverage.py)
- [Local pushes](../../scripts/test_push_maps.py)
- [Upgrade and recovery](../../scripts/test_hook_refresh.py)

## Release impact

```yaml
id: main-release-coverage
title: Check release notes before pushing to main
audience: [internal]
summary: The shared Git hook checks that every unreleased change has a release note before updating main.
reason: A single missing entry can hold up later releases.
operator_action: none
references: [ADR-0469, TSR-0178]
```
