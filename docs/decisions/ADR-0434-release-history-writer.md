# ADR-0434 - Dedicated release history writer

- Status: Accepted
- Date: 2026-12-19
- Decision Origin: Troubleshooting and owner approval of a dedicated App

## Context

The [permanent archive](ADR-0433-release-outcomes.md) needs a single
writer. GitHub rejected the built-in Actions identity for the branch
update exception. Release ownership checks require that same built-in
identity on published releases.

## Decision

Use a private GitHub App installed only on GoCluster. Only admitted
publication and retention jobs request a short-lived installation token
for archive pushes. Both jobs can repair an interrupted append. Require the
expected installation and App before either job can write. Keep the
original Actions token for release API requests and all ownership checks.

Restrict updates to the App. Separately forbid deletion and force pushes
without exceptions. Keep the scheduler's existing permissions.

## Alternatives considered

Sharing the scheduler App would give its key holder the ability to request
repository write access. An administrator exception would admit unrelated
writers. Neither preserves the intended separation.

## Consequences

### Benefits

The writer can append recovery records while the original release receipts,
daily limit and cleanup checks remain valid.

### Risks

Contents write permission covers the repository. Protect the App key and
all workflows on main that can request its environment. A revoked token
or changed rule can still interrupt an append after publication.

### Operational impact

Check the installation, environment, independent rules and actual actor
when rotating credentials. Suspend publication and cleanup on uncertainty.

## Links

- [Activation and recovery](../runbooks/release-history.md)
- [TSR-0163](../troubleshooting/TSR-0163-release-history-writer.md)
- [Archive tests](../../scripts/qualification/test_archive_history.py)
- [Release identity](ADR-0416-automatic-release.md)

## Release impact

```yaml
id: protected-release-history
title: Dedicated writer for release history
audience: [internal]
summary: Release automation uses a dedicated GitHub App to append upgrade reports to protected history.
reason: GitHub rejected the default automation identity for restricted branch updates.
operator_action: none
references: [ADR-0434, TSR-0163]
```
