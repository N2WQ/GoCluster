# ADR-0433 — Outcome-based release documentation

- Status: Accepted
- Date: 2026-12-18
- Decision Origin: Owner approval of Scope Ledger v4

## Context

A source comparison and public YAML diff miss changes to omitted defaults,
code-only fixes and operator actions. Scheduled packages expire. Console and
site deployment are independent of the server build.

## Decision

Amend [automatic reports](ADR-0366-automatic-release-report.md) and
[publication](ADR-0416-automatic-release.md). All agents author one public
explanation per outcome. Generate both reports from the admitted source.
Use the qualified changelog as the GitHub body. Preserve both documents and
configuration evidence on a separate protected history branch before cleanup.
Keep existing automatic scheduling, package ownership and the five assets.

## Alternatives considered

Commit titles describe intermediate work. Release-time AI would introduce
external availability and nondeterminism. Writing generated history on main
would itself create a new release candidate.

## Consequences

### Benefits

Operators get targeted actions. Users can follow outcomes across products.

### Risks

A missing explanation or unavailable archive can delay publication. Validation
checks structure and coverage. Agents still verify meaning and public safety.

### Operational impact

Protect and seed history before activating the workflow. Never silently rebuild
it after loss. Existing packages retain their original content.

## Links

- [Authoring and review](../runbooks/release-impact.md)
- [History operations](../runbooks/release-history.md)

## Release impact

```yaml
id: release-reports
title: Separate release news and upgrade instructions
audience: [server, internal]
summary: Each server download includes a complete changelog and a shorter upgrade guide.
reason: Operators need to identify required changes quickly when upgrading a node.
operator_action: none
recommendation: Read UPGRADE.md before replacing your installation.
```
