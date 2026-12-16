# ADR-0422 - Isolate the external scheduler rehearsal

- Status: Accepted
- Date: 2026-12-16
- Decision Origin: Design

## Context

GitHub schedule delivery is uncertain. The owner selected Cloudflare as primary
scheduler, GitHub as backup and a repository-specific GitHub App. GitHub retains
all release authority.

## Decision

First test an isolated cron Worker and a dedicated permissionless dispatch
workflow. Correlate each accepted request with a verified job and UTC slot.
Leave [ADR-0420](ADR-0420-release-schedule-recovery.md) unchanged. Production
integration needs a separate review covering shared serialization and daily
admission, duplicate deliveries, stale events and unauthorized calls.

## Alternatives considered

Dispatching directly to release would change its trusted event types and history
before the new identity has been verified. A personal token ties automation
to personal access.

## Consequences

### Benefits

Proof runs have separate history and cannot publish through this workflow.
Rollback does not change the existing release schedule.

### Risks

Actions write permission extends to other workflows. Protect the App key and
Worker deployment authority. Duplicate proof runs are possible. Only hosted
evidence can establish actual delivery and GitHub identity.

## Links

- [ADR-0424](ADR-0424-dual-release-scheduling.md) extends this decision to production scheduling.

- [Rehearsal and rollback](../../cloudflare/gocluster-scheduler/README.md)
- [GitHub workflow dispatch](https://docs.github.com/en/rest/actions/workflows#create-a-workflow-dispatch-event)
