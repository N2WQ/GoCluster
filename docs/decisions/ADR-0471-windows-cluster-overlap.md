# ADR-0471: Optional overlap for full Windows tests

- Status: Accepted
- Date: 2027-01-01
- Decision Origin: Design

## Context

The cluster package spends much of its time waiting on real sessions,
scheduler events and subprocesses. Its tests can run while the same checkout
builds and executes another package. The existing serial path remains the
reference when contention or interference is suspected.

## Decision

Partially supersede [ADR-0265](ADR-0265-stable-windows-test-executables.md)
only for explicit full Windows root runs with `-OverlapCluster`. The default
stays serial. Allow `-Race`. Reject narrower selections, campaigns, preparation,
custom timeouts, alternate modules and custom build flags. Keep exactly one
runner lock and one build per package. Keep build-only checks.

Start the supervised cluster package first. The worker hands off only after
closing inheritable launch handles and resuming a verified private-job member.
The foreground processes the remaining packages serially. Stop scheduling
on observed failure, including a worker failure during a foreground build.
Let an active foreground test finish. A foreground error requests worker
cancellation. Join and retire the worker before releasing the checkout lock.
Preserve both errors and refuse reuse after unconfirmed job retirement.

Keep [ADR-0421](ADR-0421-windows-cluster-test-progress.md) deadlines and
case checks. Emit cluster output together after retirement so each identity
remains attributable to its package. Neither command transport shares this run.

## Alternatives considered

Removing real network sessions would lose delivery evidence. Independent
runner processes would compete for the same saved binaries. Running every
package concurrently would increase load and interference beyond this trial.

## Consequences

A full run can make progress on two packages at once. Contention can also
expose timing assumptions. For diagnosis, repeat serially on the same source
and retain the failing run. Check the complete package and case inventory,
including reasons for skips. Use the existing recovery procedure after owner
loss. No deployment, service configuration or firewall change is required.

## Links

- [Run and recover](../../scripts/README.md#windows-cluster-package-deadlines)
- [Test ownership](../runbooks/testing-architecture.md)
- [Worker](../../scripts/ClusterJob.cs) and [controls](../../scripts/test-cluster-progress.ps1)

## Release impact

```yaml
id: windows-cluster-overlap
title: Optional faster full Windows tests
audience: [internal]
summary: Developers can run the cluster tests alongside the remaining packages with the OverlapCluster switch.
reason: Waiting for each package in turn extends full validation.
operator_action: none
references: [ADR-0471, ADR-0265, ADR-0421]
```
