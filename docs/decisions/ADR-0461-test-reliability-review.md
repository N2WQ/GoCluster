# ADR-0461: Review tests for false failures and missed defects

- Status: Accepted
- Date: 2026-12-28
- Decision Origin: Troubleshooting chat

## Context

A license test failed when only eight of 400 short deadlines expired.
A caller could also time out before starting a query and still count toward
the required ten. The same assertion could reject a healthy build and give
credit for work the test never exercised.

## Decision

Review how correct code could fail and how a defect could pass. Keep the
rule in the [testing standard](../code-quality.md#proportionate-permanent-testing)
and use existing review stages. Apply it to new and materially changed tests,
including Small changes. For timing and resource repairs, distinguish valid
variation from a deliberate defect and verify cleanup on both paths.

## Alternatives considered

1. Retrying a failed run can obscure the original failure.
2. A blanket ban on time and allocation measurements would lose evidence
   for real latency and resource limits.
3. A new review stage would repeat work already assigned to reviewers.

## Consequences

### Benefits

A reviewer can ask what proved that a lookup started, what unrelated work
entered a measurement and why a broken implementation would fail.

### Risks

Controls cost time and can distort the behavior being measured. Keep probes
temporary where possible. Static checks can enforce the written questions
and review routes. They cannot establish the quality of a review. Evaluate
future incidents against the actual failure and test evidence.

### Operational impact

Approval authority, runtime behavior, performance limits, CI scheduling and
required execution lanes stay unchanged.

## Links

- Refines [ADR-0392](ADR-0392-independent-review-before-final-validation.md)
  under [ADR-0316](ADR-0316-proportionate-permanent-testing.md).
- [Scope review](../change-workflow.md#scope-challenge-method),
  [final review](../review-checklist.md#final-diff-review) and
  [checker fixtures](../../scripts/test-workflow-contract.ps1).
- [TSR-0135](../troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md)
  and the [test timing inventory](../runbooks/test-timing-inventory.md).

## Release impact

```yaml
id: test-reliability-review
title: More reliable timing and cancellation tests
audience: [internal]
summary: Tests check database cleanup, license limits, flood suppression and retry shutdown at controlled points.
reason: Machine speed and scheduling could hide a defect or fail a correct build. Reviewers now check both possibilities.
operator_action: none
references: [ADR-0461, ADR-0392, TSR-0135]
```
