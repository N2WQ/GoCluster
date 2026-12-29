# ADR-0392: Independent Review Before Final Validation

- Status: Accepted
- Date: 2026-12-01
- Decision Origin: Workflow review, Approved v2

## Context

The owner reported that independent reviewers found incorrect semantics and
code defects after substantial work on tests and harnesses. Tests can share an
incorrect expectation with the implementation or exercise a path that bypasses
the defect. A complete suite can pass in either case.

## Decision

Use the existing independent Scope Ledger review to challenge what the
planned evidence can distinguish. Review the relevant execution path, a
plausible wrong outcome, and the source of the expected result. Use existing
focused tests when they cover the failure, and retain triggered specialist
methods for deeper work.

When independent implementation review applies, review the coherent code and
test diff after targeted checks. Complete the review and resolve material
findings before the first command of the selected final lane. Identify the
reviewed code and material test inputs. Recheck affected findings when they
change. The lead verifies the actual final results and applies the existing
validation rerun and specialist rules. The existing explicit owner exception
for unavailable implementation review remains separate from the Scope Ledger
approval prerequisite.

Pilot the focused method on up to three owner-selected Standard Non-trivial
production Go changes that affect behavior, compatibility, or failure handling.
Enroll each through its own approved ledger. Use existing closeouts to report
findings, exceptions, final-lane starts and rerun reasons, elapsed time, and
available reviewer token usage. Return observations to the owner at the limit.

## Alternatives considered

1. Keep independent review after the full lane. Review findings can require
   another full run and give late feedback about missing proof.
2. Require an additional independent review on every production change.
   The costs and benefits of that broader trigger have yet to be established.

## Consequences

Independent review can find defects before expensive validation. An enrolled
change pays for the additional review, and a missing reviewer can delay its
final lane. Track observed costs and compare only like evidence. Static
fixtures can catch rule and routing drift. A live probe can show how the
workflow behaved in that session.

## Operational impact

The change governs repository-agent review and validation sequencing. The
existing final-lane commands and runtime contracts continue to apply.

## Links

- [Scope Challenge Method](../change-workflow.md#scope-challenge-method)
  and [Review And Validation](../change-workflow.md#review-and-validation).
- [Independent Code And Test Review](../review-checklist.md#independent-code-and-test-review).
- Refines the evidence challenge in [ADR-0391](ADR-0391-independent-scope-ledger-review.md)
  and the review sequence in [ADR-0335](ADR-0335-complete-proportionate-codex-delivery.md).
- [ADR-0461](ADR-0461-test-reliability-review.md) extends the evidence
  challenge to false failures in correct implementations.
- Applies [ADR-0316](ADR-0316-proportionate-permanent-testing.md) to regression evidence.
