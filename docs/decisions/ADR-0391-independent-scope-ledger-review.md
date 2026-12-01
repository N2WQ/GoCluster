# ADR-0391: Independent Scope Ledger Review

- Status: Accepted
- Date: 2026-12-01
- Decision Origin: Workflow review, Approved v1

## Context

The shared workflow required an adversarial challenge for initial and
materially revised Non-trivial Scope Ledgers. It allowed the lead to challenge
its own scope under risk-based routing. The owner repeatedly found issues
when requesting independent review and chose to require it for every ledger.

## Decision

A separate, read-only reviewer independently challenges the current
Non-trivial Scope Ledger before its first approval request and again after
each material revision. The lead verifies and dispositions the findings.
Approval requires the exact versioned token after publication of the reviewed
ledger. When independent review is incomplete, failed, or unavailable, the
approval request waits.

AGENTS.md owns the approval gate. The Scope Challenge Method in
docs/change-workflow.md owns its execution and the unavailable-review path.
The review uses the existing reviewer routes, with depth proportional to the
ledger's risk. Specialists and post-implementation verification follow their
own triggers. Previously approved work proceeds within its authorized scope.

## Alternatives considered

1. Keep risk-triggered independent challenge. This leaves routine ledgers
   eligible for lead-only review.
2. Require independence only when the host offers a reviewer. Availability
   would determine whether a ledger could be approved after lead-only review.

## Consequences

Every ledger receives scrutiny from a reviewer outside the lead's reasoning
context. Ledgers that previously received lead-only challenge incur the cost
of a separate reviewer. A host without a qualifying reviewer may delay
approval. The checker can detect contradictions in the written policy. Live
probes provide evidence for the sessions observed.

## Links

- [ADR-0392](ADR-0392-independent-review-before-final-validation.md) specifies
  the challenge of planned evidence and the timing of implementation review.
- Shared contract: [AGENTS.md](../../AGENTS.md) and the
  [Scope Challenge Method](../change-workflow.md#scope-challenge-method).
- Shared executor policy: [ADR-0387](ADR-0387-shared-agent-workflow.md).
- Supersedes the Scope Ledger independence provisions of
  [ADR-0223](ADR-0223-bounded-specialist-context-and-independent-evidence.md),
  [ADR-0331](ADR-0331-repeat-material-scope-challenges.md),
  [ADR-0335](ADR-0335-complete-proportionate-codex-delivery.md), and
  [ADR-0336](ADR-0336-codex-method-ownership-and-retained-bounds.md).
