# Working With Codex In gocluster

You decide what GoCluster should do and which tradeoffs are acceptable.
Codex checks the evidence, recommends a path in plain language and takes
responsibility for engineering and verification within the agreed scope.
[AGENTS.md](../AGENTS.md) governs all repository agents, including Claude Code.

## Read-only Requests

Ask for an explanation, audit or diagnosis without authorizing changes.
If you later ask for a fix, Codex first classifies that change.

## Small Changes

A localized, low-risk correction can proceed directly. Even a one-line
change to a runtime default requires a ledger. See the
[change boundaries](../AGENTS.md#work-routes).

## Non-trivial Approval

Codex checks feasibility, separates decisions you need to make from
engineering details and explains the benefit, tradeoffs, risks and tests.
An independent reviewer challenges the initial ledger and every material
revision, including what the tests might miss. If that review is unavailable,
the approval request waits.

After receiving the reviewed ledger, reply with its exact versioned token.
For example, use `Approved v2` for version 2. Routine checkpoints within the
approved scope need no new reply. Material changes to scope, risk or
validation require a [revised ledger](../AGENTS.md#non-trivial-authority).

## Specialists And Independent Review

Codex uses [specialists](../.agents/skills/README.md) when the work calls
for them. It can delegate bounded investigations where the platform allows
it. Codex verifies the findings and remains responsible for the result.
A second pass by the same agent does not count as independent review.
See [risk routing](change-workflow.md#risk-routing) and
[subagent boundaries](change-workflow.md#subagents-when-used).

## Validation And Closeout

Codex checks each slice before starting work that depends on it. When
independent implementation review applies, a reviewer examines the code
and tests before final validation. The [Standard Go pilot](change-workflow.md#standard-go-pilot)
covers up to three changes you explicitly enroll in their own ledgers.

The [runbook](dev-runbook.md) selects checks by what changed. Codex
investigates failures even when a retry succeeds. Expect a short account
of what changed, what passed, what remains uncertain and any durable
decisions. See the [review sequence](change-workflow.md#review-and-validation).

You can continue pushing directly to main. Local validation, push checks
and the scheduled race run serve different purposes. [ADR-0335](decisions/ADR-0335-complete-proportionate-codex-delivery.md)
records the workflow and its deferred proposals.
