# Working With Codex In gocluster

The goal is complete, correct, high-performance code at the first completed
delivery. Development can include fixes and reruns; no instruction guarantees
zero defects or token savings. Codex should explain the outcome, recommendation,
included work, meaningful tradeoff and verification in plain language. The full
engineering scope remains reviewable and cannot hide extra executable work.

You decide desired behavior and acceptable consequences. Codex owns the
architecture, implementation details, completeness, performance engineering
and failure diagnosis within approved scope. It should use earlier decisions
before asking questions and explain alternatives with concrete examples.

`AGENTS.md` is the shared execution contract for repository agents, including
Claude Code. See .agents/skills/README.md for specialist discovery and
platform limitations.

## Read-only Requests

Explanation, review, audit, diagnosis, prioritization, and recommendations can
proceed without a change Scope Ledger. Codex still inspects current relevant
evidence and labels unknowns. If you later request edits, Codex enters the Small
or Non-trivial change route first.

## Small Changes

Small work is localized and low blast radius, with no protocol, compatibility,
concurrency, lifecycle, queue, shutdown, shared-interface, or material
user-visible behavior change. Runtime config/schema/default/sentinel semantics,
parsers, authentication/admission, persisted state, scientific models, hot
paths, shared contracts, material operator behavior, and durable decisions are
Non-trivial. Uncertain work is Non-trivial.

## Non-trivial Approval

Codex inspects the affected state and prepares a bounded Scope Ledger. A
separate read-only reviewer challenges the draft for missing work,
dependencies, failure cases, and weak validation. Codex resolves the findings
or asks you to explicitly accept any remaining material risk. It obtains
another independent review after each material revision. When review is
unavailable, Codex can continue read-only planning and the approval request
waits.

For material behavior and risks, the reviewer checks which wrong outcomes the
planned evidence would reject and how the expected result was established.

After Codex presents the reviewed `Proposed Scope Ledger vN`, you authorize
the agreed work by replying with the exact matching token:

```text
Approved vN
```

Only agreed scope is executable. New required work stops for a revised ledger
and exact reapproval.

Decompose work when real rollback, ownership, uncertainty, or validation
boundaries exist. A bounded coherent change may remain one slice. Broad
refactor-shaped scope is not approval-ready; no fixed slice-field schema is
required.

## Specialists And Independent Review

Codex loads additional specialists and uses parallel discovery when the work
has concrete risks or material questions that call for those methods.

The repository owner provides standing authorization for subagent use when the
active platform permits it. Each reviewer remains within the assigned scope.

Examples include unresolved semantics, scientific/model authority, a genuine
design fork, unclear test falsifiability, uncertain blast radius, substantial
Go implementation, lifecycle, leaks, retained state, config, or hot paths.

Localized specialist work may remain lead-owned. When context partitioning
materially improves a triggered investigation, Codex uses a bounded subagent
when supported. Outside the Scope Ledger review, a separate non-steered
context is required when evidence credibility depends on independence. A fresh
lead pass does not provide that evidence. Pre-approval agents remain
read-only, post-approval workers need approved disjoint scope and stop
conditions, and Codex retains final ownership.
High-risk closeout still receives a fresh verification pass, which may be
lead-owned.

## Validation And Closeout

When independent implementation review applies, the reviewer checks the code
and tests after targeted checks. Codex resolves material findings before
starting the complete final lane and verifies its results afterward. The
[Standard Go pilot](change-workflow.md#standard-go-pilot) allows up to three
owner-selected changes to use this route through their own approved ledgers.

Before a broad implementation, Codex checks critical feasibility and compares
credible alternatives, including reuse. A smaller patch is not preferred when
it would sacrifice correctness or performance. Each meaningful unit receives
source review and appropriate checks before dependent work. Failures require
diagnosis; a successful retry alone does not make a failure harmless.

When work keeps expanding without useful progress, Codex should explain the
failed assumption and smallest sound path forward. Routine checkpoints do not
need another approval; material changes to scope, risk or validation still do.
No arbitrary reasoning or test budget replaces required evidence.

Approval rigor follows change risk; validation follows the touched surface.
Markdown-only workflow changes do not require Go tests. Codex runs targeted
checks while working and one final selected lane, then reruns only evidence
invalidated by review fixes.

Closeout reports the outcome, material findings or gaps, substantive validation
results, compact approved-item traceability, and durable decision references
when applicable. It does not require numeric scores, fixed marker order,
process score rows, repeated agent envelopes, or visible irrelevant categories.

For commands, use `docs/dev-runbook.md`. For engineering rules, use only the
applicable sections of `docs/code-quality.md`.

Your existing GitHub CI runs under its current push-to-main triggers and path
filters; nightly race checks remain scheduled. You can continue pushing
directly to main. Codex still runs the appropriate local checks before a push.
The deferred tooling proposals and their reasons are retained in
[ADR-0335](decisions/ADR-0335-complete-proportionate-codex-delivery.md); they are
not authorized future work.
