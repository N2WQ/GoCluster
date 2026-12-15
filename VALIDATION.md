# Agent Closeout Compliance

## Code Maps

Every Small and Non-trivial change requires successful code map regeneration
and freshness verification on the final authorized state. Follow the
[runbook](docs/dev-runbook.md#code-map-completion) and review the resulting
diff. Repeat both steps after later changes to map inputs. A skipped or
failed step blocks completion. Read-only work does not regenerate maps.

The remaining sections apply only to Non-trivial changes and evaluate
outcomes independently of response formatting.

## Pass Conditions

A Non-trivial change passes only when current evidence establishes that:

- the ledger met the independent review requirements applicable when it was
  presented for approval, exact approval preceded mutation, and the final work
  stayed within the approved scope;
- material discovery, compatibility, resource, and operational risks were
  resolved or reported;
- the smallest correct change was implemented without speculative additions;
- the final diff was reviewed against current source and approved scope;
- verified changes have a checked, copyable [commit title](docs/runbooks/commit-titles.md);
- when independent implementation review applied, the review covered the
  relevant diff and test inputs, and material findings were resolved before
  the selected final lane started. Report any explicit owner acceptance of
  limited evidence under the implementation review exception;
- validation was selected from the touched surface and actual risk, with
  affected checks rerun after review fixes;
- material claims match observed commands, measurements, runtime evidence, or
  inspected source;
- affected documentation and durable decision records are current; and
- each approved item maps compactly to implementation and validation.

Any unresolved material condition fails closeout. Report the failure, gap,
waiver, or residual risk directly; do not convert missing evidence into a pass.

First completed delivery requires the approved behavior and necessary evidence,
including applicable performance and resource proofs. Distinguish implemented
behavior, executed checks, and unmet obligations. Passing tools do not override
a known completeness gap. Use the meaningful-unit source review and evidence-
based failure diagnosis in `docs/change-workflow.md`; do not weaken required
validation to reduce apparent time or token cost.

## Risk-triggered Evidence

Use race checks for concurrency or shared-state changes, fuzzing for parser or
protocol changes, and benchmarks plus profiles for performance claims. These
are triggered by the engineering surface, not by task size or reporting
category.

High-risk work requires a fresh final verification pass, which may be
lead-owned. A fresh lead pass is not independent review. When required evidence
depends on a separate non-steered context, lead-owned review is not an
equivalent substitute. Independent findings remain evidence and never replace
lead ownership.

## Reporting

State the overall validation result and material gaps or waivers in plain
language. Report substantive command results once. No numeric score, exact
block, audit taxonomy, fixed heading, or visible list of irrelevant categories
is required.

Static workflow checkers cannot prove conversational approval, correct risk
classification, adequate discovery, sufficient validation, genuine reviewer
independence, or engineering quality.

Keep review identity and independence explicit where review is reported, with
material findings and outcomes. Post-implementation reviewer selection follows
the risk and evidence rules above. Existing push-to-main CI and nightly race
checks remain configured. Local validation does not claim a hosted CI pass
without observed evidence.
