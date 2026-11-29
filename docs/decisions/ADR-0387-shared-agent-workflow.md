# ADR-0387: Shared Agent Workflow

- Status: Accepted
- Date: 2026-11-29
- Decision Origin: Design

## Context

Claude Code can load AGENTS.md. Codex and Fable maintained separate approval,
review, decision-memory, and specialist instructions, allowing policy drift.
The owner selected the current Codex workflow as the shared policy.

## Decision

All repository agents follow AGENTS.md and its detailed workflow and skill
routes. Non-trivial mutation retains exact versioned Scope Ledger approval.
Claude project skill entries route to the canonical repo-managed methods.
Claude reviewer agents retain separate contexts and read-only tool grants;
Bash remains limited by instruction. Platform permissions, settings and
availability control actual use. The lead must report unavailable required
independence under the shared workflow.

The earlier Fable workflow instructions, scorecard and Plan Mode approval
contract are superseded. Historical documents remain for context and do not
govern current work. This supersedes the conflicting Fable-specific portions
of ADR-0206, ADR-0208, ADR-0210, ADR-0215, ADR-0217 and ADR-0226; other
historical decisions remain subject to their own subsequent refinements.

## Consequences

One policy and one set of specialist methods reduce duplicated authority.
Discovery wrappers and platform-specific reviewers need consistency checks.
Static checks cannot establish actual loading, compliance or independent
review. Claude's session settings and ancestor instruction files can affect
loading. There is no Go runtime change.

## Links

- Shared contract: AGENTS.md; docs/change-workflow.md
- Skill discovery: .agents/skills/README.md
- Validation: docs/runbooks/codex-workflow-checks.md
- Supersedes: ADR-0206, ADR-0208, ADR-0210, ADR-0215, ADR-0217, ADR-0226
