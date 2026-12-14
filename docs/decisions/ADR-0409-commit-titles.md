# ADR-0409: Forward-only commit title enforcement

- Status: Accepted
- Date: 2026-12-13
- Decision Origin: Design

## Context

Human and automated commits drifted from the repository's conventional
subjects. Local tracking refs cover only a subset of remote branches.
Historical work must remain usable when merged after adoption.

## Decision

Apply the [title rule](../runbooks/commit-titles.md) to new history.
Agents propose a checked title after verification. A shared Python checker
runs in opt-in clone-wide hooks and main/manual CI. Store installed copies
outside worktrees so checking out older history cannot disable the rule.
Preserve the stock LFS handoff after the push checks succeed.

At adoption, compare stable before/after listings of all 12 origin heads,
55 origin tags, local heads and tags, and 35 registered worktree HEADs,
including detached checkouts. At local `7bc2eaab` and remote `97a9cbe3`
their union reached 1,303 unique commits. Freeze those exact IDs. Stashes
and unreachable objects are excluded. The checker pins the normalized file
checksum. Updates to the checker never advance the boundary.

For 1,059 eligible historical titles, bind the source ID, first line and
exact raw tree transition with SHA-256. Other rows carry a dash.
Hash the full lowercase ASCII ID, NUL, title bytes, NUL and Git's raw
recursive NUL-delimited diff with full object IDs and rename detection off.
This lets a clean clone verify the same evidence without the original
branch or publication of local paths and titles.

## Alternatives considered

Dates can be backdated. Remote-tracking tips miss branches and disappear
when branches are deleted. CI alone discovers problems after publication.
A hook relative to each worktree would fail on branches lacking the script.

## Consequences

The snapshot adds one fixed file. Exact evidence deliberately rejects
uncertain cherry-picks. Use a conventional title in those cases.
Pushes traverse reachable history and examine messages for post-adoption
commits. Hooks are bypassable and require explicit refresh in each clone.
No branch protection or existing commit changes are implied.

## Links

- [Push verification](ADR-0227-push-to-main-ci-validation-backstops.md)
- [Git behavior fixtures](../../scripts/test_commit_titles.py)
- [Workflow checks](../runbooks/codex-workflow-checks.md)
