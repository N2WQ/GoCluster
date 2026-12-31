# Release documentation for every coding agent

Account for every change, including Small work. Group commits by what a
reader can do differently. Aim for 30 seconds to understand the release
and two minutes to identify upgrade actions. Keep engineering changes brief.
Review private data, implementation, tests, settings, omitted defaults,
ordering, restart needs, risks and rollback. Automation cannot certify prose.

## Write once

Use the canonical [ADR](../templates/adr-template.md) for a durable decision,
otherwise a [TSR](../troubleshooting/TSR-TEMPLATE.md) for a verified fix.
An investigation under monitoring can describe what changed without claiming
a live resolution. Preserve the separate evidence sections and indexes.
Place exactly one block under `## Release impact` in the primary record.
Use `docs/release/entries/<id>.yaml` without a fence when neither applies.
Do not create a decision just for publication.

```yaml
id: flood-event-logging
title: Detailed flood diagnostics
audience: [configuration, server]
summary: Operators can log detailed flood activity.
reason: Counters alone cannot identify individual sources.
operator_action: optional
recommendation: Restrict access to logs containing addresses and callsigns.
impact: Logging uses extra disk space.
configuration:
  - file: app.yaml
    setting: logging.flood_events
    change: added
    shipped: enabled
    omitted: disabled
    activation: restart
references: [TSR-0160]
```

Use plain public prose. The first six fields are required. Choose one or
more audiences from server, console, website, configuration and internal.
Include server for any material node effect even in a web change. Use none,
optional, recommended or required for action and supply a recommendation for
an action. Include every relevant ADR and TSR by ID. Use the configuration
list for public YAML or code-only changes to settings. Describe every changed
key or coherent subtree, including omitted behavior. Use @text for text-only
edits and @file for empty file changes. Quote values resembling booleans or
numbers. Avoid private examples. Never announce planned work as delivered.

## Associate work

Introducing a block or entry associates its commit automatically. For
subsequent commits use one final Git trailer per outcome, for example
`Release-Impact: flood-event-logging`. Keep the normal title. Reuse the same
ID for tests and refinements to an unreleased feature. Freeze shipped blocks.
A later increment uses a fresh ID referencing the earlier decision. Use
`supersedes: [old-id]` for a replaced outcome and verify the final behavior.
Keep a reverted outcome accounted for even when its effect disappears.

For ordinary website wording edits use `Release-Impact: site-copy`. This
covers HTML, Markdown and sitemap.xml under `cloudflare/gocluster-site/`
and the public summary at `cloudflare/gocluster-site/site/llms.txt`.
Other text files such as `robots.txt` need a website outcome.

For tests use `Release-Impact: tests` and for agent instructions use
`Release-Impact: agent-docs`. These are explicit classifications with
shared descriptions. Check the diff before using them. Mixed changes need
additional coverage. Keep the normal commit title.

Run `python -B scripts/release_notes.py check --worktree` from the root.
Use `--impact ID` for each intended trailer on pending changes. After
committing, check the actual DAG with `python -B scripts/release_notes.py check`.
Repair an omission without rewriting history by adding a JSON array of
IDs to `docs/release/mappings/<full-commit-sha>.json` in a follow-up.
The array replaces all trailers for that commit, including misspelled IDs.
Preserve audiences, references and required actions when consolidating.
An exact Git revert of an unreleased commit cancels the pair. Review partial
reverts as new changes. CI resolves the published tag. Local checks use a
reachable release tag, so supply `--base <full-sha>` if tags are stale.
Never reassign a released commit. The scheduled gate checks the exact
release interval again. A green local check cannot prove operational impact.

## Before updating main

The [shared hook](commit-titles.md#main-release-coverage) checks the full
unreleased history of the commit you push. The same offline rule as
`python -B scripts/release_notes.py check` selects the newest eligible
local release tag reachable from that commit, falling back to the
repository's release adoption boundary if no tag qualifies. The hook
does not fetch. CI uses the latest published GitHub release.

If the check reports a missing entry, inspect the named commit with
`git show --stat <commit>`. For an unreleased commit, add a suitable
entry and a mapping as described above. A new entry alone covers only
the change that introduces it. Commit the correction before pushing.
See [TSR-0178](../troubleshooting/TSR-0178-missing-release-entry.md).

If the local and hosted checks disagree, verify the release tag and its
target on GitHub. Fetch a missing tag with
`git fetch origin tag <published-tag>`. Investigate conflicting tags
before changing any refs. From the intended checkout, compare with
`python -B scripts/release_notes.py check --published-tag <published-tag>`.
If the hook reports a tool or policy failure, follow the
[installation procedure](commit-titles.md#check-and-enable).

## Reader checks

Read the opening without looking at commits. Can a user identify the
feature, problem and separate deployment status? Can an operator tell
whether a private setting must change, what omission does and when to restart?
Check linked records against the release commit and avoid duplicate entries.
Keep required actions visible even when the same outcome also affects the UI.
