# Permanent release history

## Writer and branch checks

The [release workflow](../../.github/workflows/release.yml) uses GitHub
Actions for release API operations. Only Git pushes to the archive use
the private GoCluster Release History App. Publication and retention both
need that writer to reconcile a missing final entry.

- Confirm App ID `6301120`, installation `194929888`, and exactly one
  selected repository, `N2WQ/GoCluster`. Grant Contents read/write and
  Metadata read only. Keep webhooks inactive and the scheduler separate.
- Restrict the `release-history-writer` environment to the branch `main`.
  Keep `HISTORY_APP_CLIENT_ID` as an environment variable and
  `HISTORY_APP_PRIVATE_KEY` as an environment secret. Never log the key or
  installation token. Review changes to any workflow on main. Environment
  restrictions alone cannot distinguish jobs using the same branch.
- On the exact history ref, require a rule restricting updates with only
  the App exempted. A separate rule must prohibit deletion and force pushes
  for everyone. Inspect both rules and the push actor in GitHub's rules
  history. The Git commit author identifies the document generator.
- To rotate a key, pause Automatic release, drain all pending runs, update
  the environment secret and verify a protected fast-forward on an isolated
  branch with equivalent rules before revoking the old key. Reinstallation
  requires a reviewed change to the pinned installation ID and tests.

See [ADR-0434](../decisions/ADR-0434-release-history-writer.md) and
[TSR-0163](../troubleshooting/TSR-0163-release-history-writer.md).

## Before activation

The automatic publisher never creates or resets the `release-history` branch.
Arrange a separately authorized activation before enabling this version of
the release workflow. Hold publication and retention during cutover. Check
that no older job is still running. Verify both the scheduler admission rules
and the automation token's ability to append to a protected branch.

1. Compare the [reviewed seed](../release/seed/index.json) with the actual
   GitHub publication inventory, in UTC publication order. Confirm the release
   IDs, times, both tags, full source commits, ancestry and per-release reports.
   If Latest advanced, include the newly published prefix in the reviewed
   seed before activating. Reconcile coverage against the actual Latest so
   the next report describes only the unreleased suffix. Stop on any gap.
2. In a clean checkout, run `python -B scripts/qualification/archive_store.py`
   to calculate the root. Supply an unused local bundle path as its sole
   argument to export the seed for inspection. Run `git bundle verify <file>`
   and `git bundle list-heads <file>`. Verify the single orphan head matches
   the reviewed root. The bundle contains only the public history branch.
3. With separate authorization, initialize the branch once from that exact
   bundle. Restrict updates to the publisher, prohibit deletion and force
   pushes, and verify that the branch is protected and readable by Actions.
   Check that the sole writer can make a normal fast-forward push using
   the job's ephemeral token. GitHub's protected flag alone cannot establish
   the configured actors or permissions. Do not grant general bypass rights.
4. Keep the seed immutable after activation. Check the first eligible
   publication and its archived documents before allowing routine operation.
   The first predecessor is the seed itself. Local previews and read-only
   branch rehearsals cannot activate the archive.

## How to verify a release

The root README links to UTC months. Each month lists the changelog, upgrade
guide and configuration comparison for each release. The adjacent
`identity.json` records both source commits, tags, publication time and
release ID. For post-activation entries it also records the Windows AMD64
ZIP digest. Follow the root's `latest.json` to the newest entry.

The workflow checks the immutable GitHub asset receipt, then reads only
the three bounded documents from the verified ZIP. The changelog identifies
the previous archive commit. The new Git tree and commit are deterministic
from that parent, document bytes, release identity and UTC publication time.
The current branch must match that exact result or its immediate predecessor.
GitHub's editable release description is never recovery evidence.

## Interrupted publication

- If publication succeeded but the append failed, leave the release, tag and
  branch untouched. On the next eligible day even an unchanged run reconciles
  the missing entry before considering cleanup. A changed run predicts the
  same repair before packaging and verifies the actual parent before writing
  the next draft and again before publishing. A closed day cannot repair.
- For an uncertain push, compare the logged old, predicted and observed IDs
  with the protected remote tip. Do not retry a write manually. A completed
  append is recognized by its exact hash on the next check.
- If a release is missing from the archive, its branch disappeared, an
  immutable package is unavailable, or history diverges, suspend scheduling
  and retention. Preserve the current refs, release IDs and job logs. Check
  protection, token access, the seed and the immutable asset evidence. Recover
  the exact trusted history from backup under separate authority. Never
  bootstrap a second time or reset to a partial history.
- If cleanup stops between release and tag deletion, preserve the logged
  release ID, tag and commit. An orphan tag requires manual investigation.
  No automatic retry may infer ownership from its name.
- For rollback, keep the archive intact and suspend automated cleanup.
  Do not restore a publisher that can prune releases without checking their
  permanent records. Follow the [release runbook](../../scripts/README.md#automatic-release)
  for unresolved drafts and interrupted releases.
