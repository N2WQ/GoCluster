# ADR-0416 - Scheduled four-platform releases and retention

- Status: Accepted
- Date: 2026-12-15
- Decision Origin: Design

## Context

Operators need a single upgrade path and a complete set of tested downloads.
Manual publication from a Windows workstation cannot establish native Linux
and Arm startup or keep the hosted build and published bytes together.

## Decision

[ADR-0420](ADR-0420-release-schedule-recovery.md) updates the schedule
and defines when a daily comparison has already started.

Schedule one regular release daily at 08:30 UTC on the public repository's
main branch. Use the scheduled commit throughout, including fresh CI and race
runs. Skip packaging for an unchanged commit. Require strict ancestry from
the previous Latest for an upgrade. Preserve the UTC date and last four
commit digits in the tag. Refuse collisions.

Require verified native startup for both architectures on both operating
systems. Promote the same four archives and checksums through one draft.
Only the first scheduled attempt can write. Require repository immutability
before activation. Verify the published result and stop on uncertainty.
Local builds and branch rehearsals have no publication path.

Keep Latest, the last manual release (ID 482628968) and all older releases.
Expire only verified automated releases over 14 days old. Require the bot
identity, immutable assets, expected tag and commit, and a matching digest
for the versioned checksum file. Editable notes alone cannot prove ownership.
Recheck inventory and Latest before deletion. Remove the release first,
then its matching tag. Never infer ownership of an orphan tag.

## Alternatives considered

A separate prerelease channel would maintain two upgrade baselines.
Manual promotion would require keeping a second publishing path safe.
Falling back to an earlier passing commit could reintroduce a known defect.

## Consequences

### Benefits

One release provides the tested downloads and the same upgrade report
across Windows and Linux. Unchanged days still allow cleanup.

### Risks

A missed schedule or qualification failure can delay delivery. A failed
write can leave a draft, public release or orphan tag. The repository needs
a single trusted publisher. GitHub offers no transaction across these calls.

### Operational impact

Operators should keep rollback copies. Maintainers must investigate
inconsistent history, missing protection or interrupted writes before
resuming. Branch qualification cannot demonstrate live write permissions.

## Links

- [Activation and recovery](../../scripts/README.md#automatic-release)
- [Workflow](../../.github/workflows/release.yml) and [required publication tests](../../scripts/qualification/release_checks.py)
- Supersedes publication portions of [ADR-0076](ADR-0076-github-release-package.md), [ADR-0242](ADR-0242-release-preparation-safety.md), [ADR-0366](ADR-0366-automatic-release-report.md) and [ADR-0415](ADR-0415-shared-release-packaging.md).
