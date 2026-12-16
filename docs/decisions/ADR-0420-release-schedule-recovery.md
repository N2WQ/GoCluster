# ADR-0420 - Recover missed daily release starts

- Status: Accepted
- Date: 2026-12-16
- Decision Origin: Design

## Context

[GitHub scheduling](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule)
can delay or drop a trigger. When the first expected release had no scheduled
run recorded several hours later, there was no failed job to retry. A single
day's absence cannot distinguish delay from loss.

## Decision

Offer an hourly opportunity from 08:30 through 23:30 UTC on GitHub.
Use the run creation time and recheck the UTC day before comparison.
Keep the scheduled commit of the first eligible run, even if main advances.
A comparison consumes the day as soon as it starts, including cancellation,
failure and unchanged source. Manual reruns cannot publish or clean up.

Serialize the entire scheduled workflow. Use read-only Actions access to
check consecutive workflow run numbers back to a prior day or run one.
Count rehearsal pushes in the sequence, but exclude them from the decision.
Read attempt one's `start` job and `Compare captured commit with latest release`
step. Keep those names stable. Explicit skipped results can establish a missed
start. A timestamp by itself cannot. Refuse incomplete or ambiguous evidence.
No release credentials are needed for these checks.

If a comparison starts late, allow it to finish. Check the verified publication
date of Latest at selection and again before creating and publishing a draft.
A release already published today closes the day even if its tag is dated
yesterday. The later comparison cannot trigger another cleanup.

## Alternatives considered

Concurrency alone permits sequential duplicates. Comparing only with Latest
misses unchanged days, failed qualifications and new commits after publication.
A separate Git reference would need early write access. External monitoring
would add a second scheduler and credentials.

## Consequences

### Benefits

Recovery runs without a new service, credential or persistent lock. The
original run records identify which comparison used the day's opportunity.

### Risks

GitHub may miss every trigger. Removed records, unusual cancellation shapes
or unavailable APIs may block recovery. The workflow reads one page of up to
100 runs and at most one page of 100 jobs per examined scheduled predecessor.
The check has a five-minute timeout.

### Operational impact

Keep history intact. Review the original comparison and actual publication
state before intervention. Keep the old schedule idle during cutover or
rollback. The new scheduler cannot constrain jobs running an older revision.

## Links

- [ADR-0424](ADR-0424-dual-release-scheduling.md) extends this decision to production scheduling.

- Revises scheduling in [ADR-0416](ADR-0416-automatic-release.md).
- [Activation and recovery](../../scripts/README.md#automatic-release)
- [Workflow](../../.github/workflows/release.yml) and [recovery tests](../../scripts/qualification/test_recovery.py)
