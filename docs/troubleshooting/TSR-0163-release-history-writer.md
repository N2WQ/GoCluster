# TSR-0163 - Missing protected release history

Status: Monitoring
Date Opened: 2026-12-19
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Automatic releases
Trigger Source: Chat request
Led To ADR(s): ADR-0434
Tags: GitHub Actions, release history, branch rules

## RCA Summary

- The [December 19 comparison](https://github.com/N2WQ/GoCluster/actions/runs/50465587478/job/155714955602)
  stopped before building. GitHub returned 404 for the history branch.
- Root cause: The new comparison required a protected archive before its
  first activation. The publishing workflow was already enabled. The branch
  and its write restrictions had never been set up.
- Fix: Use a dedicated App for protected archive updates. Verify a real
  fast-forward on a disposable branch before seeding the permanent branch.
- A later green scheduling check can mean the day's comparison already ran.
  Check the publish job, Latest, and the archive before announcing a release.

## Findings

The comparison consumed the daily attempt. Both the build and publication
jobs were skipped. The separate [benchmark failure](TSR-0162-benchmark-panic-exit.md)
occurred later. The scheduled workflow runs its own fresh race checks.

The repository administrator confirmed the absence of the ref and found
no evidence of earlier activation. The 12 reviewed records through
`261218r314b` matched GitHub. The verified bundle contained one orphan
commit, `9d94358a1425cda9005f3857e08e9c83715fee43`.

GitHub rejected the built-in Actions integration as an exception to an
update restriction (HTTP 422). It accepted the dedicated App on a disabled
test rule. Acceptance alone cannot demonstrate a protected write.

The [December 19 writer check](https://github.com/N2WQ/GoCluster/actions/runs/50517198800)
advanced a disposable protected branch from `5046fcdf` to `0dc25622`.
GitHub rule suite `5954812319` attributed the update to
`gocluster-release-history[bot]`. Only the update restriction used the
App exception. Both integrity checks passed. The test branch and its
rules were removed. This exercise published no release.

## Decision linkage

[ADR-0434](../decisions/ADR-0434-release-history-writer.md) separates
archive writes from release ownership and scheduling.

## Verification and monitoring

Follow the [history runbook](../runbooks/release-history.md). Inspect the
rules, push actor, previous and resulting commits, packaged reports and
Latest after the first publication. If publication succeeds but the
append fails, preserve the release and investigate before cleanup.
After activation, a missing branch is a recovery incident. Never recreate
it from the original seed.
