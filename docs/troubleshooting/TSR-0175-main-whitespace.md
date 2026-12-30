# TSR-0175 - New files reached main with whitespace errors

Status: Monitoring
Date Opened: 2026-12-30
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Git hooks and CI
Trigger Source: Chat request
Led To ADR(s): ADR-0467

## RCA Summary

Two pushes each failed both CI and the workflow contract on the same files.
All four files were new. Both changes reached main with whitespace errors.

## Evidence

| Push | Failing checks | Repair |
|---|---|---|
| `3f91e9b5` to `5046fcdf` | [CI](https://github.com/N2WQ/GoCluster/actions/runs/50352402302) and [contract](https://github.com/N2WQ/GoCluster/actions/runs/50352402223) found blank lines at the end of two release scripts. | [0dc25622](https://github.com/N2WQ/GoCluster/actions/runs/50355981054) |
| `05514f19` to `c8162e75` | [CI](https://github.com/N2WQ/GoCluster/actions/runs/52830753920) and [contract](https://github.com/N2WQ/GoCluster/actions/runs/52830753879) found a trailing space in each of two research scripts. | [9d25b8ea](https://github.com/N2WQ/GoCluster/actions/runs/52833020952) |

## Root cause or best current explanation

The installed hook verified titles and maps but discarded the old commit
ID after checking its syntax. It never examined the outgoing range.
Plain `git diff --check` sees unstaged tracked edits. A new file can be
invisible before staging and again after staging. The logs establish the
committed errors, but cannot tell which local commands the authors ran.

## Verification and monitoring

On Windows and Linux the new check rejected both historical ranges at the
reported lines. It accepted both repairs from the failed tips and both
combined changes from the original bases. A missing tree in a disposable
partial clone stopped the check without fetching. A stalled comparison
was terminated and its temporary directory removed.

## Fix or mitigation

[ADR-0467](../decisions/ADR-0467-main-whitespace.md) adds the range check
to the existing hook. If the fault recurs, verify the
[installed copy](../runbooks/commit-titles.md#check-and-enable), the push
source and both event IDs. A correction on disk alone cannot change a push.
