# TSR-0178 - A cleanup commit blocked release coverage

Status: Monitoring
Date Opened: 2026-12-31
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Release coverage and Git hooks
Trigger Source: CI failure
Led To ADR(s): ADR-0469

## RCA Summary

[CI](https://github.com/N2WQ/GoCluster/actions/runs/52997099727/job/164093812136)
stopped at release coverage for `7dd64e0c` with
`missing Release-Impact trailer or entry`. The parent `44e5413e` passed.
Both results reproduced locally using published tag `261231r7759`.

## Root cause or best current explanation

The cleanup refreshed country and Canadian callsign files, removed an old
backup and added a Python cache file. It introduced no release entry and
carried no release trailer. Unlike [TSR-0173](TSR-0173-site-copy-llms.md),
there was no existing label to evaluate. Local push checks covered titles,
whitespace and maps. The release check still depended on a manual command.

CI checks every unreleased commit. A later commit with its own valid entry
leaves the earlier omission in place. Repeating the run cannot repair it.

## Fix or mitigation

The [correction](../release/mappings/7dd64e0c79e8cd50f382fdcbc42ca6ce28c68fef.json)
links that commit to the [reference update](../release/entries/reference-refresh-261231.yaml).
The country file ships with the server. The Canadian files and old backup
are repository changes. No configuration action is needed.

[ADR-0469](../decisions/ADR-0469-main-release-coverage.md) extends the shared
hook. See the [repair procedure](../runbooks/release-impact.md#before-updating-main).

## Verification and monitoring

The [local push fixtures](../../scripts/test_push_maps.py) exercise an
omission already on the remote. They require the earlier commit ID in the
failure, check that other refs and Git LFS remain untouched, and distinguish
a staged correction from a committed one. If CI and the hook disagree,
compare the selected release, the outgoing commit and the installed policy.
