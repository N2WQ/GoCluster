# TSR-0173 - Website copy check rejected llms.txt

Status: Monitoring
Date Opened: 2026-12-28
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Release coverage
Trigger Source: CI failure
Led To ADR(s): none

## RCA Summary

[CI run 52357396358](https://github.com/N2WQ/GoCluster/actions/runs/52357396358/job/161940311796)
stopped during release coverage on `b01549c8`. The commit included
`Release-Impact: site-copy`. Of its five files, only the public website
summary failed coverage.

## Root cause or best current explanation

The [checker](../../scripts/release_coverage.py) limits routine wording
edits to specific paths. It accepted the three HTML pages and sitemap
but omitted `cloudflare/gocluster-site/site/llms.txt`. The edit added the
160m CW exception to the summary. The website audience on the routine
label controls where the wording appears in the changelog. It does not
give that label permission to cover every website file.

## Fix or mitigation

Allow that exact summary path for `site-copy`. Continue to review the
substance of each edit under the [release runbook](../runbooks/release-impact.md)
and [ADR-0433](../decisions/ADR-0433-release-outcomes.md). A separate
website outcome still covers changes to crawler rules in `robots.txt`.

## Verification and monitoring

At `b01549c8`, `python -B scripts/release_notes.py check --published-tag 261228r8eee`
reproduced the failure. With the corrected checker the same committed
range passed locally using the original trailer. The [Git fixtures](../../scripts/test_release_coverage.py)
also exercise pending edits, unrelated classifications and mixed changes.
Watch the next hosted release coverage step for the corrected revision.

## Release impact

```yaml
id: site-copy-llms
title: Release checks recognize the public website summary
audience: [internal]
summary: Routine website wording edits can include the public llms.txt summary.
reason: Updating this summary alongside the matching pages could block a release.
operator_action: none
references: [TSR-0173, ADR-0433]
```
