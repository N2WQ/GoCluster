# TSR-0157 - Stale published code maps

Status: Monitoring
Date Opened: 2026-12-14
Date Resolved: n/a
Owner: Repository maintainer
Technical Area: Validation and main publication
Trigger Source: Operator report
Led To ADR(s): ADR-0413

## RCA Summary

- What happened: [1f4a5f14](https://github.com/N2WQ/GoCluster/actions/runs/49361302153)
  and [ace66836](https://github.com/N2WQ/GoCluster/actions/runs/49435895280)
  failed the runtime ingest and fanout map check. The intervening correction
  in e97fc288 reached a green main tip at 446bd9f4.
- Root cause: the published tree omitted necessary generated updates. At
  ace66836 three new peer Go files were absent from the map. History cannot
  distinguish a skipped generation step from a selective commit omission.
- Operator/support answer: check the outgoing commit with
  `python -B scripts/push_maps.py HEAD` or substitute its SHA. Regenerate
  against the intended changes and include the reviewed outputs with them.

## Hypotheses and Tests

The same stale commit failed locally on Windows and in Linux CI. The
[previous host-specific issue](TSR-0034-host-dependent-code-map-freshness.md)
does not explain this result. The isolated checker accepted 446bd9f4 and
rejected ace66836. Local bare-remote tests also reject a stale tip even with
fresh staged maps and accept a fresh tip with dirty local files.

## Decision Linkage

[ADR-0413](../decisions/ADR-0413-code-map-completion.md) makes completion
universal and adds main-only verification to installed hooks.

## Verification and Monitoring

Use the [hook instructions](../runbooks/commit-titles.md) for status, upgrade
and recovery. Compare the exact outgoing SHA with the next hosted map check.
Investigate tool, snapshot or generator mismatches before retrying. A map
pass gives no evidence about unrelated CI failures.
