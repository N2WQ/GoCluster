# TSR-0154 - Browser Band Map Selection and Stale Markers

Status: Superseded
Date Opened: 2026-12-02
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Browser console Band Map
Trigger Source: Operator report
Led To ADR(s): ADR-0397
Tags: browser-console, band-map, timestamp, 10m

## RCA Summary

- **Symptoms.** With reports at 28.750, 28.800 and 14.100 MHz, All opened
  an empty 10 m map. A station moving from 28.450 to 28.900 MHz could leave
  a marker at the lower frequency.
- Root cause: Band selection counted reports before deduplication and range
  checks. Marker selection clipped the range before resolving repeat
  reports. The age scan stopped at the first expired report even though the
  buffer was in arrival order. The cache keyed on buffer length and omitted
  time, so it could miss changes at capacity and on quiet feeds.
- **Remedy.** Resolve the latest passing report per call and band before
  clipping. Check every retained report's age on redraw. Rank bands by
  drawable stations and offer Lower and Upper when 10 m is selected.

## Triggering Request

Rado reported the empty map and stale marker in the 2026-12-02 UX audit.
The owner chose a compact Lower opening range and authorized the local
change under Scope Ledger v2.

## Hypotheses and Tests

- **Raw reports skew selection.** A single station with repeated reports
  outvoted two distinct stations, and out-of-range reports selected an empty
  10 m map. Supported by controlled Edge reproductions.
- **Time and arrival order affect markers.** A delayed expired report for a
  different callsign erased a fresh marker. A new report at buffer capacity
  and elapsed time on a quiet feed exposed stale cached results. A delayed
  older report could also overwrite a newer one. Supported by controlled
  Edge reproductions.
- Edge loaded both `app.a29e5f7b86.js` at `4ba7bbb4` and the publicly
  served `app.bdb6e66c7f.js` with simulated reports and no production login.
  The prevalence of the symptoms on live traffic is unknown.

## Decision Linkage

[ADR-0397](../decisions/ADR-0397-browser-band-map-visible-stations.md)
defines selection, freshness and the 10 m range.

The standalone map was retired by [ADR-0429](../decisions/ADR-0429-console-band-map-retirement.md).
The checks below describe the earlier implementation. For current steps see
[TSR-0161](TSR-0161-console-layout-tests.md).

## Verification and Monitoring

- The [browser regressions](../../cloudflare/gocluster-pilot/test/filters.cjs)
  use decoded reports to exercise late delivery, mode replacement,
  buffer rollover, inactivity, and range endpoints.
- For upper frequencies in the prior console, use **Spots → 10m**.
  In the candidate console, select **10m → Upper** and check the
  station count and marker details.
- If a deployed candidate regresses, use the
  [console rollback procedure](../../cloudflare/gocluster-pilot/PRODUCTION.md#rollback)
  with an asset compatible with any higher GO slots in use.
  See [ADR-0390](../decisions/ADR-0390-sixteen-go-filter-slots.md).
