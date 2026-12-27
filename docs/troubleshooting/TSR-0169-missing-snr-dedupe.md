# TSR-0169 - Missing SNR treated as a stronger report

Status: Monitoring
Date Opened: 2026-12-27
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Duplicate suppression
Trigger Source: Chat request
Led To ADR(s): none

## RCA Summary

With stronger reports preferred, a duplicate without SNR could replace
a negative report. The next real report then passed again. All five
comparison paths now check presence before comparing strength.

## Triggering Request

A December 27 audit asked whether a missing report could bypass duplicate
suppression or the frequency-change limit. The owner also required a valid
move without SNR to spend an available change.

## Symptoms and Impact

For one primary key, −10 dB, missing, −10 dB passed three times instead of
once. The shipped configuration enables this preference only for primary.
A secondary lane with the preference enabled could also renew its window
and move its anchor despite an exhausted allowance or an earlier minute.
Subsequent filters can suppress those spots. Live incidence is unknown.

## Timeline

1. On December 27, regression cases reproduced the failure at `baee13da`.
2. The same day, the corrected decisions passed the deduplication tests.

## Hypotheses and Tests

- A numeric zero alone cannot identify an absent report. A genuine zero
  beat a reported −10 dB when stronger reports were preferred.
- Forwarding alone could hide the wrong reason. With one change left,
  a missing report at a new frequency passed on both builds. Only the fix
  spent the last change and preserved the initial timestamp.

## Root cause or best current explanation

The comparison read the numeric placeholder when `HasReport` was false.
This also affected the historical secondary path, the shadow baseline,
the frequency candidate and its invalid-frequency fallback.

## Decision Linkage

No new decision. [ADR-0334](../decisions/ADR-0334-frequency-change-aware-secondary-dedupe.md)
keeps report exceptions separate from ordinary frequency changes.
[ADR-0435](../decisions/ADR-0435-secondary-frequency-changes-on.md)
retains the shipped frequency setting.

## Verification and Monitoring

The tests check retained reports, timestamps, anchors, move counts and
shadow comparisons. Check the node's preference for the affected lane
before investigating a repeat. Shadow counts moves blocked by the limit
but has no separate counter for earlier minutes. Aggregate counts and
archived output cannot establish the original sequence at the primary
input. Investigate if a genuine first
report is suppressed or an ordinary move renews the window.

## References

- [Report and expiry cases](../../dedup/report_test.go)
- [Frequency and shadow cases](../../dedup/secondary_report_test.go)
- [Operator policy](../../data/config/README.md#missing-and-stronger-signal-reports)

## Release impact

```yaml
id: missing-snr-dedupe
title: Missing signal reports no longer defeat duplicate suppression
audience: [server]
summary: A repeat without SNR can no longer displace a negative report by appearing stronger.
reason: A missing signal report could be mistaken for a real zero and allow extra repeats.
operator_action: none
impact: Valid frequency changes without SNR still pass when allowed and use one change.
references: [TSR-0169, ADR-0334, ADR-0435]
```
