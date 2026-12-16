# TSR-0159 - Unexpected RTTY and inherited spot modes

Status: Monitoring
Date Opened: 2026-12-15
Date Resolved: n/a
Owner: Ingest and output pipeline maintainers
Technical Area: human telnet, mode inference
Trigger Source: Chat request
Led To ADR(s): ADR-0418

## RCA Summary

In the previous code an enabled human telnet feed could label a spot RTTY
even when the operator never named a mode. That label could then reach
another spot. Remove the forced label and limit reuse to recent automated
reports for the same DX. Start diagnosis with `SET DIAG MODE` on a new spot.

## Triggering Request

On 2026-12-15 the owner asked how the cluster fills a missing mode and
requested removal of the upstream RTTY fallback first.

## Symptoms and Impact

A wrong label can change filter results and whether a report contributes
to path learning. The two human telnet entries in the reviewed configuration
were disabled. This finding identifies a reachable code path on enabled
feeds. It does not establish the cause of any particular live spot.

## Timeline

1. 2026-12-15 - Traced a blank mode from the minimal parser through forwarding.
2. 2026-12-15 - Checked how shared assignment stored and reused that result.

## Hypotheses and Tests

1. The human parser requires RTTY. Rejected. At `52bbcc66`,
   `rbn/client.go` accepts a blank mode on the minimal path.
2. Forwarding supplies the label. Supported. In `internal/cluster/main_runtime.go`
   the human feed callback set RTTY on blanks. The output classifier then
   treated a populated field as explicit.
3. A repeated label requires a fresh automated observation. Rejected.
   `spot/mode_infer.go` accepted human labels, refreshed the cache on reads
   and could also infer a digital mode from frequency alone.

## Findings

- Root cause: A transport-specific default became indistinguishable from
  source evidence. The old cache could extend that assumption across spots.
  A whole-kHz bucket could also match distant reports while missing a closer
  report across the bucket edge.

## Decision Linkage

[ADR-0418](../decisions/ADR-0418-mode-evidence.md) removes the forced mode,
separates reusable observations from displayed labels and makes configured
digital frequencies a reason to leave ambiguous spots blank.

## Verification and Monitoring

Compare a blank-mode human line with one explicitly naming RTTY. Check
the source, DX, operating frequency and original observation time. An
`EVD` result requires an eligible automated report. Investigate any reuse
after expiry or after a human-only sequence on an empty cache. A miss near
a configured digital dial should show `--|DG`. Confirm the serving revision
before comparing results with older `FQ` diagnostics.

## References

- [Mode diagnostics](../OPERATOR_GUIDE.md#reading-set-diag-mode)
- [Human comment and time parsing](TSR-0132-human-comment-report-and-time-parsing.md)
- [RBN mode and spot class](TSR-0020-rbn-mode-column-confusion.md)
