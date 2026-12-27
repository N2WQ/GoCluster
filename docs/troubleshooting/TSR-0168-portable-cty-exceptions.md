# TSR-0168 - Portable CTY exceptions lost to shorter segments

Status: Monitoring
Date Opened: 2026-12-27
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: CTY classification
Trigger Source: Chat request
Led To ADR(s): ADR-0457

## RCA Summary

The December 24 CTY file lists W1AW/7OR in the United States. The portable
resolver returned Yemen because it selected 7O from the shorter segment.
It also stripped /B before checking for a distinct beacon location. The fix
gives explicit full-call exceptions priority in the shared resolver.

## Triggering Request

On December 27 the owner requested a correction after a report about the
America250 event and required checks across every exact slash key.

## Symptoms and Impact

The wrong country can affect DXCC and continent filters, operating geography,
and the IP country comparison for manual spots. Even a correct country can
hide incorrect zones or a different CTY location.

## Timeline

1. The December 21 data in Git at `b99cc0f5` had no W1AW slash entries.
2. The December 24 local refresh contained 47. The old resolver still
   returned the wrong country for 29 of them.
3. On December 27 fixed fixtures reproduced the error and verified the repair.

## Hypotheses and Tests

- Missing data explains why a stale node cannot use the exception. It does
  not explain the failure with the exact record loaded.
- A cold lookup failed too. A fresh spot with the previous snapshot's entries
  still cached used the correct new metadata after the fix. Reported DX and
  DE grids and the cached reported grid survived.
- Checking country alone missed NL7XM/B. Its CTY location is 39.95 N,
  76.85 W, while NL7XM has 40.68 N, 75.22 W.

## Root cause or best current explanation

The portable path tried individual segments before checking the complete
call. Its final fallback could only run if no segment matched. Plain CTY
lookup tests never exercised that ordering.

## Decision Linkage

[ADR-0457](../decisions/ADR-0457-portable-cty-exceptions.md) records the
exact-only precedence and beacon rule.

## Verification and Monitoring

The December 24 input had SHA-256
`977e7475945b1033bf2b46afef47c31b723881e84eb9bdad1d260b1df7c2712a`.
Comparing the resolver directly with the XML found 95 country mismatches
before the fix. Afterward all 225 distinct exact slash keys matched for
prefix, country, CQ and ITU zones, latitude and longitude. Of 226 raw rows,
GB3LER/B occurs twice. The existing loader retains Shetland Islands
(60.50 N, 1.50 W) over Scotland (56.82 N, 4.18 W). One answer cannot
match both. The check used the complete keys because some callers strip
suffixes such as /P or /MM before lookup.

After deployment, check the loaded CTY date and use `SHOW DXCC` with a
current exception and an ordinary portable call. Investigate a disagreement
against the active file before changing grids. Previously stored estimates
may persist. This check does not establish a station's actual coordinates.

## References

- [Resolver coverage](../../cty/portable_test.go)
- [Ingest and cache coverage](../../internal/cluster/cty_classification_test.go)
- [Earlier CTY and grid incident](TSR-0126-cty-grid-classification.md)
