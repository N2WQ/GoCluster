# TSR-0160 - Flood suppressions missing from the system log

Status: Monitoring
Date Opened: 2026-12-16
Date Resolved: n/a
Owner: Ingest maintainers
Technical Area: Flood diagnostics
Trigger Source: Operator report
Led To ADR(s): ADR-0425

## RCA Summary

The dashboard counted suppressions even when no matching file entry appeared.
Check the active file and its last UTC record. Appending to an existing file
can leave the parent directory timestamp unchanged.

## Triggering Request

On December 16 an operator saw 2,520 suppressions and apparently old folders.

## Hypotheses and tests

Local system and dropped-call files contained fresh timestamps. The folder
dates alone did not establish stale logging or identify the serving checkout.
Earlier observation messages appeared in the local system archives.

## Root cause or best current explanation

Observation uses the system logger. Suppression and drop messages go through
the dropped-event reporter. The dashboard accepts only CTY drops in that
path. Rate limiting also means a quiet burst can end without a final total.

## Decision Linkage

[ADR-0425](../decisions/ADR-0425-flood-event-log.md) adds a separate file
using enforcement decisions before message throttling. Historical totals
cannot reconstruct missing actors.

## Verification and monitoring

The runtime file test checks a quiet burst from 160 actors. Verify the serving
build, effective configuration, elapsed interval and file admission warnings.
Check aggregate loss and lower bounds before interpreting a discrepancy.
See [operator settings](../../data/config/README.md#flood-event-log).
