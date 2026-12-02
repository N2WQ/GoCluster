# ADR-0401: RBN receiver directory

- Status: Accepted
- Date: 2026-12-02
- Decision Origin: Design, Approved v3

## Context

RBN operators publish receiver locators in the simple node list. A single
operator may run several receivers at distinct sites. Ordinary grid metadata
uses a general callsign key and may remove the suffix. The source lists a
subset of receivers, and locator syntax alone does not confirm the site.

## Decision

- GoCluster can collect the fixed first-party list at 01:17 UTC under its
  grid-store lifecycle. The operator opts in. Startup waits for the next
  scheduled slot. A failed or skipped attempt waits for the next slot.
- Bound the HTTP attempt to 20 seconds and 1 MiB of decompressed body. Validate
  the completed rows and receiver labels. Normalize four- or six-character grids
  before validation. Preserve exact directory identities and quarantine
  conflicting or malformed grid rows.
- Commit one versioned image under an RBN-only key in Pebble, using the existing
  writer with a nonblocking offer. Retain absent rows until 30 days from their
  last accepted appearance. Limit each response and retained directory to 4,096
  rows and the encoded directory to 512 KiB. A failed update leaves the previous
  committed directory available. An admitted write finishes before storage closes.
- Return the locator and the last listed time for an exact lookup. A caller passes
  the original extracted RBN receiver token, before generic normalization. After
  outer whitespace and case normalization, strip one terminal `-#` and preserve
  the rest. Freshness at use time and precedence over other location evidence
  belong to later predictor integration.
- Checkpoint verification reports optional application-format errors alongside
  the ordinary scan result. Old stores open with an absent directory. A healthy
  new import can replace a malformed supported image. An unsupported version is
  preserved, and a physical read error aborts the import.

## Alternatives considered

- Ordinary grid records share callsign normalization, merge authority and age
  indexes with other locator sources. A dedicated key preserves the receiver
  identity and the listing timestamp inside the same Pebble database.
- An external scheduler with separate storage would own a second database and
  a handoff. The in-process scheduler shares checkpoint and retirement ownership.
- CTY's downloader stages a local destination and metadata. Its scheduler
  helpers fit this job, while a bounded in-memory response goes directly to
  validation and Pebble. The documented HamQTH mirror provides a structured
  alternative through another provider and refresh cycle.

## Consequences

The feature adds one background worker when enabled and one optional Pebble
value. Parsing and merging use temporary bounded storage. Skip occurs on writer
contention. The directory shares the database's physical failure domain, and a
valid smaller source fragment cannot certify complete coverage. Existing spot
learning and predictor inputs keep their current authority in this scope.

## Links

- [Operator guide](../OPERATOR_GUIDE.md#rbn-receiver-directory)
- [RBN node list](https://www.reversebeacon.net/nodes/)
- [Grid store retirement](ADR-0338-grid-store-retirement.md)
- Tests in `rbn/node_locations_test.go`, `internal/rbnlocation/directory_test.go`,
  `gridstore/rbn_directory_test.go`, and `internal/cluster/rbn_node_locations_test.go`.
