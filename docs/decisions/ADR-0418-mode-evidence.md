# ADR-0418: Reuse recent automated mode evidence for the same DX

- Status: Accepted
- Date: 2026-12-15
- Decision Origin: Troubleshooting chat

## Context

A forced RTTY label on human telnet input could seed other spots. The
whole-kHz cache could refresh itself, and a digital dial alone could assign
a mode to an unrelated station. See [TSR-0159](../troubleshooting/TSR-0159-mode-evidence.md).

## Decision

Keep the supplied mode. If absent, take the first recognized comment mode.
If still blank, use the nearest eligible automated report for the normalized DX
within 500 Hz inclusive. Resolve equal distances by newest observation,
then last receipt. A miss within 500 Hz of any configured digital dial
leaves the mode blank. Otherwise use the existing regional classifier.

Only explicit RBN (including digital) and PSKReporter reports reaching
ordinary assignment after primary deduplication can contribute, once.
Require genuine observation time no later than receipt and age within the
configured lifetime at admission and lookup. Order complete line and MQTT
PUBLISH reads with a shared process-local sequence before worker dispatch.
Receipt metadata stays off the wire and out of storage.

The output owner retains the newest observation and receipt for each exact
DX and 10 Hz operating frequency. At capacity discard the oldest by the
same order, including the candidate. A lookup scans at most two whole-kHz
groups of 100 ticks each. At most 101 ticks are inside the closed interval.
Human reports, inferred labels, reads and temporal reentry never add or
refresh evidence. Remove the learned frequency map.

## Alternatives considered

Whole-kHz buckets give inconsistent distance limits. Counting skimmers
by frequency mixes stations. Ordering by worker completion lets queue
timing decide equal observations. Keeping every report would spend the
record budget on duplicates.

## Consequences

### Benefits

Ambiguous spots can remain blank. A repeated lookup cannot prolong a guess.
Receipt order resolves ties across feeds even when workers finish out of order.

### Risks

More distinct frequencies compete for space. Delayed or clock-skewed feeds
can reduce coverage. Carrying receipt metadata adds per-report work. A
matching report still cannot prove what another operator heard.

### Operational impact

The shipped limits are 300 seconds and 50,000 records. Retire four
[digital map settings](../../data/config/README.md#mode-inference).
Removing the forced upstream RTTY label can change activity counts used
by adaptive correction. Changed output labels can affect filters and
report eligibility for path learning. Existing downstream rules remain in force.

## Links

- Partially supersedes [ADR-0052](ADR-0052-region-aware-mode-inference-and-unknown-filter-token.md)
  on reusable evidence and when regional classification runs. Its regional
  outcomes and blank-mode `UNKNOWN` semantics remain.
- Preserves [ADR-0058](ADR-0058-pskreporter-ft-frequency-canonicalization.md)
  for PSKReporter dial mapping and observed RF.
- [Assignment contract](../domain-contract.md#mode-assignment),
  [mode tests](../../spot/mode_infer_test.go) and
  [upstream tests](../../internal/cluster/human_telnet_runtime_test.go).
