---
title: Troubleshooting Log
description: Index of durable GoCluster troubleshooting evidence and linked decisions.
---

This index tracks troubleshooting records (`TSR-XXXX`) that can lead to ADRs.

## How To Use
- Create new troubleshooting records in `docs/troubleshooting/` using `TSR-TEMPLATE.md`.
- Add one row per TSR to the table below.
- If a TSR results in a durable decision, add/create the ADR and cross-link both records.
- Do not delete old TSR rows; mark status updates in place.

## TSR Index
| TSR | Title | Status | Date | Area | Led To ADR | Links |
|---|---|---|---|---|---|---|
| TSR-0180 | Login expired before the partial command test | Monitoring | 2027-01-02 | Telnet timeout tests | none | `docs/troubleshooting/TSR-0180-telnet-test-login-deadline.md` |
| TSR-0179 | Command tests accepted invalid revision values | Resolved | 2027-01-01 | Telnet command tests | none | `docs/troubleshooting/TSR-0179-command-revision-check.md` |
| TSR-0178 | A cleanup commit blocked release coverage | Monitoring | 2026-12-31 | Release coverage and Git hooks | ADR-0469 | `docs/troubleshooting/TSR-0178-missing-release-entry.md` |
| TSR-0177 | PSKReporter clients displacing each other | Monitoring | 2026-12-31 | PSKReporter MQTT identity | ADR-0468 | `docs/troubleshooting/TSR-0177-pskreporter-identity.md` |
| TSR-0176 | Unrelated allocations can fail archive and PC92 checks | Monitoring | 2026-12-30 | Archive and peer tests | none | `docs/troubleshooting/TSR-0176-isolated-allocation-tests.md` |
| TSR-0175 | New files reached main with whitespace errors | Monitoring | 2026-12-30 | Git hooks and CI | ADR-0467 | `docs/troubleshooting/TSR-0175-main-whitespace.md` |
| TSR-0174 | License file left open after a slow lookup | Monitoring | 2026-12-28 | License lookups | none | `docs/troubleshooting/TSR-0174-license-file-left-open.md` |
| TSR-0173 | Website copy check rejected llms.txt | Monitoring | 2026-12-28 | Release coverage | none | `docs/troubleshooting/TSR-0173-site-copy-llms.md` |
| TSR-0172 | Custom SCP same-batch eviction | Monitoring | 2026-12-27 | Custom SCP observation persistence | none | `docs/troubleshooting/TSR-0172-custom-scp-same-batch-eviction.md` |
| TSR-0171 | Delayed reports hid recent filter matches | Monitoring | 2026-12-27 | Browser console filters | ADR-0458 | `docs/troubleshooting/TSR-0171-filter-preview-arrival-order.md` |
| TSR-0170 | CW retention allocation counts vary in race builds | Monitoring | 2026-12-27 | CW retention tests | none | `docs/troubleshooting/TSR-0170-cw-retention-allocation-sampling.md` |
| TSR-0169 | Missing SNR treated as a stronger report | Monitoring | 2026-12-27 | Duplicate suppression | none | `docs/troubleshooting/TSR-0169-missing-snr-dedupe.md` |
| TSR-0168 | Portable CTY exceptions lost to shorter segments | Monitoring | 2026-12-27 | CTY classification | ADR-0457 | `docs/troubleshooting/TSR-0168-portable-cty-exceptions.md` |
| TSR-0167 | Browser retries stall before the socket opens | Monitoring | 2026-12-25 | Browser console recovery | ADR-0456 | `docs/troubleshooting/TSR-0167-browser-retry-stall.md` |
| TSR-0166 | Geography startup test removes data during logout | Monitoring | 2026-12-20 | Geography startup tests | none | `docs/troubleshooting/TSR-0166-geography-startup-cleanup.md` |
| TSR-0165 | Peer allocation test counts unrelated heap activity | Monitoring | 2026-12-20 | Peer allocation tests | none | `docs/troubleshooting/TSR-0165-peer-allocation-test.md` |
| TSR-0164 | Skimmer skew correction applied in the wrong direction | Monitoring | 2026-12-19 | skew, RBN and PSKReporter ingest | none | `docs/troubleshooting/TSR-0164-skew-correction-direction.md` |
| TSR-0163 | Missing protected release history | Monitoring | 2026-12-19 | Automatic releases | ADR-0434 | `docs/troubleshooting/TSR-0163-release-history-writer.md` |
| TSR-0162 | Benchmark child exits before panic output | Monitoring | 2026-12-19 | Benchmark lifecycle tests | none | `docs/troubleshooting/TSR-0162-benchmark-panic-exit.md` |
| TSR-0161 | Console layout tests targeting retired controls | Monitoring | 2026-12-17 | Browser console | ADR-0429 | `docs/troubleshooting/TSR-0161-console-layout-tests.md` |
| TSR-0160 | Flood suppressions missing from the system log | Monitoring | 2026-12-16 | flood diagnostics | ADR-0425 | `docs/troubleshooting/TSR-0160-flood-log.md` |
| TSR-0159 | Unexpected RTTY and inherited spot modes | Monitoring | 2026-12-15 | human telnet, mode inference | ADR-0418 | `docs/troubleshooting/TSR-0159-mode-evidence.md` |
| TSR-0158 | DXSpider link falls back to traditional startup | Monitoring | 2026-12-15 | peer | ADR-0417, ADR-0431 | `docs/troubleshooting/TSR-0158-dxspider-login.md` |
| TSR-0157 | Stale published code maps | Monitoring | 2026-12-14 | workflow, Git hooks | ADR-0413 | `docs/troubleshooting/TSR-0157-stale-published-code-maps.md` |
| TSR-0156 | PC92 membership rejected on self-reference | Monitoring | 2026-12-14 | peer, DXSpider, routing | ADR-0411 | `docs/troubleshooting/TSR-0156-pc92-self-reference.md` |
| TSR-0155 | RBN socket green without spots | Resolved | 2026-12-10 | RBN, ingest health, native console | ADR-0407 | `docs/troubleshooting/TSR-0155-rbn-socket-green-without-spots.md` |
| TSR-0154 | Browser Band Map selection and stale markers | Superseded | 2026-12-02 | Browser console, Band Map | ADR-0397 | `docs/troubleshooting/TSR-0154-browser-band-map-selection-and-stale-markers.md` |
| TSR-0153 | SondaML cache interference | Monitoring | 2026-12-01 | Path reliability, SondaML, Telnet | ADR-0393 | `docs/troubleshooting/TSR-0153-sondaml-cache-interference.md` |
| TSR-0152 | Complex rules in the browser and Telnet | Monitoring | 2026-11-29 | Visual rule editing and GO Telnet input | ADR-0388, ADR-0389 | `docs/troubleshooting/TSR-0152-single-slot-browser-and-telnet-rules.md` |
| TSR-0151 | Propagation capture CPU spikes at hour rollover | Monitoring | 2026-11-29 | Propagation capture, gzip, runtime profiling | none | `docs/troubleshooting/TSR-0151-propagation-capture-hour-rollover.md` |
| TSR-0150 | Connected station returned to probation after idle | Monitoring | 2026-11-28 | Manual DX, session ownership, reputation sweep | ADR-0386 | `docs/troubleshooting/TSR-0150-connected-station-reputation-expiry.md` |
| TSR-0149 | Tagged receiver misses reliability and frequency correction | Monitoring | 2026-11-28 | Receiver lookup, resolver evidence, CW/RTTY confidence | none | `docs/troubleshooting/TSR-0149-receiver-reference-lookups.md` |
| TSR-0148 | Browser rate counter drops and row flash waves on RBN minute rollovers | Monitoring | 2026-11-27 | Browser console rate counter, sparkline, and row highlight | none | `docs/troubleshooting/TSR-0148-browser-rate-counter-future-skew.md` |
| TSR-0147 | Openings cell selection carried into Spots | Monitoring | 2026-11-26 | Browser console navigation | ADR-0430 | `docs/troubleshooting/TSR-0147-openings-cell-focus.md` |
| TSR-0146 | Browser eviction loops and Telnet NOP disconnects | Monitoring | 2026-11-26 | Reconnect loops, prelogin diagnostics and inbound Telnet control bytes | ADR-0379 | `docs/troubleshooting/TSR-0146-session-eviction-retry-and-telnet-nop.md` |
| TSR-0145 | Missing correction assets in Windows releases | Monitoring | 2026-11-26 | Fresh installation, Git LFS and release packaging | ADR-0378 | `docs/troubleshooting/TSR-0145-windows-release-models.md` |
| TSR-0144 | Browser Console Controls Clipped on Short Screens | Monitoring | 2026-11-24 | browser console layout and focus | none | `docs/troubleshooting/TSR-0144-browser-console-short-screen-controls.md` |
| TSR-0143 | Path Cap Diagnostic Ageing | Monitoring | 2026-11-24 | path reliability, receiver accounting, Telnet diagnostics | none | `docs/troubleshooting/TSR-0143-path-cap-diagnostic-ageing.md` |
| TSR-0142 | IPinfo Startup Credential | Monitoring | 2026-11-22 | IPinfo startup configuration and release packaging | ADR-0372 | `docs/troubleshooting/TSR-0142-ipinfo-startup-credential.md` |
| TSR-0141 | PSKReporter Startup And Subscription Recovery | Monitoring | 2026-11-19 | PSKReporter MQTT startup, retry and subscription health | ADR-0364 | `docs/troubleshooting/TSR-0141-pskreporter-startup-and-subscription-recovery.md` |
| TSR-0140 | Interrupted Filter Upgrade Backups | Monitoring | 2026-11-19 | filter storage, login and shared presets | ADR-0363 | `docs/troubleshooting/TSR-0140-interrupted-filter-upgrade-backups.md` |
| TSR-0139 | Study Geography and Replay Clock Fixtures | Monitoring | 2026-11-17 | schema-2 CTY/H3 inputs, complete row coverage, fixture sample-clock initialization | ADR-0360 | `docs/troubleshooting/TSR-0139-study-geography-and-replay-clock-fixtures.md` |
| TSR-0138 | Neighborhood Read Amplification and Recovery Coverage | Monitoring | 2026-11-17 | immutable sorted evidence, bounded derivation, shape benchmarks, invocation recovery coverage | ADR-0360 | `docs/troubleshooting/TSR-0138-neighborhood-read-amplification-and-recovery-coverage.md` |
| TSR-0137 | Custom SCP Capacity Eviction and Pebble Ownership | Monitoring | 2026-11-18 | Custom SCP, Pebble, capacity and delivery latency | ADR-0358 | `docs/troubleshooting/TSR-0137-custom-scp-capacity-eviction-and-pebble-ownership.md` |
| TSR-0136 | IPinfo And Download Integrity | Monitoring | 2026-11-17 | reputation, shared downloads and filesystem publication | ADR-0357 | `docs/troubleshooting/TSR-0136-ipinfo-and-download-integrity.md` |
| TSR-0135 | CI Fixture Inputs and Synchronization | Monitoring | 2026-11-16 | geography priors, scheduler ownership, VOACAP worker gating, controlled Windows ACLs, Linux identity widths, native-seven command fixtures, resource oracles and package timing | ADR-0419, ADR-0421, ADR-0461 | `docs/troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md` |
| TSR-0134 | Reputation Lookup Cap and Overflow | Monitoring | 2026-11-15 | combined cache cardinality, overflow work and string ownership | ADR-0355 | `docs/troubleshooting/TSR-0134-reputation-lookup-cap-and-overflow.md` |
| TSR-0133 | Flood Configuration Contract | Monitoring | 2026-11-14 | flood YAML scalars, source-key normalization, arithmetic bounds | none | `docs/troubleshooting/TSR-0133-flood-configuration-contract.md` |
| TSR-0132 | Human Comment Report and Time Parsing | Monitoring | 2026-11-12 | human comments, manual DX admission, reports and terminal wire times | ADR-0348, ADR-0349 | `docs/troubleshooting/TSR-0132-human-comment-report-and-time-parsing.md` |
| TSR-0131 | VOACAP Receiver Longitude Column Shift | Monitoring | 2026-11-12 | fixed-column CIRCUIT serialization, native geometry and legacy predictions | ADR-0347 | `docs/troubleshooting/TSR-0131-voacap-receiver-longitude-columns.md` |
| TSR-0130 | Repeated Firewall Prompts for the Real-Main Test | Monitoring | 2026-11-11 | Windows test runner, child image path and ownership | ADR-0346 | `docs/troubleshooting/TSR-0130-main-test-firewall-path.md` |
| TSR-0129 | Grid Cache and Worker Authority | Monitoring | 2026-11-11 | cache, worker replies, report commits and epochs | ADR-0345 | `docs/troubleshooting/TSR-0129-grid-cache-authority.md` |
| TSR-0128 | Shared Geography Startup | Monitoring | 2026-11-11 | H3 startup, GRID, NEARBY, CustomSCP, replay | ADR-0344 | `docs/troubleshooting/TSR-0128-shared-geography-startup.md` |
| TSR-0127 | Stabilizer Confidence Downgrades and Late Output | Monitoring | 2026-11-11 | stabilizer confidence, corrected grid, age, accounting and retry-test ownership | ADR-0341, ADR-0343 | `docs/troubleshooting/TSR-0127-stabilizer-live-output.md` |
| TSR-0126 | CTY Grids and Classification | Monitoring | 2026-11-11 | CTY longitude, exact calls, snapshot cache, grid rebuild | ADR-0340 | `docs/troubleshooting/TSR-0126-cty-grid-classification.md` |
| TSR-0125 | Broadcast Order During Membership Churn | Monitoring | 2026-11-11 | telnet worker shard membership | ADR-0339 | `docs/troubleshooting/TSR-0125-broadcast-order-churn.md` |
| TSR-0124 | Grid Store Retirement | Monitoring | 2026-11-11 | grid writer, maintenance and recovery ownership | ADR-0338 | `docs/troubleshooting/TSR-0124-grid-store-retirement.md` |
| TSR-0123 | Periodic Keepalive Wire Delivery | Monitoring | 2026-11-10 | telnet periodic control output | none | `docs/troubleshooting/TSR-0123-periodic-keepalive-wire.md` |
| TSR-0122 | Propagation Retention Zero | Monitoring | 2026-11-10 | runtime configuration and propagation logging | none | `docs/troubleshooting/TSR-0122-propagation-retention-zero.md` |
| TSR-0121 | Cymru Pending Ownership | Monitoring | 2026-11-10 | reputation Cymru DNS queue and pending identities | none | `docs/troubleshooting/TSR-0121-cymru-pending-ownership.md` |
| TSR-0120 | Flood Cleanup Live History | Monitoring | 2026-11-10 | shared ingest flood control | none | `docs/troubleshooting/TSR-0120-flood-cleanup-live-history.md` |
| TSR-0119 | Grid Batch Provenance | Monitoring | 2026-11-10 | grid metadata batching and persistence | none | `docs/troubleshooting/TSR-0119-grid-batch-provenance.md` |
| TSR-0118 | Workflow Fixture Git Line Endings | Monitoring | 2026-11-10 | Windows PowerShell, workflow fixture, Git | none | `docs/troubleshooting/TSR-0118-workflow-fixture-git-line-endings.md` |
| TSR-0117 | CI Fixtures and Shadow Run Identity | Monitoring | 2026-11-10 | executable fixture, secondary-dedupe shadow reporting | none | `docs/troubleshooting/TSR-0117-ci-fixtures-and-shadow-run-identity.md` |
| TSR-0116 | RBN CW Display Projection Cleanup | Monitoring | 2026-11-01 | RBN parsing, CW display, archive history | none | `docs/troubleshooting/TSR-0116-rbn-cw-display-projection-cleanup.md` |
| TSR-0115 | Version-Seven Preset LOAD Adjustments | Resolved | 2026-10-29 | telnet presets, applied settings, dual baselines, CC guide | none | `docs/troubleshooting/TSR-0115-version-seven-preset-load-adjustments.md` |
| TSR-0114 | Telnet Replacement During Shutdown | Monitoring | 2026-10-28 | telnet registration, reconnect, shutdown cleanup | ADR-0325 | `docs/troubleshooting/TSR-0114-telnet-replacement-during-shutdown.md` |
| TSR-0113 | Telnet Station Diagnostics Contention | Monitoring | 2026-10-28 | telnet diagnostics, shutdown, rejection cleanup | ADR-0326 | `docs/troubleshooting/TSR-0113-telnet-station-diagnostics-contention.md` |
| TSR-0112 | Full Telnet Server Stripe Wait | Monitoring | 2026-10-28 | telnet admission, session ceiling, configuration handoff | ADR-0325 | `docs/troubleshooting/TSR-0112-full-session-stripe-wait.md` |
| TSR-0111 | Bulletin History Recovery and Display | Monitoring | 2026-10-28 | WWV/WCY, snapshot recovery, login display | ADR-0324 | `docs/troubleshooting/TSR-0111-bulletin-history-recovery-and-display.md` |
| TSR-0110 | Boolean DXCC Prefix Input | Resolved | 2026-10-23 | canonical labels, human/YAML preparation, numeric persistence | ADR-0321 | `docs/troubleshooting/TSR-0110-boolean-dxcc-prefix-input.md` |
| TSR-0109 | YAML Rule Edits Lose Partial NEARBY Geometry | Resolved | 2026-10-22 | YAML rules, NEARBY runtime cells, partial geometry | none | `docs/troubleshooting/TSR-0109-yaml-rule-edits-partial-nearby-geometry.md` |
| TSR-0108 | ULS Cancellation Fixture Deadline | Resolved | 2026-10-22 | progress cancellation, race fixture deadline, rollback | none | `docs/troubleshooting/TSR-0108-uls-cancellation-fixture-deadline.md` |
| TSR-0107 | Short Wait Clock Domains | Resolved | 2026-10-22 | Windows QPC, Go sleep, strict clock-test stimulus | none | `docs/troubleshooting/TSR-0107-short-wait-clock-domains.md` |
| TSR-0106 | Log Rotation Test Retention | Resolved | 2026-10-22 | deterministic logging fixtures, asynchronous retention | none | `docs/troubleshooting/TSR-0106-log-rotation-test-retention.md` |
| TSR-0105 | Old Profile Login Upgrade | Resolved | 2026-10-21 | Boolean reset, settings preservation, shared presets, login | ADR-0318 | `docs/troubleshooting/TSR-0105-old-profile-login-upgrade.md` |
| TSR-0104 | YAML Capability Operator Quoting | Resolved | 2026-10-21 | Boolean MVP, schema-5 discovery, PyYAML interoperability | none | `docs/troubleshooting/TSR-0104-yaml-capability-operator-quoting.md` |
| TSR-0103 | Checkout Paths and Native Test Containment | Monitoring | 2026-10-19 | ordinary fixtures, Windows native membership, owner loss and retirement | ADR-0314 | `docs/troubleshooting/TSR-0103-checkout-paths-and-native-test-containment.md` |
| TSR-0101 | Replay Deadline Scheduling | Monitoring | 2026-10-16 | chronological samples/holds, skipped traffic, deferred deadlines, EOF | none | `docs/troubleshooting/TSR-0101-replay-deadline-scheduling.md` |
| TSR-0100 | Live Cache Qualification | Open | 2026-10-15 | rejected live indexes, delay updates, dense expiry, correctness-only extraction | ADR-0310 | `docs/troubleshooting/TSR-0100-live-cache-qualification.md` |
| TSR-0099 | Global Heap Counter Observers | Monitoring | 2026-10-15 | S7 retained heap, asynchronous runtime activity, unattributed update allocation | ADR-0309 | `docs/troubleshooting/TSR-0099-global-heap-counter-observers.md` |
| TSR-0098 | Benchmark Completion Evidence | Resolved | 2026-10-15 | chatty Go benchmark output, native empty output, frozen observation adoption | none | `docs/troubleshooting/TSR-0098-benchmark-completion-evidence.md` |
| TSR-0097 | Path Sharding Measurement Clock | Monitoring | 2026-10-15 | Windows QPC observer cost, benchmark lifetime, repeatability, owner-accepted S4 performance exception | ADR-0306 | `docs/troubleshooting/TSR-0097-path-sharding-measurement-clock.md` |
| TSR-0096 | JSON Forecast Payload Retention | Resolved | 2026-10-14 | decoded slice capacity, live-cache retained heap, paired memory oracle | ADR-0304 | `docs/troubleshooting/TSR-0096-json-forecast-payload-retention.md` |
| TSR-0095 | Call Correction Evidence, Admission and Licensing | Monitoring | 2026-10-14 | dissent, raw ties, primary admission, activity expiry, replacement/replay authority | ADR-0302 | `docs/troubleshooting/TSR-0095-call-correction-evidence-admission-and-licensing.md` |
| TSR-0094 | Path Median Speed Retention | Monitoring | 2026-10-14 | exact median CPU, failed retention, candidate restored for cluster profiling | none | `docs/troubleshooting/TSR-0094-path-median-speed-retention.md` |
| TSR-0093 | Path Median and Snapshot Recovery | Resolved | 2026-10-13 | exact p50, repeated modern snapshots, contradictory variance | ADR-0301 | `docs/troubleshooting/TSR-0093-path-median-and-snapshot-recovery.md` |
| TSR-0092 | Path Timestamp Accounting | Resolved | 2026-10-13 | late reports, binary32 usability, common sampling reference | ADR-0300 | `docs/troubleshooting/TSR-0092-path-timestamp-accounting.md` |
| TSR-0091 | Resolver Zero Support Basis | Monitoring | 2026-10-12 | zero numerator/denominator, decoder neutrality, retained basis | ADR-0298 | `docs/troubleshooting/TSR-0091-resolver-zero-support-basis.md` |
| TSR-0090 | Accepted Observation Learning Boundary | Monitoring | 2026-10-11 | learning before output gates, eligible occurrence oracle, shutdown dispositions | ADR-0297 | `docs/troubleshooting/TSR-0090-accepted-observation-learning-boundary.md` |
| TSR-0089 | Legacy History Clock and Capacity | Monitoring | 2026-10-11 | future admission, actual-owner capacity, replay cleanup clock | ADR-0296 | `docs/troubleshooting/TSR-0089-legacy-history-clock-and-capacity.md` |
| TSR-0088 | Stabilizer Selected Loss Propagation | Monitoring | 2026-10-11 | selected neighborhood loss, initial/retry/temporal stabilization | none | `docs/troubleshooting/TSR-0088-stabilizer-selected-loss-propagation.md` |
| TSR-0087 | Family Display Admission Authority | Monitoring | 2026-10-11 | fresh family shares, admitted FAST/MED/SLOW history, queue refusal | ADR-0295 | `docs/troubleshooting/TSR-0087-family-display-admission-authority.md` |
| TSR-0086 | Family Delivery Destination Isolation | Monitoring | 2026-10-11 | family telnet gates, archive/peer/history admission | none | `docs/troubleshooting/TSR-0086-family-delivery-destination-isolation.md` |
| TSR-0085 | Temporal Event Key Retirement | Monitoring | 2026-10-11 | temporal request/event ownership, active-key capacity, delivery | none | `docs/troubleshooting/TSR-0085-temporal-event-key-retirement.md` |
| TSR-0084 | Profiling Controller Lifetime | Monitoring | 2026-10-11 | local profiling, PowerShell process lifecycle, pprof captures | ADR-0294 | `docs/troubleshooting/TSR-0084-profiling-controller-lifetime.md` |
| TSR-0083 | Rejected Correction Confidence Attribution | Monitoring | 2026-10-11 | resolver confidence, rejected correction, delivered percentage | none | `docs/troubleshooting/TSR-0083-rejected-correction-confidence-attribution.md` |
| TSR-0082 | FT Expired Burst Admission | Monitoring | 2026-10-11 | FT confidence, expiry, delivered glyphs | ADR-0283 | `docs/troubleshooting/TSR-0082-ft-expired-burst-admission.md` |
| TSR-0081 | Temporal Saved Authority | Monitoring | 2026-10-10 | temporal, fresh release, delivered correction | ADR-0282 | `docs/troubleshooting/TSR-0081-temporal-saved-authority.md` |
| TSR-0080 | Archive Shared Snapshot Normalization | Monitoring | 2026-10-10 | archive, spot, final fanout, peer | ADR-0281 | `docs/troubleshooting/TSR-0080-archive-shared-snapshot-normalization.md` |
| TSR-0079 | Resolver Receiver Accounting | Monitoring | 2026-10-10 | resolver, receiver union, delivered confidence | ADR-0280 | `docs/troubleshooting/TSR-0079-resolver-receiver-accounting.md` |
| TSR-0078 | Custom SCP Stale Deletion and Close | Resolved | 2026-10-10 | custom_scp, cleanup, persistence, shutdown | ADR-0279 | `docs/troubleshooting/TSR-0078-custom-scp-stale-deletion-and-close.md` |
| TSR-0077 | Peer Probe Retirement | Monitoring | 2026-10-10 | peerpoc, phase deadlines, timestamps, writer and keeper ownership | ADR-0278 | `docs/troubleshooting/TSR-0077-peer-probe-retirement.md` |
| TSR-0076 | Diagnostic Wrapper Settings and Status | Monitoring | 2026-10-10 | diagnostic startup wrapper, GC precedence and native child status | none | `docs/troubleshooting/TSR-0076-diagnostic-wrapper-settings-and-status.md` |
| TSR-0075 | Historical Analysis Claims and Failures | Monitoring | 2026-10-10 | historical decision readers, classification and report claims | ADR-0277 | `docs/troubleshooting/TSR-0075-historical-analysis-claims-and-failures.md` |
| TSR-0074 | Producer Clock for Diagnostic Tests | Monitoring | 2026-10-10 | peer diagnostic timing tests | none | `docs/troubleshooting/TSR-0074-producer-clock-for-diagnostic-tests.md` |
| TSR-0073 | Operator Utility Exit Outcomes | Monitoring | 2026-10-10 | operator tools, failure feedback and partial output | none | `docs/troubleshooting/TSR-0073-operator-utility-exit-outcomes.md` |
| TSR-0072 | Sunspot Watcher Outcomes | Monitoring | 2026-10-10 | sunspot watcher, one-shot outcomes and retries | none | `docs/troubleshooting/TSR-0072-sunspot-watcher-outcomes.md` |
| TSR-0071 | Root Executable Argument Admission | Monitoring | 2026-10-10 | root CLI, help, version precedence and startup | none | `docs/troubleshooting/TSR-0071-root-executable-argument-admission.md` |
| TSR-0070 | Toxicity Positive Duration Admission | Monitoring | 2026-10-10 | toxicity, optional YAML, defaults and numeric units | ADR-0276 | `docs/troubleshooting/TSR-0070-toxicity-positive-duration-admission.md` |
| TSR-0069 | Output Pipeline Retirement | Monitoring | 2026-10-10 | runtime output, grace, held work and released fanout | ADR-0275 | `docs/troubleshooting/TSR-0069-output-pipeline-retirement.md` |
| TSR-0068 | Classifier Terminal Retirement | Monitoring | 2026-10-10 | toxicity lifecycle, queued references and HTTP cancellation | ADR-0274 | `docs/troubleshooting/TSR-0068-classifier-terminal-retirement.md` |
| TSR-0067 | SHOW HOLD Token Recognition | Monitoring | 2026-10-10 | telnet read-pause control, token parsing and status | none | `docs/troubleshooting/TSR-0067-show-hold-token-recognition.md` |
| TSR-0066 | Command Discovery Wording | Monitoring | 2026-10-10 | filter usage, HELP, DX admission and command recipes | none | `docs/troubleshooting/TSR-0066-command-discovery-wording.md` |
| TSR-0065 | HELP Routing And Alias Coverage | Monitoring | 2026-10-10 | commands HELP routing, telnet dispatch aliases and taxonomy | none | `docs/troubleshooting/TSR-0065-help-routing-alias-coverage.md` |
| TSR-0064 | CC HELP Category Grammar | Monitoring | 2026-10-10 | commands HELP, telnet filter categories and advertised forms | none | `docs/troubleshooting/TSR-0064-cc-help-category-grammar.md` |
| TSR-0063 | History COMMENT Alias Boundary | Monitoring | 2026-10-10 | commands, telnet reader, history selections and continuation | ADR-0273 | `docs/troubleshooting/TSR-0063-history-comment-alias-boundary.md` |
| TSR-0062 | Taxonomy Human Input Alphabet | Monitoring | 2026-10-09 | telnet reader, configured MODE/EVENT names and aliases, input restrictions | none | `docs/troubleshooting/TSR-0062-taxonomy-human-input-alphabet.md` |
| TSR-0061 | SOLAR Availability And Outcomes | Monitoring | 2026-10-09 | solar summaries, command feedback, saved/effective cadence | none | `docs/troubleshooting/TSR-0061-solar-availability-and-outcomes.md` |
| TSR-0060 | DEDUPE Configured And Effective Readback | Monitoring | 2026-10-09 | telnet, DEDUPE, stored settings, effective lanes, bounded readback | none | `docs/troubleshooting/TSR-0060-dedupe-configured-effective-readback.md` |
| TSR-0059 | Fixed Setting Argument Arity | Monitoring | 2026-10-09 | telnet settings, diagnostic mode, scheduling, argument admission | none | `docs/troubleshooting/TSR-0059-fixed-setting-argument-arity.md` |
| TSR-0058 | DXCC Lookup And Logout Argument Arity | Monitoring | 2026-10-09 | commands, DXCC lookup, logout aliases, connection usability | none | `docs/troubleshooting/TSR-0058-dxcc-logout-arity.md` |
| TSR-0057 | Filter Argument Tails Lost During Normalization | Monitoring | 2026-10-09 | telnet, CC aliases, flags, toggles, raw arguments | none | `docs/troubleshooting/TSR-0057-filter-argument-tail-normalization.md` |
| TSR-0056 | Human Callsign Pattern Admission | Monitoring | 2026-10-09 | telnet, callsign filters, syntax, machine validation | none | `docs/troubleshooting/TSR-0056-human-callsign-pattern-admission.md` |
| TSR-0055 | GRID Prefix Acceptance And Mapping Feedback | Monitoring | 2026-10-09 | telnet, GRID, syntax, mapping availability, NEARBY | none | `docs/troubleshooting/TSR-0055-grid-prefix-and-mapping-feedback.md` |
| TSR-0054 | NEARBY Opposite Endpoint Veto | Monitoring | 2026-10-09 | filter, telnet, NEARBY, endpoint cells, history | none | `docs/troubleshooting/TSR-0054-nearby-opposite-endpoint-veto.md` |
| TSR-0053 | MODE Delta Became A Whitelist Transition | Monitoring | 2026-10-09 | filter, telnet, MODE, feedback, marked reload | ADR-0272 | `docs/troubleshooting/TSR-0053-mode-delta-whitelist-transition.md` |
| TSR-0052 | Stored YAML Schema Allocation | Monitoring | 2026-10-09 | filter, YAML, schema validation, allocation, resource admission | ADR-0270 | `docs/troubleshooting/TSR-0052-stored-yaml-schema-allocation.md` |
| TSR-0051 | Stored YAML Alias Compatibility | Monitoring | 2026-10-09 | filter, YAML, aliases, merges, persistence | ADR-0267 | `docs/troubleshooting/TSR-0051-stored-yaml-alias-compatibility.md` |
| TSR-0050 | Human Persistence Feedback | Monitoring | 2026-10-09 | telnet, filter, dialect, persistence | none | `docs/troubleshooting/TSR-0050-human-persistence-feedback.md` |
| TSR-0049 | NOFILTER Restored NEARBY Restrictions | Monitoring | 2026-10-09 | filter, telnet, reset, snapshot | none | `docs/troubleshooting/TSR-0049-nofilter-nearby-restoration.md` |
| TSR-0048 | Rejected Human Line Tail Dispatch | Monitoring | 2026-10-09 | telnet, input, protocol, lifecycle | ADR-0266 | `docs/troubleshooting/TSR-0048-rejected-human-line-tail-dispatch.md` |
| TSR-0047 | History Mode Alias Clause Collision | Monitoring | 2026-10-08 | commands, telnet, history parser | ADR-0263 | `docs/troubleshooting/TSR-0047-history-mode-alias-clause-collision.md` |
| TSR-0046 | Comment Matching CPU And History Input | Monitoring | 2026-10-08 | filter, commands, telnet, peer | none | `docs/troubleshooting/TSR-0046-comment-matching-cpu-and-history-input.md` |
| TSR-0045 | CCCluster Outbound Handshake | Monitoring | 2026-10-08 | peer, ccluster, handshake, PC20, PC51 | ADR-0260 | `docs/troubleshooting/TSR-0045-cccluster-outbound-handshake.md` |
| TSR-0044 | Support Agent Token Mismatch | Monitoring | 2026-10-07 | customgpt, deployment, admission | ADR-0257 | `docs/troubleshooting/TSR-0044-support-agent-token-mismatch.md` |
| TSR-0043 | Support Search Action Limit | Monitoring | 2026-10-07 | customgpt, search, actions, response-budget | ADR-0256 | `docs/troubleshooting/TSR-0043-support-search-action-limit.md` |
| TSR-0042 | Short Portable License Identity | Resolved | 2026-10-07 | uls, telnet, runtime, license, portable, allowlist | none | `docs/troubleshooting/TSR-0042-short-portable-license-identity.md` |
| TSR-0041 | Exact-Call History And Archive Scan Cap | Monitoring | 2026-10-06 | commands, telnet, archive, pagination, lifecycle | ADR-0251 | `docs/troubleshooting/TSR-0041-exact-call-history-and-scan-cap.md` |
| TSR-0040 | Release Preflight and Output Safety | Monitoring | 2026-10-03 | release, PowerShell, Git, CRLF, ownership, CGO, Application Control | ADR-0242 | `docs/troubleshooting/TSR-0040-release-preflight-and-output-safety.md` |
| TSR-0039 | Peer Normalized Relay, Date Admission and Telnet Framing | Monitoring | 2026-10-04 | peer, protocol, relay, date, admission, Telnet, framing | ADR-0239, ADR-0240, ADR-0241 | `docs/troubleshooting/TSR-0039-peer-normalized-relay-and-telnet-iac.md` |
| TSR-0038 | Lint Analyzer Toolchain Compatibility | Resolved | 2026-10-03 | development, lint, Go toolchain | ADR-0250 | `docs/troubleshooting/TSR-0038-lint-analyzer-toolchain-compatibility.md` |
| TSR-0037 | Peer Session Cancellation Publication | Resolved | 2026-10-03 | peer, cancellation, lifecycle, race, ownership | none | `docs/troubleshooting/TSR-0037-peer-session-cancellation-publication.md` |
| TSR-0036 | Spot Collisions and Peer Ownership | Monitoring | 2026-10-02 | dedup, peer, diagnostics, persistence | ADR-0234, ADR-0235 | `docs/troubleshooting/TSR-0036-spot-collisions-and-peer-ownership.md` |
| TSR-0035 | PC92 Qualification Accounting | Monitoring | 2026-10-01 | peer, telnet, allocation, qualification | ADR-0230, ADR-0231, ADR-0232 | `docs/troubleshooting/TSR-0035-pc92-qualification-accounting.md` |
| TSR-0034 | Host-Dependent Code Map Freshness | Monitoring | 2026-07-12 | workflow, codemap, CI, portability | ADR-0229 | `docs/troubleshooting/TSR-0034-host-dependent-code-map-freshness.md` |
| TSR-0033 | Fable Workflow Checker CRLF Self-Inconsistency | Resolved | 2026-07-11 | workflow, checker, Fable, CRLF | none | `docs/troubleshooting/TSR-0033-fable-workflow-checker-crlf-self-inconsistency.md` |
| TSR-0032 | Single Human Upstream Telnet Config | Resolved | 2026-07-10 | config, rbn, ingest, dashboard, lifecycle, operations | ADR-0218 | `docs/troubleshooting/TSR-0032-single-human-upstream-telnet-config.md` |
| TSR-0031 | RBN Startup Retry And Console Liveness | Resolved | 2026-06-16 | rbn, ingest, dashboard, lifecycle, operations | ADR-0181 | `docs/troubleshooting/TSR-0031-rbn-startup-retry-and-console-liveness.md` |
| TSR-0030 | VOACAP Runtime Output File Retention | Resolved | 2026-06-16 | voacap, pathreliability, file lifecycle, operations | ADR-0180 | `docs/troubleshooting/TSR-0030-voacap-runtime-output-file-retention.md` |
| TSR-0029 | H3-Backed Tests Skipped From Package CWD | Resolved | 2026-06-10 | pathreliability, telnet, filter, tests | - | `docs/troubleshooting/TSR-0029-h3-backed-tests-skipped-from-package-cwd.md` |
| TSR-0028 | VOACAP Fallback Current-Hour Miss | Resolved | 2026-06-09 | voacap, pathreliability, propagation logs | ADR-0164 | `docs/troubleshooting/TSR-0028-voacap-fallback-current-hour-miss.md` |
| TSR-0027 | Support-Agent Shallow Answers | Resolved | 2026-06-07 | customgpt, supportability, actions, operations | ADR-0154 | `docs/troubleshooting/TSR-0027-support-agent-shallow-answers.md` |
| TSR-0026 | Archive Cleanup Scan CPU Spikes | Resolved | 2026-06-06 | archive, Pebble, hot path, profiling | ADR-0151 | `docs/troubleshooting/TSR-0026-archive-cleanup-scan-cpu-spikes.md` |
| TSR-0025 | P50 Merge CPU And Heap Pressure | Resolved | 2026-06-04 | pathreliability, retained state, hot path, profiling | ADR-0139 | `docs/troubleshooting/TSR-0025-p50-merge-cpu-and-heap-pressure.md` |
| TSR-0024 | Custom SCP Test Time Horizon | Resolved | 2026-05-23 | spot, custom_scp, tests | ADR-0136 | `docs/troubleshooting/TSR-0024-custom-scp-test-time-horizon.md` |
| TSR-0023 | Path Capped Count Gate Overload | Resolved | 2026-05-11 | pathreliability, config, telnet diagnostics, propagation logs | ADR-0134 | `docs/troubleshooting/TSR-0023-path-capped-count-gate-overload.md` |
| TSR-0022 | Path Receiver Cap Lifetime Count | Resolved | 2026-05-10 | pathreliability, retained state | ADR-0130 | `docs/troubleshooting/TSR-0022-path-receiver-cap-lifetime-count.md` |
| TSR-0021 | Command-Like Login CTY Admission | Resolved | 2026-05-04 | spot, CTY, telnet, ingest, peer, replay | ADR-0110 | `docs/troubleshooting/TSR-0021-command-like-login-cty-admission.md` |
| TSR-0002 | Per-Spot Call Correction Split-Evidence Ambiguity and Quality Penalty Reinforcement | Resolved | 2026-02-23 | spot/correction, main/telnet fan-out | ADR-0021 | `docs/troubleshooting/TSR-0002-call-correction-ambiguity-and-quality-penalty.md` |
| TSR-0003 | Phase 2 Signal Resolver Shadow-Mode Design and Validation Plan | Open | 2026-02-23 | spot/correction, main output pipeline | ADR-0022 | `docs/troubleshooting/TSR-0003-phase2-signal-resolver-shadow-design.md` |
| TSR-0004 | Resolver Primary Switchover Mode and Rollback Contract | Resolved | 2026-02-25 | main output pipeline, spot/correction, config | ADR-0026 | `docs/troubleshooting/TSR-0004-resolver-primary-switchover-mode.md` |
| TSR-0005 | Resolver-Primary Recall Gap on Truncation Families and Overstated V Glyph in Contested States | Resolved | 2026-02-26 | main output pipeline, spot/correction | ADR-0032 | `docs/troubleshooting/TSR-0005-resolver-primary-family-recall-and-contested-glyph.md` |
| TSR-0006 | Resolver Neighborhood Competition and Contested Edit-Neighbor Rails | Resolved | 2026-02-26 | main output pipeline, correctionflow, telnet suppression, replay, config | ADR-0033 | `docs/troubleshooting/TSR-0006-resolver-neighborhood-and-edit-neighbor-contested-rails.md` |
| TSR-0007 | Resolver-Primary One-Short Misses and Conservative Recent +1 Corroborator Rail | Resolved | 2026-02-26 | main output pipeline, spot/correction, correctionflow, replay, config | ADR-0034 | `docs/troubleshooting/TSR-0007-resolver-recent-plus1-corroborator-rails.md` |
| TSR-0008 | Resolver Neighborhood Forced-Split Regression From Unrelated Adjacent Buckets | Resolved | 2026-02-26 | internal/correctionflow, main output pipeline, replay, config | ADR-0035 | `docs/troubleshooting/TSR-0008-resolver-neighborhood-unrelated-adjacent-split-regression.md` |
| TSR-0009 | Resolver Reliability/Confusion Parity Gap and Winner Tie-Break Integration | Resolved | 2026-02-26 | main output pipeline, cmd/rbn_replay, cmd/callcorr_reveng_rebuilt, internal/correctionflow, spot/signal_resolver | ADR-0036 | `docs/troubleshooting/TSR-0009-resolver-reliability-confusion-parity-gap.md` |
| TSR-0010 | Stabilizer Delaying V Glyph Spots Against Intended Delay Eligibility | Resolved | 2026-03-01 | internal/correctionflow stabilizer policy, main/replay parity, docs | ADR-0046 | `docs/troubleshooting/TSR-0010-stabilizer-v-glyph-delay-eligibility.md` |
| TSR-0011 | Peering Enabled Flag Overridden by Host/Port Auto-Enable | Resolved | 2026-03-03 | config, peer | ADR-0047 | `docs/troubleshooting/TSR-0011-peering-enabled-flag-override.md` |
| TSR-0012 | PC92 Hop Suffix Amplification and Overlong Diagnostics Gap | Resolved | 2026-03-05 | peer/protocol, peer/manager, peer/reader | ADR-0050 | `docs/troubleshooting/TSR-0012-pc92-hop-suffix-amplification-and-overlong-gap.md` |
| TSR-0013 | FT2 Mode Token and Operator-Surface Gap | Resolved | 2026-03-27 | spot, pskreporter, filter, telnet, commands, docs | ADR-0055 | `docs/troubleshooting/TSR-0013-ft2-mode-token-and-operator-surface-gap.md` |
| TSR-0014 | Local Self-Spot Delay and Confidence Semantics | Resolved | 2026-03-27 | commands, main output pipeline, telnet, custom_scp, docs | ADR-0056 | `docs/troubleshooting/TSR-0014-local-self-spot-delay-and-confidence.md` |
| TSR-0015 | PSKReporter FT Frequency Semantic Mismatch | Resolved | 2026-04-08 | pskreporter ingest, spot, archive, mode inference, FT confidence | ADR-0058 | `docs/troubleshooting/TSR-0015-pskreporter-ft-frequency-semantic-mismatch.md` |
| TSR-0016 | FT Confidence Arrival Window Misses Live Corroboration | Superseded | 2026-04-08 | main output pipeline, FT confidence, docs | ADR-0059 | `docs/troubleshooting/TSR-0016-ft-confidence-arrival-window-misses-live-corroboration.md` |
| TSR-0017 | FT Confidence Slot Anchors Still Split Live Corroboration | Resolved | 2026-04-08 | main output pipeline, FT confidence, stats, docs | ADR-0060 | `docs/troubleshooting/TSR-0017-ft-confidence-slot-anchor-fragmentation.md` |
| TSR-0018 | Peer Bulletin Duplicate Fanout | Resolved | 2026-04-19 | peer, telnet fan-out, config | ADR-0063 | `docs/troubleshooting/TSR-0018-peer-bulletin-duplicate-fanout.md` |
| TSR-0019 | MODE UNKNOWN Filter Feedback | Resolved | 2026-04-22 | filter, telnet, docs | - | `docs/troubleshooting/TSR-0019-mode-unknown-filter-feedback.md` |
| TSR-0020 | RBN Mode Column Confusion | Resolved | 2026-04-26 | rbn, parser, replay, call correction | ADR-0087 | `docs/troubleshooting/TSR-0020-rbn-mode-column-confusion.md` |

TSR-0035 v14 follow-up: controlled retry service, Flush-event ordering, startup/global-gate serialization and lifetime-owned retry timer backing; see [TSR-0035](troubleshooting/TSR-0035-pc92-qualification-accounting.md).
