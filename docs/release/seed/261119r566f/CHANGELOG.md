# GoCluster 261119r566f · Changes

Retrospective · Published 2026-11-19 · From `261016r429e`

GO and CC filters now have independent banks. Plan a filter reset and update private YAML before restarting.

## Before you upgrade

**Action required.** Stop the node and back up profiles, presets, databases, private YAML and the executable. Notify users that older filters, switches and presets reset. Shared preferences carry over. Verify both H3 tables and matching CTY data. Review the linked migration guide before cutover.

## Server

GO supports Boolean expressions and NEARBY. Telnet adds CC11, optional CW speed, band shortcuts and plain NEXT for history. Users can page WWV and WCY bulletins. Skimmer and peer handling, locator and callsign matching, PSKReporter recovery and flood accounting have been corrected. Custom SCP can evict entries without a full scan. Its legacy max_db_bytes setting does not limit disk use.

## Configuration

- `runtime.yaml` requires Telnet station and IP limits (both 10), command rate (5/s) and burst (30). Zero disables a limit or pacing, but burst must stay positive. Review shared IPs. The login budget includes registration. Review custom greetings, the new SKIMMER event and 100 ms batching.
- Add `bulletin_archive.path` in `archive.yaml` outside the spot database. Copy the complete `dedup.secondary_frequency_changes` block in `dedupe.yaml` even when off. Keep CW/RTTY tolerance at least as large as frequency averaging tolerance.
- In `path_reliability.yaml`, remove `recompute_delta_percent`, add `ssn_stale_after_seconds: 172800` and review 48-hour solar smoothing and 24-hour forecasts and cache.
- In `pipeline.yaml` the Bayes bonus ships disabled with an empty distance map. Selective rescue is optional and off when omitted. Reconcile the PSK shortcut in `spot_taxonomy.yaml`.
- `app.yaml`, `data.yaml`, `floodcontrol.yaml` and `reputation.yaml` clarify logging, grid lookup, quotas and IPinfo. Check distinct log and IPinfo paths and valid integer flood limits even for inactive rules.

## Internal engineering

Expanded integration tests, isolated Windows fixtures and introduced versioned configuration reports.

## Technical references

- Callsign capacity — [ADR-0358](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0358-custom-scp-capacity-index.md) · [TSR-0137](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/troubleshooting/TSR-0137-custom-scp-capacity-eviction-and-pebble-ownership.md)
- Migration — [Original migration guide](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/release/from-261016r429e.md) · [ADR-0330](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0330-native-cc-banks-and-generation-seven.md) · [ADR-0344](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0344-required-shared-geography.md) · [TSR-0140](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/troubleshooting/TSR-0140-interrupted-filter-upgrade-backups.md)
- Filtering and feeds — [ADR-0334](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0334-frequency-change-aware-secondary-dedupe.md) · [ADR-0353](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0353-native-reporter-quota-exemption.md) · [TSR-0133](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/troubleshooting/TSR-0133-flood-configuration-contract.md) · [ADR-0364](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0364-pskreporter-session-recovery.md) · [TSR-0141](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/troubleshooting/TSR-0141-pskreporter-startup-and-subscription-recovery.md)
- Location and downloads — [ADR-0340](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0340-cty-grid-authority.md) · [ADR-0357](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0357-ipinfo-verification-and-download-integrity.md) · [TSR-0136](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/troubleshooting/TSR-0136-ipinfo-and-download-integrity.md)
- Forecast and corrections — [ADR-0350](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0350-voacap-observation-count-input.md) · [ADR-0360](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0360-call-correction-v2-evidence-and-bounded-bonuses.md) · [ADR-0361](https://github.com/N2WQ/GoCluster/blob/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f/docs/decisions/ADR-0361-selective-current-signal-call-rescue.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/ed70a91b83d75f66c06c06549c9b4d442d26429e...d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f)
