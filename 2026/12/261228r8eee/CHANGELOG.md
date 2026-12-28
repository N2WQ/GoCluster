# GoCluster 261228r8eee — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261226r2a41 to 261228r8eee

Delayed spots no longer hide recent filter matches · Preserve Custom SCP eviction across restarts · Portable calls and beacons use exact CTY records

## Before you upgrade

- **Required** — Portable calls and beacons use exact CTY records. Restart with the updated binary and verify that the active CTY file contains the expected calls.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Server

- **Preserve Custom SCP eviction across restarts** — Custom SCP removes a pending receiver report when the same portable spot evicts its observation group. Restarting a full store could restore an evicted portable call and displace the base call. The fix prevents new mismatches of this kind and leaves existing database contents in place.
- **Portable calls and beacons use exact CTY records** — GoCluster uses the published country, zones and location for an exact portable callsign or beacon. A short segment could select the wrong country, and stripping /B could hide a beacon location. Country filters and manual spot limits can change for affected calls. Previously stored grid estimates remain in place.
- **Missing signal reports no longer defeat duplicate suppression** — A repeat without SNR can no longer displace a negative report by appearing stronger. A missing signal report could be mistaken for a real zero and allow extra repeats. Valid frequency changes without SNR still pass when allowed and use one change.

## Web console

- **Delayed spots no longer hide recent filter matches** — The Rules preview counts the latest 4,000 eligible arrivals and tells you when more qualify. One delayed spot could make recent matches disappear from the preview as soon as it expired. Live and Replay exclude future spots and spots exactly 15 minutes old. The node still applies the same filters.

## Internal engineering

- **More reliable CW retention allocation checks** — The test compares batches of CW decisions and verifies that frequency retention runs. Cache variation in race builds could look like an extra allocation on every decision.

## Technical references

- Delayed spots no longer hide recent filter matches — [ADR-0458](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0458-filter-preview-window.md) · [TSR-0171](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/troubleshooting/TSR-0171-filter-preview-arrival-order.md)
- Preserve Custom SCP eviction across restarts — [ADR-0279](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0279-custom-scp-cleanup-and-database-ownership.md) · [ADR-0358](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0358-custom-scp-capacity-index.md) · [ADR-0381](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0381-custom-scp-refresh-cooldown-and-pebble-batching.md) · [ADR-0445](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0445-custom-scp-replay-clock.md) · [TSR-0172](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/troubleshooting/TSR-0172-custom-scp-same-batch-eviction.md)
- More reliable CW retention allocation checks — [ADR-0446](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0446-replay-live-cw-retention.md) · [TSR-0170](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/troubleshooting/TSR-0170-cw-retention-allocation-sampling.md)
- Portable calls and beacons use exact CTY records — [ADR-0340](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0340-cty-grid-authority.md) · [ADR-0457](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0457-portable-cty-exceptions.md) · [TSR-0168](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/troubleshooting/TSR-0168-portable-cty-exceptions.md)
- Missing signal reports no longer defeat duplicate suppression — [ADR-0334](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0334-frequency-change-aware-secondary-dedupe.md) · [ADR-0435](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/decisions/ADR-0435-secondary-frequency-changes-on.md) · [TSR-0169](https://github.com/N2WQ/GoCluster/blob/758db026f1689361d83c0658440b36a3a8938eee/docs/troubleshooting/TSR-0169-missing-snr-dedupe.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/b99cc0f5e91ef65313a66ea8fe0f1682c35f2a41...758db026f1689361d83c0658440b36a3a8938eee)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: b99cc0f5e91ef65313a66ea8fe0f1682c35f2a41
- Candidate commit: 758db026f1689361d83c0658440b36a3a8938eee
- Built: 2026-12-28T08:53:49Z
- History parent: 8067cbb7f5f730a5488704dc629a7ac84262d50b
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
