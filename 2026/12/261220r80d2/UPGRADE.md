# GoCluster 261220r80d2 — Upgrade guide

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261218r314b to 261220r80d2

## Before you upgrade

No required node changes identified.

- **Recommended** — Improve DXSpider login handling. Check the direct link after reconnecting. If login is rejected, check the private peer password. No new setting is needed.
- **Recommended** — Extra propagation data for station comparisons. Before restarting with capture enabled, allow space for a second copy and restrict access to both folders.
- **Optional** — Earlier visibility of reported frequency changes. Private configurations keep their current setting. To adopt the shipped policy, set the state to "on" and restart. To restore historical suppression, set it to "off" and restart.

Back up the installation and private configuration before upgrading.

## Server

- **Improve DXSpider login handling** — Outbound links can recognize a password prompt that shares a line with the capability banner. Previously the link could stall or start without PC92.
- **Extra propagation data for station comparisons** — Enabled propagation capture now saves a separate copy with a transmitter identifier and frequency. Operators can compare reports of the same station while existing tools keep reading the original files. The extra files use more disk space, compression time and memory. Capture stays off unless a capture directory is set.
- **Separate release news and upgrade instructions** — Each server download includes a complete changelog and a shorter upgrade guide. Operators need to identify required changes quickly when upgrading a node.
  Read UPGRADE.md before replacing your installation.
- **Earlier visibility of reported frequency changes** — The shipped configuration lets users see reported frequency changes and changes in skimmer mode sooner. Duplicate suppression could hide a move until the current window expired. Users may see more repeats. Memory use and the volume of spots in history, archives and peer feeds may increase.
- **Correct skimmer frequency corrections** — Skimmer frequency corrections now move reports toward the true frequency instead of away from it. The published correction factor was applied in the wrong direction, roughly doubling listed skimmers' frequency error. Spots from skimmers listed in the correction table shift by up to several hundred Hz toward other skimmers after upgrade.

## Configuration

- `dedupe.yaml` · `dedup.secondary_frequency_changes.state` — changed from "off" to "on". Shipped on. If omitted, startup fails. Activation — restart.

## Technical references

- Improve DXSpider login handling — [ADR-0417](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0417-dxspider-login.md) · [ADR-0431](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0431-dxspider-password.md) · [TSR-0158](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0158-dxspider-login.md)
- Extra propagation data for station comparisons — [ADR-0436](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0436-enriched-propagation-capture.md) · [TSR-0151](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0151-propagation-capture-hour-rollover.md)
- Separate release news and upgrade instructions — [ADR-0433](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0433-release-outcomes.md)
- Earlier visibility of reported frequency changes — [ADR-0334](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0334-frequency-change-aware-secondary-dedupe.md) · [ADR-0435](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0435-secondary-frequency-changes-on.md)
- Correct skimmer frequency corrections — [TSR-0149](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0149-receiver-reference-lookups.md) · [TSR-0164](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0164-skew-correction-direction.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/22a5cc0abb2d967b8542ab7c0f475f4aebe5314b...097000d9f46527dfb84dd16ce4ff37ebeac680d2)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 22a5cc0abb2d967b8542ab7c0f475f4aebe5314b
- Candidate commit: 097000d9f46527dfb84dd16ce4ff37ebeac680d2
- Built: 2026-12-20T08:54:04Z
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
