# GoCluster 261220r80d2 — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261218r314b to 261220r80d2

Club Log symbols on band buttons · Open the vertical band map from Spots · One meaning per colour in the console

## Before you upgrade

No required node changes identified.

- **Recommended** — Improve DXSpider login handling. Check the direct link after reconnecting. If login is rejected, check the private peer password. No new setting is needed.
- **Recommended** — Extra propagation data for station comparisons. Before restarting with capture enabled, allow space for a second copy and restrict access to both folders.
- **Optional** — Earlier visibility of reported frequency changes. Private configurations keep their current setting. To adopt the shipped policy, set the state to "on" and restart. To restore historical suppression, set it to "off" and restart.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Server

- **Improve DXSpider login handling** — Outbound links can recognize a password prompt that shares a line with the capability banner. Previously the link could stall or start without PC92.
- **Extra propagation data for station comparisons** — Enabled propagation capture now saves a separate copy with a transmitter identifier and frequency. Operators can compare reports of the same station while existing tools keep reading the original files. The extra files use more disk space, compression time and memory. Capture stays off unless a capture directory is set.
- **Separate release news and upgrade instructions** — Each server download includes a complete changelog and a shorter upgrade guide. Operators need to identify required changes quickly when upgrading a node.
  Read UPGRADE.md before replacing your installation.
- **Earlier visibility of reported frequency changes** — The shipped configuration lets users see reported frequency changes and changes in skimmer mode sooner. Duplicate suppression could hide a move until the current window expired. Users may see more repeats. Memory use and the volume of spots in history, archives and peer feeds may increase.
- **Correct skimmer frequency corrections** — Skimmer frequency corrections now move reports toward the true frequency instead of away from it. The published correction factor was applied in the wrong direction, roughly doubling listed skimmers' frequency error. Spots from skimmers listed in the correction table shift by up to several hundred Hz toward other skimmers after upgrade.

## Web console

- **Club Log symbols on band buttons** — Each band button now shows the Club Log symbol of the best-ranked station among the spots it counts, for ranks up to 100. Rare stations were only visible after opening the right band. The symbol follows your Show/Hide rules and the 15-minute window and never keeps a hidden band on the strip.
- **Open the vertical band map from Spots** — Select one band in Spots to see the map. Old horizontal map bookmarks no longer open a separate view. This brings older bookmarks back to the supported console views.
- **One meaning per colour in the console** — Path tiles now get warmer and fuller as a path opens, Closed is a dashed outline, ? is a quiet outline while B stays red, spot rows drop the band bar and mode shows as plain text. Red meant both the best path and a busted call, and band bars and mode boxes added colour with no new meaning. Favorable is now orange instead of red, and Closed is no longer solid blue. Windows high-contrast mode keeps path levels readable.
- **Bandmap shows every station at its frequency** — The bandmap now gives busy frequency stretches more room and shortens empty ones, so CW, RTTY and SSB stations all appear at their own frequencies. On busy bands later stations were pushed far below their frequencies, so RTTY looked missing while CW was on. Bandmap rows are flatter and RTTY fits on one line. A whole-band overview strip lets you jump around the band. The segment colors, legend, Openings footer line and routine Spots footer are gone.
- **Keep the chosen continent across bands** — Changing bands in Spots keeps your continent selection. Returning to the original band refreshes its station list. Comparing bands previously cleared the selection.
- **Optionally hide quiet bands** — Tight mode gives band buttons equal widths. Quiet bands remain visible unless you hide them. This keeps the strip easier to scan without removing choices by default.

## Website

- **Website wording** — Revised site wording to make guidance easier to follow.
- **See live activity on the homepage** — The homepage now leads with a view of live signals. Visitors can see cluster activity before connecting.

## Configuration

- `dedupe.yaml` · `dedup.secondary_frequency_changes.state` — changed from "off" to "on". Shipped on. If omitted, startup fails. Activation — restart.

## Internal engineering

- **More reliable benchmark cleanup tests** — The nightly test now waits for the expected panic after checking that all four readers stopped. A test process could exit early and block release qualification.
- **Dedicated writer for release history** — Release automation uses a dedicated GitHub App to append upgrade reports to protected history. GitHub rejected the default automation identity for restricted branch updates.
- **Updated reference data** — Refreshed the Canadian callsign data and country file status to keep local reference snapshots current.
- **Test maintenance** — Updated automated checks to catch regressions.

## Technical references

- Club Log symbols on band buttons — [ADR-0437](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0437-console-stretched-band-map.md) · [ADR-0438](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0438-band-badge-club-log.md)
- Open the vertical band map from Spots — [ADR-0397](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0397-browser-band-map-visible-stations.md) · [ADR-0428](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0428-whospotsme-machine-record-and-console.md) · [ADR-0429](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0429-console-band-map-retirement.md) · [TSR-0154](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0154-browser-band-map-selection-and-stale-markers.md) · [TSR-0161](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0161-console-layout-tests.md)
- More reliable benchmark cleanup tests — [TSR-0162](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0162-benchmark-panic-exit.md)
- One meaning per colour in the console — [ADR-0439](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0439-console-colour-roles.md)
- Bandmap shows every station at its frequency — [ADR-0429](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0429-console-band-map-retirement.md) · [ADR-0437](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0437-console-stretched-band-map.md)
- Improve DXSpider login handling — [ADR-0417](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0417-dxspider-login.md) · [ADR-0431](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0431-dxspider-password.md) · [TSR-0158](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0158-dxspider-login.md)
- Extra propagation data for station comparisons — [ADR-0436](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0436-enriched-propagation-capture.md) · [TSR-0151](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0151-propagation-capture-hour-rollover.md)
- Keep the chosen continent across bands — [ADR-0430](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0430-openings-continent-focus.md) · [TSR-0147](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0147-openings-cell-focus.md) · [TSR-0161](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0161-console-layout-tests.md)
- Dedicated writer for release history — [ADR-0434](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0434-release-history-writer.md) · [TSR-0163](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0163-release-history-writer.md)
- Optionally hide quiet bands — [ADR-0377](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0377-browser-band-strip-filter-scope.md) · [ADR-0432](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0432-band-button-width-and-quiet-bands.md)
- Separate release news and upgrade instructions — [ADR-0433](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0433-release-outcomes.md)
- Earlier visibility of reported frequency changes — [ADR-0334](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0334-frequency-change-aware-secondary-dedupe.md) · [ADR-0435](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/decisions/ADR-0435-secondary-frequency-changes-on.md)
- Correct skimmer frequency corrections — [TSR-0149](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0149-receiver-reference-lookups.md) · [TSR-0164](https://github.com/N2WQ/GoCluster/blob/097000d9f46527dfb84dd16ce4ff37ebeac680d2/docs/troubleshooting/TSR-0164-skew-correction-direction.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/22a5cc0abb2d967b8542ab7c0f475f4aebe5314b...097000d9f46527dfb84dd16ce4ff37ebeac680d2)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 22a5cc0abb2d967b8542ab7c0f475f4aebe5314b
- Candidate commit: 097000d9f46527dfb84dd16ce4ff37ebeac680d2
- Built: 2026-12-20T08:54:04Z
- History parent: 9d94358a1425cda9005f3857e08e9c83715fee43
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
