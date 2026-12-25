# GoCluster 261225r9980 — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261223rfa70 to 261225r9980

The bandmap shows which stations were spotted in the last 3 minutes

## Before you upgrade

No required node changes identified.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Web console

- **The bandmap shows which stations were spotted in the last 3 minutes** — Bandmap stations spotted in the last 3 minutes have a bold call at full strength, older ones fade, and a button shows only the active ones. The bandmap kept stations for 15 minutes without saying clearly which were still being spotted. The header reads, for example, 18 of 43 active in place of the station count, and leaves out the frequency range where it does not fit. Rows fade 3 and 6 minutes after a spot arrives, not 2 and 6 minutes after its own time.

## Technical references

- The bandmap shows which stations were spotted in the last 3 minutes — [ADR-0454](https://github.com/N2WQ/GoCluster/blob/db04aa47706c52c14e32eace7d3d8c1f54f19980/docs/decisions/ADR-0454-active-station-bolts.md) · [ADR-0455](https://github.com/N2WQ/GoCluster/blob/db04aa47706c52c14e32eace7d3d8c1f54f19980/docs/decisions/ADR-0455-bandmap-fade-replaces-bolts.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/6deabafebddab1794fcc4f134efa587c528afa70...db04aa47706c52c14e32eace7d3d8c1f54f19980)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 6deabafebddab1794fcc4f134efa587c528afa70
- Candidate commit: db04aa47706c52c14e32eace7d3d8c1f54f19980
- Built: 2026-12-25T08:54:04Z
- History parent: e06adffce3310787bbf7f9a51f20c75adf942e34
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
