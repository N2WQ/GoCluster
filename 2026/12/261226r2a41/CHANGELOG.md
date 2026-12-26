# GoCluster 261226r2a41 — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261225r9980 to 261226r2a41

The console keeps retrying when a connection fails to open

## Before you upgrade

No required node changes identified.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Web console

- **The console keeps retrying when a connection fails to open** — The console schedules its next attempt without waiting for a separate sign-in check. A slow or blocked home page could stall recovery or cause a false sign-in warning. Refresh open tabs after the console update. The protected address offers a link to reopen the page if sign-in is needed. The usual eight retries still apply.

## Technical references

- The console keeps retrying when a connection fails to open — [ADR-0379](https://github.com/N2WQ/GoCluster/blob/b99cc0f5e91ef65313a66ea8fe0f1682c35f2a41/docs/decisions/ADR-0379-browser-replacement-and-telnet-nop.md) · [ADR-0456](https://github.com/N2WQ/GoCluster/blob/b99cc0f5e91ef65313a66ea8fe0f1682c35f2a41/docs/decisions/ADR-0456-browser-retry-recovery.md) · [TSR-0167](https://github.com/N2WQ/GoCluster/blob/b99cc0f5e91ef65313a66ea8fe0f1682c35f2a41/docs/troubleshooting/TSR-0167-browser-retry-stall.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/db04aa47706c52c14e32eace7d3d8c1f54f19980...b99cc0f5e91ef65313a66ea8fe0f1682c35f2a41)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: db04aa47706c52c14e32eace7d3d8c1f54f19980
- Candidate commit: b99cc0f5e91ef65313a66ea8fe0f1682c35f2a41
- Built: 2026-12-26T08:55:33Z
- History parent: af3e9814d93dba16526e44f13b6845cb86995ad6
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
