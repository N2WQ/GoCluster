# GoCluster 261126r9bcb · Changes

Retrospective · Published 2026-11-26 · From `261122r949b`

The server supports browser sessions and opt-in JSON output. Windows packages include missing startup assets.

## Before you upgrade

Use the complete Windows package to obtain required models. Keep credentials private. Review concurrent access limits if adding browser users.

## Server

Browser sessions share station profiles and session limits with Telnet. GO users can use the guarded PASS rule 0 shortcut. JSON output supports machine consumers. Telnet handles NOP and session replacements more reliably.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate and availability may differ.

## Web console

Browser users can see current connections, distance, direction and leading countries in Openings. Narrow screens retain access to controls.

## Configuration

- `runtime.yaml` adds an optional web origin. It ships disabled on loopback port 8080 with a 30-second heartbeat and 32-connection ceiling. If enabled, verify the exact hostname and tunnel configuration.
- `reputation.yaml` switches IPinfo downloads from disabled to auto. A usable `IPINFO_DOWNLOAD_TOKEN` in `file:../secrets/.env` starts updates. A missing credential leaves them idle. Explicit boolean settings still work.
- `path_reliability.yaml` contains documentation changes only.

## Internal engineering

Reduced repeated work in spot delivery, history queries and statistics. Corrected path diagnostics.

## Technical references

- Browser access — [ADR-0375](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/decisions/ADR-0375-private-browser-console-transport.md) · [ADR-0376](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/decisions/ADR-0376-shared-browser-telnet-profile.md) · [ADR-0379](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/decisions/ADR-0379-browser-replacement-and-telnet-nop.md) · [TSR-0146](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/troubleshooting/TSR-0146-session-eviction-retry-and-telnet-nop.md)
- Filters and JSON — [ADR-0373](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/decisions/ADR-0373-go-pass-rule-zero-shortcut.md) · [ADR-0374](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/decisions/ADR-0374-session-json-output.md)
- IPinfo — [ADR-0372](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/decisions/ADR-0372-ipinfo-file-credential.md) · [TSR-0142](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/troubleshooting/TSR-0142-ipinfo-startup-credential.md)
- Windows startup — [ADR-0378](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/decisions/ADR-0378-windows-release-startup-assets.md) · [TSR-0145](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/troubleshooting/TSR-0145-windows-release-models.md)
- Console layout — [ADR-0377](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/decisions/ADR-0377-browser-band-strip-filter-scope.md) · [TSR-0144](https://github.com/N2WQ/GoCluster/blob/bd27701e265cd120e96af65aa85d12ac978e9bcb/docs/troubleshooting/TSR-0144-browser-console-short-screen-controls.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/0b716ef69dbc3a9d9de26665b4728390682a949b...bd27701e265cd120e96af65aa85d12ac978e9bcb)
