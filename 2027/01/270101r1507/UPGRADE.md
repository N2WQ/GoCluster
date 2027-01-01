# GoCluster 270101r1507 — Upgrade guide

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261231r7759 to 270101r1507

## Before you upgrade

No required node changes identified.

- **Recommended** — Keep simultaneous PSKReporter feeds connected. Give each running node a distinct server.node_id in app.yaml.
- **Optional** — Compare bands on the spot card. Upgrade the node and console together to use the clock. No settings change is needed.

Back up the installation and private configuration before upgrading.

## Server

- **Compare bands on the spot card** — The propagation clock shows the next openings to a spotted station across all supported HF bands, even those hidden by your filters. The previous strip showed only the spotted band. One uncached selection can compute up to 240 hourly predictions. Older combinations retain the single-band strip when available.
- **Keep simultaneous PSKReporter feeds connected** — Nodes with different callsigns or SSIDs can start together without displacing each other on PSKReporter. Nodes starting in the same second previously shared an MQTT client ID. The broker sees the node ID and feed start time. Two copies with the same ID starting in the same millisecond can still collide.
- **Updated country and callsign data** — Server downloads include a newer country prefix file. The source repository also has updated Canadian callsign data and no longer contains an old backup of the spotter tables. The refreshed files keep callsign lookups current.

## Technical references

- Compare bands on the spot card — [ADR-0427](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0427-show-prop-grid-and-machine-record.md) · [ADR-0443](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0443-path-colours-follow-voacap.md) · [ADR-0465](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0465-sondaml-160m-outlook.md) · [ADR-0470](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0470-propagation-clock.md)
- Keep simultaneous PSKReporter feeds connected — [ADR-0468](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0468-pskreporter-identity.md) · [TSR-0177](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/troubleshooting/TSR-0177-pskreporter-identity.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/2114d9bf796035ddab3e60da0cdbe7b3558d7759...60a7a51e601165a0bc2b8e5ab1c80b7dddba1507)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 2114d9bf796035ddab3e60da0cdbe7b3558d7759
- Candidate commit: 60a7a51e601165a0bc2b8e5ab1c80b7dddba1507
- Built: 2027-01-01T08:52:11Z
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
