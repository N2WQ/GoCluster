# GoCluster 270101r1507 — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261231r7759 to 270101r1507

Save and restore filters and station settings · Compare bands on the spot card · Keep simultaneous PSKReporter feeds connected

## Before you upgrade

No required node changes identified.

- **Recommended** — Keep simultaneous PSKReporter feeds connected. Give each running node a distinct server.node_id in app.yaml.
- **Optional** — Compare bands on the spot card. Upgrade the node and console together to use the clock. No settings change is needed.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Server

- **Compare bands on the spot card** — The propagation clock shows the next openings to a spotted station across all supported HF bands, even those hidden by your filters. The previous strip showed only the spotted band. One uncached selection can compute up to 240 hourly predictions. Older combinations retain the single-band strip when available.
- **Keep simultaneous PSKReporter feeds connected** — Nodes with different callsigns or SSIDs can start together without displacing each other on PSKReporter. Nodes starting in the same second previously shared an MQTT client ID. The broker sees the node ID and feed start time. Two copies with the same ID starting in the same millisecond can still collide.
- **Updated country and callsign data** — Server downloads include a newer country prefix file. The source repository also has updated Canadian callsign data and no longer contains an old backup of the spotter tables. The refreshed files keep callsign lookups current.

## Web console

- **Save and restore filters and station settings** — In Live mode, open Settings or Filters and choose Backup & restore to download a YAML file or review one before restoring it. Users can keep a copy of their setup and move it to another login without editing YAML. Restore replaces both filter banks and station settings for the current login, including any logger sharing it. Check the callsign and grid and save the current setup first. Named presets and browser preferences stay unchanged.

## Internal engineering

- **Check release notes before pushing to main** — The shared Git hook checks that every unreleased change has a release note before updating main. A single missing entry can hold up later releases.
- **Narrower repository searches** — Ripgrep now skips RBN CSV files, databases, property lists and ZIP archives under data, along with the third_party directory. This keeps large data files and third-party code out of routine source searches.

## Technical references

- Save and restore filters and station settings — [ADR-0330](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0330-native-cc-banks-and-generation-seven.md) · [ADR-0376](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0376-shared-browser-telnet-profile.md)
- Check release notes before pushing to main — [ADR-0469](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0469-main-release-coverage.md) · [TSR-0178](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/troubleshooting/TSR-0178-missing-release-entry.md)
- Compare bands on the spot card — [ADR-0427](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0427-show-prop-grid-and-machine-record.md) · [ADR-0443](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0443-path-colours-follow-voacap.md) · [ADR-0465](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0465-sondaml-160m-outlook.md) · [ADR-0470](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0470-propagation-clock.md)
- Keep simultaneous PSKReporter feeds connected — [ADR-0468](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/decisions/ADR-0468-pskreporter-identity.md) · [TSR-0177](https://github.com/N2WQ/GoCluster/blob/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507/docs/troubleshooting/TSR-0177-pskreporter-identity.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/2114d9bf796035ddab3e60da0cdbe7b3558d7759...60a7a51e601165a0bc2b8e5ab1c80b7dddba1507)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 2114d9bf796035ddab3e60da0cdbe7b3558d7759
- Candidate commit: 60a7a51e601165a0bc2b8e5ab1c80b7dddba1507
- Built: 2027-01-01T08:52:11Z
- History parent: 39be19cb72448c5796e24c88df3b7b7016751d68
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
