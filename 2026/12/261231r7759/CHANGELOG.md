# GoCluster 261231r7759 — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261230r82f2 to 261231r7759

Fewer real CW stations renamed · Website wording · Hourly SondaML forecasts now include 160m

## Before you upgrade

No required node changes identified.

- **Optional** — Fewer real CW stations renamed. To adopt both in a private pipeline.yaml, first copy data/rbn/priors/spotter_reliability_cw_near_miss.txt into place, then set call_correction.cw_established_call_enabled to true and name that file in call_correction.spotter_reliability_file_cw. Change both together, since the new scores alone looked slightly worse on ordinary days.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Server

- **Fewer real CW stations renamed** — A CW call that at least three skimmers had verified on the band in the last 12 hours is no longer renamed to a call that is clearly different from it. CW skimmers are also scored only by their one-letter misses, so far fewer are ignored. In a contest weekend that played no part in the design, renames of real stations fell from 2,233 to 563 spots while more miscopied calls were fixed. Kept calls often show P or ? and can wait up to 60 seconds in the stabilizer. Private settings behave as before until edited. The earlier CW score file still ships. Support-agent docs impact: Required.
- **Hourly SondaML forecasts now include 160m** — SHOW PROP lists 160m first. Try SHOW PROP JO22 160m FT8 or open a 160m spot in the console. The model supports 160m but the command previously rejected the band. No configuration change is needed. Live ratings stay the same. The extra row can trigger a Telnet reading pause on custom grids. Type RESUME to continue. Path Predictions counts 160m forecasts. Distant signals can be stronger than predicted.

## Website

- **Website wording** — Revised site wording to make guidance easier to follow.

## Configuration

- `pipeline.yaml` · `call_correction.cw_established_call_enabled` — added. Shipped enabled. If omitted, disabled. Activation — restart.
- `pipeline.yaml` · `call_correction.spotter_reliability_file_cw` — changed. Shipped data/rbn/priors/spotter_reliability_cw_near_miss.txt. If omitted, general table used for CW. Activation — restart.
- `path_reliability.yaml` · `@text` — changed. Shipped comment only. If omitted, no effect. Activation — none.

## Internal engineering

- **Isolate archive and PC92 memory checks** — Two allocation tests run their measurements in separate processes with the same limits. Memory used by other tests could trigger a false failure.
- **Check whitespace before updating main** — The shared Git hook checks the full change being pushed to an existing main branch. New files with extra spaces or blank lines reached GitHub twice.
- **Replay trials for CW callsign corrections** — Adds replay-only options that compare a reported CW callsign with similar callsigns when a stronger unrelated station blocks the correction, and that force the established-call safeguard on. A paired scorer compares any two replay arms. Contest logs show that most missed corrections are dropped because an unrelated station leads the frequency slot. The second look exists only in replay. No server package or setting reaches it.

## Technical references

- Fewer real CW stations renamed — [ADR-0005](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0005-mode-specific-spotter-reliability.md) · [ADR-0369](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0369-cw-call-retention-shipped-defaults.md) · [ADR-0385](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0385-cw-retention-telnet-visibility.md) · [ADR-0446](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0446-replay-live-cw-retention.md) · [ADR-0447](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0447-cw-own-support-retention.md) · [ADR-0466](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0466-cw-established-call.md)
- Isolate archive and PC92 memory checks — [TSR-0176](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/troubleshooting/TSR-0176-isolated-allocation-tests.md)
- Check whitespace before updating main — [ADR-0467](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0467-main-whitespace.md) · [TSR-0175](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/troubleshooting/TSR-0175-main-whitespace.md)
- Replay trials for CW callsign corrections — [ADR-0446](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0446-replay-live-cw-retention.md) · [ADR-0447](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0447-cw-own-support-retention.md) · [ADR-0466](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0466-cw-established-call.md)
- Hourly SondaML forecasts now include 160m — [ADR-0427](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0427-show-prop-grid-and-machine-record.md) · [ADR-0453](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0453-160m-cw-sparse-blend.md) · [ADR-0464](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0464-sondaml-fr.md) · [ADR-0465](https://github.com/N2WQ/GoCluster/blob/2114d9bf796035ddab3e60da0cdbe7b3558d7759/docs/decisions/ADR-0465-sondaml-160m-outlook.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/4beb5f5f06ab211750e06ab50f6bf961953782f2...2114d9bf796035ddab3e60da0cdbe7b3558d7759)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 4beb5f5f06ab211750e06ab50f6bf961953782f2
- Candidate commit: 2114d9bf796035ddab3e60da0cdbe7b3558d7759
- Built: 2026-12-31T08:55:55Z
- History parent: b7366d161a7042e5e86c783afa0c6669bcf42029
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
