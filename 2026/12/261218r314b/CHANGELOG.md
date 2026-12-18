# GoCluster 261218r314b · Changes

Retrospective · Published 2026-12-18 · From `261216r43e5`

See who reports your signal and compare propagation by hour. Operators gain detailed flood diagnostics.

## Before you upgrade

No required YAML edits. Review clients parsing SHOW PROP text. Restart after editing the optional settings.

## Server

SHOW PROP presents an hourly grid and models how space weather tends to relax. Later hours are more uncertain and cannot anticipate new storms. WHOSPOTSME provides a structured summary by country and band.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate and availability may differ.

## Web console

The console shows where you were heard. An ear marks a report from the station’s country on the same band. It does not identify the individual reporting station.

## Configuration

- `app.yaml` adds `logging.flood_events`. The supplied block enables seven days of summaries in `data/logs/flood_events`. Omission disables the log. Restrict access to callsigns and IP addresses and allow for disk usage. Disabling this log leaves flood protection intact.
- `path_reliability.yaml` adds `cw_agreement_enabled: false`. Omission also preserves the previous predictor. Leave it off pending fresh replay and live performance checks.

## Internal engineering

Package checks exercise Telnet login, build identity and logout on every target.

## Technical references

- Forecast — [ADR-0426](https://github.com/N2WQ/GoCluster/blob/22a5cc0abb2d967b8542ab7c0f475f4aebe5314b/docs/decisions/ADR-0426-show-prop-projected-space-weather.md) · [ADR-0427](https://github.com/N2WQ/GoCluster/blob/22a5cc0abb2d967b8542ab7c0f475f4aebe5314b/docs/decisions/ADR-0427-show-prop-grid-and-machine-record.md)
- Reception reports — [ADR-0428](https://github.com/N2WQ/GoCluster/blob/22a5cc0abb2d967b8542ab7c0f475f4aebe5314b/docs/decisions/ADR-0428-whospotsme-machine-record-and-console.md)
- Flood logs — [ADR-0425](https://github.com/N2WQ/GoCluster/blob/22a5cc0abb2d967b8542ab7c0f475f4aebe5314b/docs/decisions/ADR-0425-flood-event-log.md) · [TSR-0160](https://github.com/N2WQ/GoCluster/blob/22a5cc0abb2d967b8542ab7c0f475f4aebe5314b/docs/troubleshooting/TSR-0160-flood-log.md)
- CW evaluation — [ADR-0423](https://github.com/N2WQ/GoCluster/blob/22a5cc0abb2d967b8542ab7c0f475f4aebe5314b/docs/decisions/ADR-0423-cw-agreement.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/adf32f347f7b0edf634423215d582d9f5f5143e5...22a5cc0abb2d967b8542ab7c0f475f4aebe5314b)
