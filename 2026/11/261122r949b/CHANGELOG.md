# GoCluster 261122r949b · Changes

Retrospective · Published 2026-11-22 · From `261121r74c2`

GO filters can refer to your continent or country. Two new safeguards can retain the original CW call.

## Before you upgrade

Choose whether to enable the safeguards in existing private configurations. No required migration.

## Server

Use MYCONT and MYDXCC in GO rules or ALL where a wildcard is accepted. Additional frequency separation and speed evidence can prevent a questionable CW correction.

## Configuration

`pipeline.yaml` ships `cw_frequency_separation_enabled` and `cw_burst_wpm_enabled` as true. Omitting either leaves that safeguard off. They work independently.

Changes to `archive.yaml`, `path_reliability.yaml`, `reputation.yaml`, `runtime.yaml`, `toxicity.yaml` and `toxicity_safe_gate.yaml` concern documentation only.

## Internal engineering

Expanded CW replay tests and repaired shutdown after the last toxicity classification.

## Technical references

- CW safeguards — [ADR-0368](https://github.com/N2WQ/GoCluster/blob/0b716ef69dbc3a9d9de26665b4728390682a949b/docs/decisions/ADR-0368-opt-in-cw-call-retention.md) · [ADR-0369](https://github.com/N2WQ/GoCluster/blob/0b716ef69dbc3a9d9de26665b4728390682a949b/docs/decisions/ADR-0369-cw-call-retention-shipped-defaults.md)
- Filters — [ADR-0370](https://github.com/N2WQ/GoCluster/blob/0b716ef69dbc3a9d9de26665b4728390682a949b/docs/decisions/ADR-0370-go-rule-all-wildcard.md) · [ADR-0371](https://github.com/N2WQ/GoCluster/blob/0b716ef69dbc3a9d9de26665b4728390682a949b/docs/decisions/ADR-0371-operating-geography-in-go-rules.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/6e11e5d763d68d819d6b539f4d8abf05aa6474c2...0b716ef69dbc3a9d9de26665b4728390682a949b)
