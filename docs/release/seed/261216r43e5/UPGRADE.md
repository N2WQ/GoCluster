# GoCluster 261216r43e5 · Upgrade

Retrospective · Published 2026-12-16 · From `261215r44b5`

## Before you upgrade

Select the correct platform archive. Keep your previous package and backups because older automatic releases can expire after 14 days. Review external requests to ipify and disable discovery and advertisement if unwanted.

## Server

Recent automated reports help classify modes without repeatedly reinforcing guesses. DXSpider login handling recognizes combined prompts. A standalone dashboard can discover its address without an active peer manager.

## Configuration

- Remove `digital_window_seconds`, `digital_min_corroborators`, `digital_seed_ttl_seconds` and `digital_cache_size` under `mode_inference` in `pipeline.yaml`. They warn and have no effect. The cache uses original observation age and DX with a 10 Hz bucket.
- `app.yaml`, `mode_seeds.yaml`, `path_reliability.yaml` and `peering.yaml` update comments only. The advertisement setting controls PC92 publication. Discovery inherits that setting unless `server.discover_public_ipv4` overrides it.

## Technical references

- Discovery — [ADR-0414](https://github.com/N2WQ/GoCluster/blob/adf32f347f7b0edf634423215d582d9f5f5143e5/docs/decisions/ADR-0414-console-ipv4.md)
- Mode attribution — [ADR-0418](https://github.com/N2WQ/GoCluster/blob/adf32f347f7b0edf634423215d582d9f5f5143e5/docs/decisions/ADR-0418-mode-evidence.md) · [TSR-0159](https://github.com/N2WQ/GoCluster/blob/adf32f347f7b0edf634423215d582d9f5f5143e5/docs/troubleshooting/TSR-0159-mode-evidence.md)
- Peer startup — [ADR-0417](https://github.com/N2WQ/GoCluster/blob/adf32f347f7b0edf634423215d582d9f5f5143e5/docs/decisions/ADR-0417-dxspider-login.md) · [TSR-0158](https://github.com/N2WQ/GoCluster/blob/adf32f347f7b0edf634423215d582d9f5f5143e5/docs/troubleshooting/TSR-0158-dxspider-login.md)
- Downloads — [ADR-0415](https://github.com/N2WQ/GoCluster/blob/adf32f347f7b0edf634423215d582d9f5f5143e5/docs/decisions/ADR-0415-shared-release-packaging.md) · [ADR-0416](https://github.com/N2WQ/GoCluster/blob/adf32f347f7b0edf634423215d582d9f5f5143e5/docs/decisions/ADR-0416-automatic-release.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/771d1b5740f7c5ccb05765bfe58b2a612a3044b5...adf32f347f7b0edf634423215d582d9f5f5143e5)
