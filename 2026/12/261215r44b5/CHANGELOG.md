# GoCluster 261215r44b5 · Changes

Retrospective · Published 2026-12-15 · From `261214r350a`

The local Overview can show a discovered public IPv4 address. Review disclosure before upgrading.

## Before you upgrade

Discovery defaults on. Set the option to false before startup to disable these lookups and publication in this version.

## Server

Peer discovery can share the node's public address in PC92. The dashboard can show the same address.

## Configuration

`peering.yaml` adds `advertise_external_ip: true`. Discovery tries EC2 metadata and then HTTPS via ipify. The latter sees the outbound address.

## Internal engineering

Added code map freshness checks at closeout.

## Technical references

- Address discovery — [ADR-0412](https://github.com/N2WQ/GoCluster/blob/771d1b5740f7c5ccb05765bfe58b2a612a3044b5/docs/decisions/ADR-0412-public-ipv4.md)
- Documentation checks — [ADR-0413](https://github.com/N2WQ/GoCluster/blob/771d1b5740f7c5ccb05765bfe58b2a612a3044b5/docs/decisions/ADR-0413-code-map-completion.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/446bd9f4b64a20575f527c1fd91a696a8220350a...771d1b5740f7c5ccb05765bfe58b2a612a3044b5)
