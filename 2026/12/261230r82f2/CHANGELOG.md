# GoCluster 261230r82f2 — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261229rc97a to 261230r82f2

Release license files after a slow lookup · Copies of a spot from several peers count once · SondaML FR propagation ratings

## Before you upgrade

No required node changes identified.

- **Recommended** — SondaML FR propagation ratings. Check the startup model policy after upgrading and monitor weak signals and 160 m CW.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Server

- **Release license files after a slow lookup** — A US or Canadian license lookup that takes longer than five seconds no longer leaves the license file open. On Windows an open file could block every later license refresh until the node restarted. Lookup answers, limits, retries and log messages stay the same.
- **Copies of a spot from several peers count once** — When several peers deliver the same spot, it now uses one of the spotter's 12 spots a minute instead of one for every copy. On a node with many peers, copies used up the allowance and later spots from the same operator were blocked. Spots that were blocked because of copies can now pass. Limits on the reported IP address, origin node and spotted station still count every copy. The console, system log and flood event log show how many copies were free.
- **SondaML FR propagation ratings** — SondaML uses FR for path ratings and SHOW PROP. The executable also includes v4.4 for paths outside FR's limits. FR estimated heard CW signals more accurately in a historical comparison. FR can rate weak signals too highly. More spots may pass PATH filters. No configuration change is needed.

## Configuration

- `floodcontrol.yaml` · `@text` — changed. Shipped comment only. If omitted, no effect. Activation — none.

## Internal engineering

- **Load tests prove that their spots arrived** — Short load tests deliver every spot again, and a load test that loses spots now says so. Flood control had been blocking nearly all generated test spots, and the reports did not say so.

## Technical references

- Release license files after a slow lookup — [ADR-0254](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0254-canadian-ised-license-and-state-reuse.md) · [ADR-0354](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0354-peer-flood-verdict-and-retirement.md) · [ADR-0460](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0460-faithful-peer-spot-forwarding.md) · [TSR-0174](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/troubleshooting/TSR-0174-license-file-left-open.md)
- Copies of a spot from several peers count once — [ADR-0062](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0062-shared-ingest-flood-control.md) · [ADR-0354](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0354-peer-flood-verdict-and-retirement.md) · [ADR-0410](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0410-shipped-flood-suppression.md) · [ADR-0425](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0425-flood-event-log.md) · [ADR-0460](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0460-faithful-peer-spot-forwarding.md) · [ADR-0462](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0462-peer-copies-share-one-flood-charge.md)
- Load tests prove that their spots arrived — [ADR-0299](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0299-test-ownership-and-current-source-qualification.md) · [ADR-0462](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0462-peer-copies-share-one-flood-charge.md) · [ADR-0463](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0463-qualification-runs-prove-delivery.md)
- SondaML FR propagation ratings — [ADR-0403](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0403-sondaml-v44-weights-cutover.md) · [ADR-0453](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0453-160m-cw-sparse-blend.md) · [ADR-0464](https://github.com/N2WQ/GoCluster/blob/4beb5f5f06ab211750e06ab50f6bf961953782f2/docs/decisions/ADR-0464-sondaml-fr.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/79e4669a3b4c48b2460d7a5276add3d75361c97a...4beb5f5f06ab211750e06ab50f6bf961953782f2)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 79e4669a3b4c48b2460d7a5276add3d75361c97a
- Candidate commit: 4beb5f5f06ab211750e06ab50f6bf961953782f2
- Built: 2026-12-30T08:55:12Z
- History parent: 799031c226d1d307d38766a4566b8baa3c0b1764
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
