# GoCluster 261229rc97a — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261228r8eee to 261229rc97a

Peers receive DX comments exactly as typed · Inbound peers can be checked by address · What PATHSAMPLES changes

## Before you upgrade

No required node changes identified.

- **Optional** — Peers receive DX comments exactly as typed. Read the forwarding section of the operator guide before setting forward_spots to true. It stays off by default.
- **Optional** — Inbound peers can be checked by address. Review address_check entries in the peer log for a few days, then set enforce_peer_address to true.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Server

- **Peers receive DX comments exactly as typed** — DX comments reach other clusters exactly as typed, and forwarding skips spots this node rejects, unlicensed US and Canadian calls, and skimmer reports. Partners received changed comments, and forwarding passed on spots the node itself refused. A corrected spot whose typed call is unlicensed is no longer sent to peers. The console and logs gain license check totals, and the peer log reports spots lost to slow peers.
- **Inbound peers can be checked by address** — Operators can require passwordless peers to connect from their configured host, and one address can no longer fill the peer login queue. A caller could claim a partner's callsign, and unfinished logins could block other peer links. Each public address may have three unfinished peer logins. Callers that no peer record could accept are disconnected before the login prompt. Repeated peer log entries are counted once a minute.
- **What PATHSAMPLES changes** — HELP and the web controls explain when GoCluster can rate a path using live reports alone. Raising the minimum can bring SondaML into the rating and move it up or down. It does not guarantee better accuracy.

## Website

- **Website wording** — Revised site wording to make guidance easier to follow.

## Configuration

- `peering.yaml` · `peering.acl.enforce_peer_address` — added. Shipped false. If omitted, false. Activation — restart.

## Internal engineering

- **Release checks recognize the public website summary** — Routine website wording edits can include the public llms.txt summary. Updating this summary alongside the matching pages could block a release.
- **More reliable timing and cancellation tests** — Tests check database cleanup, license limits, flood suppression and retry shutdown at controlled points. Machine speed and scheduling could hide a defect or fail a correct build. Reviewers now check both possibilities.
- **Test maintenance** — Updated automated checks to catch regressions.

## Technical references

- Peers receive DX comments exactly as typed — [ADR-0239](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0239-peer-original-validation-and-relay.md) · [ADR-0284](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0284-original-content-peer-publication.md) · [ADR-0354](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0354-peer-flood-verdict-and-retirement.md) · [ADR-0460](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0460-faithful-peer-spot-forwarding.md)
- Inbound peers can be checked by address — [ADR-0459](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0459-inbound-peer-address-checks.md)
- What PATHSAMPLES changes — [ADR-0309](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0309-recent-report-support-and-receiver-units.md) · [ADR-0408](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0408-bayesian-sparse-path-fusion.md)
- Release checks recognize the public website summary — [ADR-0433](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0433-release-outcomes.md) · [TSR-0173](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/troubleshooting/TSR-0173-site-copy-llms.md)
- More reliable timing and cancellation tests — [ADR-0392](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0392-independent-review-before-final-validation.md) · [ADR-0461](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/decisions/ADR-0461-test-reliability-review.md) · [TSR-0135](https://github.com/N2WQ/GoCluster/blob/79e4669a3b4c48b2460d7a5276add3d75361c97a/docs/troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/758db026f1689361d83c0658440b36a3a8938eee...79e4669a3b4c48b2460d7a5276add3d75361c97a)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 758db026f1689361d83c0658440b36a3a8938eee
- Candidate commit: 79e4669a3b4c48b2460d7a5276add3d75361c97a
- Built: 2026-12-29T08:54:59Z
- History parent: 5258e5fd3295ab1b22afc75e183f8417a0bb42b3
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
