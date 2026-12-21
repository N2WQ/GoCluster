# GoCluster 261221r4468 — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 261220r80d2 to 261221r4468

Quieter console status and an honest filter preview · Path colours follow the VOACAP scale · Phones show one band pane at a time

## Before you upgrade

No required node changes identified.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Web console

- **Quieter console status and an honest filter preview** — The folded console bar no longer shows request IDs, the Filters header drops its revision code, the filter preview says when a draft can let in spots it cannot count, a zero "Heard in" chip shows just a grey ear, and the bandmap heat trace and its Heat button are gone. Request IDs and revision codes are internal, the preview showed "+0" for drafts that let in more, the zero chip looked like a fault, and the heat trace repeated the stretched bandmap in a colour that now means path openness. Drafts that only narrow keep the "vs applied" change; wider drafts show a note until applied. The open console still lists every request and notice.
- **Path colours follow the VOACAP scale** — Poor is pale blue, Weak blue, Workable green and Favorable orange, in the order of VOACAP's reliability scale; Closed stays a dashed outline. The previous colours did not match how other propagation tools show paths. Path colours change everywhere they appear, including the high-contrast themes.
- **Phones show one band pane at a time** — On screens 760px wide and narrower, a focused band shows Spots, Bandmap or Openings one at a time; search moves up beside the view buttons; the Heard-in chip shows its count on narrow screens. The first spot started about 700px down a phone screen with a band focused. On phones, choose Bandmap or Openings with the switch under the band buttons; the choice is remembered in this browser.

## Internal engineering

- **More reliable geography startup tests** — The startup test waits for the test client to finish logging out before removing its files. Profile saves could overlap cleanup and interrupt nightly or release checks.
- **More reliable peer memory checks** — The peer test checks each buffer against its memory reservation. Unrelated heap activity could cause nightly and release checks to fail.

## Technical references

- Quieter console status and an honest filter preview — [ADR-0428](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/decisions/ADR-0428-whospotsme-machine-record-and-console.md) · [ADR-0440](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/decisions/ADR-0440-quiet-console-machinery.md)
- More reliable geography startup tests — [TSR-0166](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/troubleshooting/TSR-0166-geography-startup-cleanup.md)
- Path colours follow the VOACAP scale — [ADR-0439](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/decisions/ADR-0439-console-colour-roles.md) · [ADR-0441](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/decisions/ADR-0441-path-rating-levels-distinct.md) · [ADR-0443](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/decisions/ADR-0443-path-colours-follow-voacap.md)
- More reliable peer memory checks — [TSR-0165](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/troubleshooting/TSR-0165-peer-allocation-test.md)
- Phones show one band pane at a time — [ADR-0428](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/decisions/ADR-0428-whospotsme-machine-record-and-console.md) · [ADR-0440](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/decisions/ADR-0440-quiet-console-machinery.md) · [ADR-0442](https://github.com/N2WQ/GoCluster/blob/9c00606db0dd9d0a8c4b2576f601e8d116e94468/docs/decisions/ADR-0442-phone-band-panes.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/097000d9f46527dfb84dd16ce4ff37ebeac680d2...9c00606db0dd9d0a8c4b2576f601e8d116e94468)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 097000d9f46527dfb84dd16ce4ff37ebeac680d2
- Candidate commit: 9c00606db0dd9d0a8c4b2576f601e8d116e94468
- Built: 2026-12-21T08:53:26Z
- History parent: 2ec2fa91654f713837b3e71e548cc1f18b60e3f0
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
