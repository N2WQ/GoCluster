# GoCluster 270102r2d9e — Changelog

Download the archive for your platform. GitHub source archives contain developer files only.

## Upgrade from 270101r1507 to 270102r2d9e

Web console privacy policy

## Before you upgrade

No required node changes identified.

Back up the installation and private configuration before upgrading.

Web console and website entries describe repository changes. Deployment to ui.n2wq.com and n2wq.com is separate. Availability may differ.

## Web console

- **Web console privacy policy** — Open the privacy policy from the Connect dialog before or during a session. Operators can see what the console saves and what the cluster shares with other nodes.

## Internal engineering

- **Command tests catch invalid revisions** — Command checks now reject malformed revisions on both initial and retried reads. A reply could previously pass with a number where a revision string was required.
- **Test maintenance** — Updated automated checks to catch regressions.
- **Optional faster full Windows tests** — Developers can run the cluster tests alongside the remaining packages with the OverlapCluster switch. Waiting for each package in turn extends full validation.

## Technical references

- Command tests catch invalid revisions — [TSR-0179](https://github.com/N2WQ/GoCluster/blob/96916e15bfbca7345b3dafafa099ad9ef2612d9e/docs/troubleshooting/TSR-0179-command-revision-check.md)
- Optional faster full Windows tests — [ADR-0265](https://github.com/N2WQ/GoCluster/blob/96916e15bfbca7345b3dafafa099ad9ef2612d9e/docs/decisions/ADR-0265-stable-windows-test-executables.md) · [ADR-0421](https://github.com/N2WQ/GoCluster/blob/96916e15bfbca7345b3dafafa099ad9ef2612d9e/docs/decisions/ADR-0421-windows-cluster-test-progress.md) · [ADR-0471](https://github.com/N2WQ/GoCluster/blob/96916e15bfbca7345b3dafafa099ad9ef2612d9e/docs/decisions/ADR-0471-windows-cluster-overlap.md)
- [Full source comparison](https://github.com/N2WQ/GoCluster/compare/60a7a51e601165a0bc2b8e5ab1c80b7dddba1507...96916e15bfbca7345b3dafafa099ad9ef2612d9e)
- CONFIG-DIFF.md and data/config-bundle.json in the download
- Baseline commit: 60a7a51e601165a0bc2b8e5ab1c80b7dddba1507
- Candidate commit: 96916e15bfbca7345b3dafafa099ad9ef2612d9e
- Built: 2027-01-02T08:55:28Z
- History parent: 4515f4157e68e854a731b53f9415513897e52c01
- Asset: gocluster-linux-amd64.tar.gz
- Asset: gocluster-linux-arm64.tar.gz
- Asset: gocluster-windows-amd64.zip
- Asset: gocluster-windows-arm64.zip
