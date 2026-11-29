# ADR-0387: Linux amd64 release package and installer

- Status: Accepted
- Date: 2026-11-28
- Decision Origin: Design

## Context

The cluster builds and runs on Linux today. CI executes `go test ./...` on
Ubuntu, Linux-specific file and logging paths exist, and the operator guide
documents a source build plus a systemd unit. Distribution is still
Windows-only: `ADR-0076` publishes `gocluster-windows-amd64.zip`, the release
script hardcodes `GOOS=windows`, and the release smoke test requires native
Windows.

Operators who do not want to install a Go toolchain have no ready-to-run Linux
artifact. The gap is packaging, installation, and verification, not the cluster
runtime. The runtime VOACAP fallback remains Windows-only because it launches
`Voacapw.exe`.

The existing release path also carries durable safety rules: `ADR-0236` and
`ADR-0252` fix version and tag identity, `ADR-0242` governs release preparation
and source trust, and `ADR-0378` specifies commit-bound startup assets. The
repository keeps release assets on GitHub Releases and source in Git. CI uses
least-privilege `contents: read` permissions under `ADR-0227` and `ADR-0228`.

## Decision

Publish a Linux amd64 release package alongside the Windows ZIP, starting with
the first release after this decision is merged.

1. The release assets are `gocluster-linux-amd64.tar.gz`,
   `install-linux.sh`, and `SHA256SUMS`. They are attached to the same GitHub
   Release as the Windows ZIP. The repository does not commit build outputs.
2. The tarball contains a top-level `gocluster-linux-amd64/` directory with
   the stamped Linux executable, curated public data, public example config,
   the operator guide, the three existing license notices, a public config
   inventory, the installer, and a systemd unit template.
3. The installer requires root and systemd. It installs under
   `/opt/gocluster` and `/etc/systemd/system/gocluster.service`, creates a
   dedicated service account, creates `data/config.local` from the public
   example config, and leaves the service disabled. It never starts a node with
   the placeholder `N0CALL-1` identity.
4. The installer is fresh-install only. It refuses an existing install unless
   `--force` is used. `--force` replaces the binary, documentation, and unit
   while preserving private config and runtime data. `--uninstall` removes the
   executable and unit and preserves config and data. `--purge` is explicit.
5. The one-command install downloads `install-linux.sh` from the release,
   verifies the tarball against `SHA256SUMS`, validates archive paths, and
   extracts into a private temporary directory before installing. It rejects
   non-HTTPS downloads outside loopback.
6. A native Linux smoke test proves that the extracted package starts, owns its
   Telnet listener, loads the three reliability tables and the confusion model,
   accepts the documented `W6TEST-1` login, reports the stamped version through
   `SHOW BUILD`, and stops on `SIGTERM`.
7. CI builds and smoke-tests the package through a manual, read-only workflow
   and uploads the three assets as a workflow artifact. The workflow does not
   publish a release and does not request write permission. The owner attaches
   the artifact to the release.
8. VOACAP path prediction remains Windows-only. Linux startup already disables
   that fallback and keeps the other path features. The Linux package README
   and operator guide state the limitation.
9. The first Linux package is a fresh-install artifact. It does not duplicate
   the Windows `UPGRADE.md` or `CONFIG-DIFF.md` generator. The GitHub release
   notes remain the upgrade report until a shared generator exists.

## Alternatives considered

1. Extend `scripts/create-release.ps1` to cross-build Linux.
   Rejected because the script is Windows-only by `ADR-0242`, cannot run the
   Linux startup oracle, and would mix two release paths with different
   failure and recovery behavior.
2. Add a Go packager command.
   Rejected as the smaller complete design is a Bash orchestrator that reuses
   `cmd/release_assets` and `cmd/release_readme`. The installer and smoke test
   still need shell execution, so a new Go command would add surface without
   removing the Linux-specific work.
3. Publish `.deb` and `.rpm` packages.
   Rejected for this decision. They add per-distro maintenance, signing, and
   licence questions that the repository's missing `LICENSE` file does not
   settle.
4. Publish a container image.
   Rejected because it does not provide the requested host systemd install and
   changes the operator's networking and config-volume setup.
5. Automatically publish the Linux asset from GitHub Actions.
   Rejected because the workflow contract permits only read permissions. The
   owner publishes the artifact deliberately.

## Consequences

### Benefits

- Linux operators get a verified, ready-to-run package and a one-command
  install without a Go toolchain.
- The Linux artifact reuses the existing committed-input staging and release
  identity rules.
- The native smoke test proves the packaged executable, listener ownership,
  models, login, and build identity before the artifact is published.
- The Windows release path remains unchanged.

### Risks

- The public one-command install works only after the owner attaches the three
  assets to a release. Until then the latest release has no Linux payload.
- The installer is systemd-only. Non-systemd distributions must build from
  source or run the binary manually.
- `systemctl enable --now` is not exercised by the packaging tests. The unit is
  verified statically and the binary is smoke-tested separately.
- The smoke config disables feeds, reputation, solar weather, peering, and path
  prediction. Linux-specific SQLite reference-data builds and peer topology
  paths remain covered by their own tests, not this startup probe.
- The first Linux package does not carry Windows upgrade-report parity.
- The repository has no `LICENSE` file, so native distribution packaging is
  out of scope.

### Operational impact

- The service runs as `gocluster` from `/opt/gocluster` with
  `DXC_CONFIG_PATH=/opt/gocluster/data/config.local`.
- Operators edit the private config before enabling the unit.
- The CI artifact must be attached to the matching release before the
  documented download URL works.

## Links

- Related issues/PRs/commits: the Linux packaging PR.
- Related tests: `scripts/test-release-smoke-linux.sh`,
  `cmd/release_smoke_config`, `cmd/release_assets`.
- Related docs: `docs/OPERATOR_GUIDE.md`, `download/README.md`,
  `docs/release/LINUX-README.md.template`, `scripts/README.md`.
- Related TSRs: none.
- Supersedes / superseded by: extends `ADR-0076`; refines `ADR-0378` and the
  release identity and safety rules in `ADR-0236`, `ADR-0242`, and `ADR-0252`.
