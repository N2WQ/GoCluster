# ADR-0415 — Shared Windows and Linux release packaging

[ADR-0416](ADR-0416-automatic-release.md) supersedes the publication
instructions below. Local preparation requires `-PackageOnly`.

- Status: Accepted
- Date: 2026-12-14
- Decision Origin: Design

## Context

A future automated release and the existing Windows command must agree on
which public data, configuration, licenses and upgrade guidance operators get.
Architecture-specific executables and installation instructions differ.

## Decision

Keep publication, isolated startup and output replacement in the existing
Windows command. Share preparation through `scripts/release-package.ps1`.
A clean four-target build freezes one commit, UTC identity and public payload.
Read ordinary source assets from Git and verify each hydrated Git LFS object
against its committed pointer. Generate the optional report once against a
locally resolved strict ancestor. The caller remains responsible for selecting
and reconfirming the published baseline before any future publication.

Build each target separately. Capture the executable digest before generating
its manifest. The Go archive helper checks binary format, platform and build
metadata, then writes and reads back a single-root ZIP or tar.gz. A four-target
build returns only when all four archives, their hashes and the source still
agree. The existing local Windows command keeps its separate preview rules,
caller CGO setting and publication safeguards.

## Alternatives considered

Separate local and automated packagers would duplicate public asset rules.
Independent per-target report generation could compare different baselines.
Shell archive commands also vary in their handling of Unix permissions.

## Consequences

### Benefits

The same code enforces archive integrity locally and in preparation for automation.

### Risks

Cross-building cannot demonstrate native startup. The caller must protect
the source and scratch directories from concurrent writers. The checks
assume a trusted build host and toolchain.

### Operational impact

Each successful rehearsal retains a private scratch directory. Inspect and
remove it when finished. Four-target preparation has no publication authority.

## Links

- [Rehearsal and prerequisites](../../scripts/README.md#four-target-package-rehearsal)
- [Independent inspection](../../scripts/test-release-package.py) and [failure checks](../../scripts/test-release-package.ps1)
- [Preparation safety](ADR-0242-release-preparation-safety.md), [automatic reports](ADR-0366-automatic-release-report.md) and [startup assets](ADR-0378-windows-release-startup-assets.md)
