# GoCluster 261120r31ab · Changes

Retrospective · Published 2026-11-20 · From `261120r1bc6`

New sessions show CW speed by default. Login text gives clearer station and command information.

## Before you upgrade

Review login automation and your privacy notice before adopting the supplied messages. No new key is required.

## Server

New profiles and temporary sessions start with CW speed enabled. Existing profiles and presets that omit CW speed still treat it as off. Login bulletin presentation also changed.

## Configuration

`runtime.yaml` updates the welcome message with an IP notice and adds station settings and command guidance to the greeting. Existing custom text remains local.

## Internal engineering

Release comparisons now use the latest stable baseline automatically. Added offline correction replay tools.

## Technical references

- CW speed — [ADR-0365](https://github.com/N2WQ/GoCluster/blob/9d274b8765fd5786e1e211cde9da6432ce0331ab/docs/decisions/ADR-0365-cw-speed-starting-default.md)
- Release automation — [ADR-0366](https://github.com/N2WQ/GoCluster/blob/9d274b8765fd5786e1e211cde9da6432ce0331ab/docs/decisions/ADR-0366-automatic-release-report.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/24dffced61ab3501d88c8091748c2193b1c21bc6...9d274b8765fd5786e1e211cde9da6432ce0331ab)
