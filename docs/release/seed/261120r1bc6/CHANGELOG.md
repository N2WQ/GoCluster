# GoCluster 261120r1bc6 · Changes

Retrospective · Published 2026-11-20 · From `261119r566f`

This maintenance release repairs command checks and CI fixtures.

## Before you upgrade

No configuration change or migration required.

## Server

No change to cluster runtime behavior.

## Configuration

No shipped YAML changes.

## Internal engineering

Command tests now account for actual response timing and fixture inputs.

## Technical references

- Test fixtures — [TSR-0135](https://github.com/N2WQ/GoCluster/blob/24dffced61ab3501d88c8091748c2193b1c21bc6/docs/troubleshooting/TSR-0135-ci-fixture-inputs-and-synchronization.md)
- [Source comparison](https://github.com/N2WQ/GoCluster/compare/d27ea64668590a6a0e0b3442bf6b6ca0d5c3566f...24dffced61ab3501d88c8091748c2193b1c21bc6)
