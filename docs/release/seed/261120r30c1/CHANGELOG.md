# GoCluster 261120r30c1 · Changes

Retrospective · Published 2026-11-20 · From `261120r31ab`

Shorter login lines improve readability in narrow terminals.

## Before you upgrade

Review clients that match complete login lines if you adopt the new template.

## Server

The command and station guidance now wraps across separate lines.

## Configuration

`runtime.yaml` splits the greeting across more lines. Existing private templates can stay unchanged.

## Internal engineering

Hardened Windows connection checks, removed tracked runtime logs and evaluated CW corrections offline.

## Technical references

- [Source comparison](https://github.com/N2WQ/GoCluster/compare/9d274b8765fd5786e1e211cde9da6432ce0331ab...ddfd0afbb11bdf094ba499880c04e0baab9e30c1)
