# GoCluster 261121r74c2 · Changes

Retrospective · Published 2026-11-21 · From `261121r4b02`

Filter help now explains how unknown zones affect exclusions.

## Before you upgrade

No filter rewrite or configuration edit is needed.

## Server

HELP explains that an unknown zone satisfies NOT (DXZONE=5) but fails DXZONE<>5. DXZONE and DEZONE use CQ zones 1–40.

## Configuration

No shipped YAML changes.

## Internal engineering

Updated preset examples and aligned operator documentation with built-in help.

## Technical references

- [Source comparison](https://github.com/N2WQ/GoCluster/compare/97ae18cbee03b2d10e77fb67af98abdf820c4b02...6e11e5d763d68d819d6b539f4d8abf05aa6474c2)
