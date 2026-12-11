# ADR-0406 Club Log ranking snapshots and safe downgrade

Status: Accepted for the implementation.

## Context

GoCluster uses Club Log Most Wanted rankings for the DX entity. The rankings
change independently of live corrections, user rules, and the spot archive.
The previous executable rejects an unknown GO rule field during strict v7
profile and preset admission.

## Decision

Keep a validated, versioned local snapshot and a separate durable request
journal. Charge each attempt before transmission. Refresh the bounded set of
11 bands in three mode groups plus world, on a 30-day cadence. Save the oldest
list timestamps independently of new list publication. An indeterminate
attempt can recover automatically after backoff. A received and recorded
provider stop stays latched. The optional fetcher selects `CLUBLOG_TOKEN` at
startup from the shared deployment secrets file, `../secrets/.env` relative to
the active configuration directory. The account callsign and local state
directory belong to `data.yaml`. A missing or locally unusable token makes
startup cache-only and read-only. It takes no fetch lock and leaves the
request journal alone. A provider stop observed after a request remains
durable. The worker and offline hold-clear command use the same exclusive
lock and one reserved temporary state path for durable replacement, so
repeated interruption before replacement cannot accumulate new files.

Stamp last at live delivery. For archived spots, use stored identity before
the matcher borrows a row. A history scan leases a bounded generation. A
continuation retains only the digest of the effective numeric ranks, and a
queued projection retains only scalars. Restart a rank-dependent search if
those effective ranks change.

Keep JSON protocol 1 and append rank and source to spot layout 2. Rank rules
are GO field expressions with ordinary missing-value and ALL behavior. Block
unsafe legacy editor and schema-6 access to rank-bearing rules. Ship one
feature release and stage offline downgrade copies with recoverable originals
and rule-level ownership in the manifest.

## Consequences

An authenticated fetch worker creates a missing state directory at startup.
Loss of the entire directory starts a fresh fetch with a provider quota check.
A surviving ownership record requires a valid request journal before any send.

Rank freshness and provider availability remain separate from a user's saved
filter. Public release uses synthetic fixtures and requires clearance for
redistributing provider data. Downgrade operators rehearse on staged profiles
and shared presets before switching the executable. See the
[operator procedure](../clublog.md).
