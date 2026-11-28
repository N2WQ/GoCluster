# TSR-0150 - Connected Station Returned to Probation After Idle

Status: Monitoring
Date Opened: 2026-11-28
Date Resolved: n/a
Owner: Cluster maintainers
Technical Area: Telnet and browser sessions, manual DX, station reputation
Trigger Source: Operator report
Led To ADR(s): ADR-0386
Tags: reputation, probation, idle, station allowance

## RCA Summary

An established station could receive `Spot rejected.` after an idle period.
Both idle expiry and shard-pressure trimming could remove its shared posting
state with a session still registered. The next manual DX created fresh
probation state with `flags=unknown` without looking up the address. The same
diagnostic fields can otherwise come from real missing IP enrichment at login.

Registered session slots now protect the baseline station's state. Ordinary
expiry and pressure trimming reclaim inactive stations. Manual DX uses the same
reputation key as login, including when another normalization pass would strip
an additional portable suffix.

## Triggering Request

On 2026-11-28 the operator supplied production entries with `reason=probation`
and unknown metadata, then requested a fix for reputation loss while connected.

## Symptoms and Impact

An idle station could receive a fresh initial wait and lose its current
allowance and login diagnostics. The event log shows the refusal and the
available metadata. Attribution of the reported production events requires
connection and posting history from that process.

## Timeline

1. 2026-11-28 - Traced probation decisions and IP enrichment from the supplied log fields.
2. 2026-11-28 - Confirmed both deletion paths in source and reviewed the session-ownership fix.
3. 2026-11-28 - The operator approved v2 after the independent scope challenge.

## Hypotheses and Tests

- Idle expiry can cause this pattern. Supported by the sweeper and missing-state
  branch and exercised by the Telnet and browser regression with a disconnected
  sweep control.
- Capacity trimming can cause the same pattern even before idle expiry.
  Supported by the capacity deletion path and exercised with the deterministic
  per-shard capacity check.
- The supplied rows all followed eviction. Inconclusive from the supplied
  events. A login with missing enrichment can also leave the fields unknown.

## Findings

- Root cause: The state sweeps used posting activity and shard occupancy
  alone. They had no signal that the station still owned a registered slot.

When checking an older deployment, correlate a drop with the preceding
`telnet_connections` login and recent posting activity. A long-connected
station supports the eviction hypothesis. A recent login warrants checking the
exact IP against the serving IPinfo snapshot and fallback availability.
`band_cap` still indicates that the station used that band's allowance for the
current window.

## Decision Linkage

[ADR-0386](../decisions/ADR-0386-registered-station-reputation-retention.md)
ties protection to registered session ownership.

## Verification and Monitoring

The regression checks the actual queued spot and rejected attempts, including
band and total limits and retained IP diagnostics. Compare future production
events with login and posting history. Active-session failures, allowance resets
on replacement, or accumulated references after cleanup warrant investigation.

## References

- [Station reputation contract](../domain-contract.md#station-reputation)
- [IPinfo refresh and recovery](../OPERATOR_GUIDE.md#ipinfo-refresh-and-recovery)
- [Gate tests](../../reputation/station_slots_test.go) and [wire tests](../../telnet/reputation_slots_test.go)
