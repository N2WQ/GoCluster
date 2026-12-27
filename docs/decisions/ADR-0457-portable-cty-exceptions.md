# ADR-0457: Honor exact portable CTY calls before location segments

- Status: Accepted
- Date: 2026-12-27
- Decision Origin: Troubleshooting chat

## Context

CTY can assign a slash call a different entity, zone or location from
either segment. For example, an exact W1AW/7OR record identifies a US
station even though 7O identifies Yemen. A beacon and the bare call can
also have distinct coordinates.

## Decision

For the normalized call received by portable CTY lookup, use the complete
record when the slash key exists and `ExactCallsign` is true. This includes
a trailing `/B`. If no such beacon record exists, remove one trailing `/B`
and apply the same exact rule to the remaining portable call.

Otherwise retain ordinary resolution. A bare call uses full-key then
longest eligible prefix matching. For multiple segments use the shortest
matching segment, breaking ties lexically. If none matches, try the whole
remaining call. Caller normalization, beacon identification and duplicate
CTY key loading stay unchanged.

## Alternatives considered

- Trying ordinary whole-call prefixes first could turn N2WQ/VE3 into a US
  match and lose the Canadian portable location.
- An event-specific rule would outlive the event and miss other exceptions.

## Consequences

### Benefits

The same record supplies the country, zones and representative location.
The lookup reads the existing immutable snapshot and returns a copy.

### Risks

The active file must contain the exception. Earlier normalization can remove
suffixes such as /P. Operating country changes can affect filters and the
existing IP country check for manual spot limits. Home licensing uses the
base call. Reported grids keep priority.

### Operational impact

Restart with the updated binary and check CTY freshness. Existing daily
refresh supplies new records. Historical spots and stored grid estimates
are not rewritten. Session geography is captured at login.

## Links

- Supersedes only portable and beacon precedence in [ADR-0340](ADR-0340-cty-grid-authority.md).
- [Failure evidence and checks](../troubleshooting/TSR-0168-portable-cty-exceptions.md)
- [Country Files format](https://www.country-files.com/cty-dat-format/)
- [Operator guide](../OPERATOR_GUIDE.md#connect-and-use-commands)

## Release impact

```yaml
id: exact-portable-cty
title: Portable calls and beacons use exact CTY records
audience: [server]
summary: GoCluster uses the published country, zones and location for an exact portable callsign or beacon.
reason: A short segment could select the wrong country, and stripping /B could hide a beacon location.
operator_action: required
recommendation: Restart with the updated binary and verify that the active CTY file contains the expected calls.
impact: Country filters and manual spot limits can change for affected calls. Previously stored grid estimates remain in place.
references: [ADR-0457, TSR-0168, ADR-0340]
```
