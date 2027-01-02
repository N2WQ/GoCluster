# ADR-0472: Recent spots at browser login

- Status: Accepted
- Date: 2027-01-02
- Decision Origin: Design

## Context

The browser requested five reports at login and displayed them only in
History. The bandmap stayed empty until live reports arrived. The owner
chose to populate all four views and keep each archived report's actual age.

## Decision

Request one all-band `SH DX 250` page per successful Live login, including
reconnects. Keep existing bounded retry and restart behavior. A settings
refresh or a second JSON negotiation on that socket starts no new search.
The HTML setting defaults to 250, allows a lower count and accepts 0 to disable.

Use the completed startup page only after this connection's profile arrives.
Keep at most 250 references to recent reports separately from the live sample.
Leave the original results in History. Discard the startup set on disconnect
or feed change. Only reports aged from zero to under 15 minutes qualify.
A clock identifies them. They follow live groups in Spots and use the remaining
row capacity. They can fill band counts, Openings, its station lists and the
map within the 30,000-report window, with priority for eligible live reports.
They do not feed the live rate, repeat groups, receiver indicators, draft
Spots list or filter meter.

Use node selection for ordinary Spots. Check the active bank's SELF switch
because History can include own-call reports when live delivery excludes
them. Preserve local filters, search and mode controls. Band counts exclude
the SELF bypass and retain their CC limitations. Archive rows carry no path
rating. The map uses the report time for activity, hover and fades at three
and six minutes. Live timing remains based on arrival.

Reconcile duplicate reports one for one using the original timestamp,
stations, frequency, mode, source and report details. Prefer live at equal
timestamps when selecting the latest station. Preserve distinct reports.

## Alternatives considered

Increasing the History count alone leaves the other views empty. Treating
the archive as new traffic would inflate the live rate and make old
stations look active.

## Consequences

### Benefits

Users can see recent activity without waiting for a new report.

### Risks

A larger page increases login traffic and archive work. Existing scan,
retention and retry limits apply. Busy or unavailable history can leave
only live reports. A single busy band may dominate the page. The protocol
has no shared archive and live ID, so overlap detection is best effort.

### Operational impact

Publish matching console assets and reload the page. The node needs no
restart or configuration change. Restoring the previous assets restores
the former behavior.

## Links

- [Band counts](ADR-0377-browser-band-strip-filter-scope.md) and [Openings focus](ADR-0430-openings-continent-focus.md)
- Extends [History](ADR-0450-spot-ages-history-band.md) and [live fading](ADR-0455-bandmap-fade-replaces-bolts.md) to cover startup reports.
- [Console guide](../../cloudflare/gocluster-pilot/README.md) and [browser tests](../../cloudflare/gocluster-pilot/test/responsive.cjs)

## Release impact

```yaml
id: console-startup-history
title: See recent spots as soon as you connect
audience: [console, website, server]
summary: The web console requests up to 250 reports across all bands at login and reconnect. A clock marks recent archived spots in Spots and on the bandmap. Band counts and Openings also include recent activity.
reason: Previously only History showed the five startup reports.
operator_action: optional
recommendation: Publish the updated console assets and guide. Reload open tabs. No node restart is needed.
impact: Larger searches add archive work at login. Reports keep their original age and leave the live arrival rate unchanged.
references: [ADR-0472, ADR-0450, ADR-0455]
```
