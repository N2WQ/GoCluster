# TSR-0155 — RBN socket green without spots

- Status: Resolved
- Date: 2026-12-10
- Evidence: Local replay capture and ingest logs, plus a controlled RBN client fixture.

## RCA Summary

The console could show green for an open RBN socket with no spots entering
its receive queue. Feed health now uses successful queue handoffs on the
current connection. Queue drops and sampled transition records help explain
an amber state.

## Incident evidence

On December 10 the weekday propagation capture recorded no path-learning
arrivals in the 03:31 and 03:32 Eastern minutes. The system and ingest logs
recorded RBN disconnects and DNS failures affecting multiple feeds during the
same interval. The shared cause remains unconfirmed. This incident is separate
from the console false green.

## Root cause or best current explanation

The false green was reproduced on both RBN clients in memory. Banners and
status lines renewed the five-minute read deadline with the socket connected
and no spots accepted. The console used socket connectivity alone. The old
parsed-spot timestamp also advanced for a report dropped by the feed's full
queue, and the monitor could use message activity before the first spot.

## Fix or mitigation

The console and sampled RBN health records now use a successful enqueue on
the current connection. Amber describes an open connection with no recent
successful handoff. Inspect the queue and drop counters, the actual arrival
series, and the connection error logs independently. The 30-second monitor
provides sampled observations and can miss brief interruptions. Prop Capture
arrivals describe accepted path-learning records and cannot establish exact
per-socket outage boundaries.

- [Operator guide](../OPERATOR_GUIDE.md#rbn-feed-activity)
- [ADR-0407](../decisions/ADR-0407-rbn-feed-activity.md)
- [Earlier startup retry investigation](TSR-0031-rbn-startup-retry-and-console-liveness.md)
