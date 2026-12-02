# ADR-0394 — Console Network Transport Presence

- Status: Accepted
- Date: 2026-12-01
- Decision Origin: Operator design preview, approved Scope Ledger v3

## Context

The local Network summary counted registered full callsigns across both
transports under the Telnet label. Its event path tracked the representative
connection, so attaching or removing a browser companion could leave the
display behind until the next periodic refresh.

## Decision

- Draw one sorted entry per full registered callsign. Color the callsigns and
  category totals white for Telnet only, blue for Web UI only, and green for
  both. Report distinct callsigns and physical sessions on separate counts.
  Show the existing delivery, login, pacing, and transfer counters through
  the Overview Network diagnostics disclosure, which starts collapsed.
- Invalidate Network on current registration or removal, including browser
  companions. Keep peer publication tied to its existing representative.
  The console samples both registries together using a nonblocking read. A
  busy registry leaves the latest complete sample available until the existing
  frame scheduler can retry. Read the actual terminal width on draw and reflow
  within that frame path.
- The local console retains one complete sample bounded by its configured
  registered-session cap. The adapter copies the validated callsign bytes so
  each display entry owns only its login text and transport flags.
  When resampling, the temporary registry slice and new display slice coexist
  with the last sample. The text and line index are also bounded by the
  configured login cap, the maximum callsign length, and fixed counter fields.
  The sample stores callsign strings and transport flags, and a new sample
  replaces it in full.
- Keyboard quit signals cancellation immediately and leaves the terminal event
  loop available to acknowledge a queued frame while one stop execution drains.

## Alternatives considered

- Sampling only on the existing stats tick would delay a transport change for
  up to the configured interval.
- Formatting in the registration callback would put per-callsign work in the
  login and departure paths. Keeping separate formatted timer and event paths
  would also allow an older sample to overwrite a newer one.

## Consequences

The terminal palette carries the per-callsign category. The Network
disclosure preserves raw troubleshooting counters with explicit labels.
The console reader supersedes the Network-specific text delivery method in
the UI Surface contract. Revert this change as a unit to restore the prior
panel and its refresh path.

## Related decisions

- [ADR-0040](ADR-0040-overview-v2-observability-contract-refresh.md) for the Overview Network content it refines.
- [ADR-0142](ADR-0142-ui-v2-buffer-bounds-and-render-churn.md) for bounded local rendering and the prior Surface method contract.
- [ADR-0328](ADR-0328-per-session-telnet-command-pacing.md) for the pacing counter now shown in Network diagnostics.
- [ADR-0376](ADR-0376-shared-browser-telnet-profile.md) for paired full-SSID ownership.
