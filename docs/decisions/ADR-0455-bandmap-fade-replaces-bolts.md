# ADR-0455: Bandmap rows fade when a station stops being active

- Status: Accepted
- Date: 2026-12-23
- Decision Origin: Design

## Context

ADR-0454 marked active stations with a bolt, a bold call and a dark leader line.
Rows also faded, but on another rule: 2 and 6 minutes by the report's own time. A
row could show a bolt and be faded at once. After using it the owner wrote "i
wonder if the bolt is actually needed. older spots on the bandmap fade anyway",
then asked to "remove the bolt and fade bandmap spots older than 3 min, just like
the logic for the bolt".

## Decision

1. **One rule.** A row is at full strength while its station is active: until 3
   minutes after its plotted report arrived in this browser. It then fades, and
   fades further at 6 minutes after arrival. The strengths stay as they were, and
   hovered and selected rows stay at full strength.
2. **No bolt.** Rows and the header button have no bolt, and every leader line
   looks the same.
3. **Kept.** The bold call, the "18 of 43 active" button, the hover text and the
   focus handling of ADR-0454 stay. Screen readers still hear "Active now".

This supersedes ADR-0454's bolt and dark leader line, and its rule that rows fade
by report time. The rest of ADR-0454 stays in force.

## Alternatives considered

1. Keep the bolt. It is easier to find in a quick scan, but it repeats what the
   bold call says.
2. Keep fading by report time. RBN and human reports carry no seconds, so a row
   could fade a minute before its station stops being active.

## Consequences

### Benefits

A row is either active or faded, never both, and the map is calmer.

### Risks

- Active stations stand out less than with the bolt. The first fade is mild, 82%
  or 92% in the high-contrast theme, so the bold call carries much of it.
- A report delayed at its source looks fresh for 3 minutes.
- When minute and second stamps mix, a new report can lose to an earlier one, and
  the row can fade up to about a minute early.
- Every row fades within 3 minutes when the feed stops or is paused.

### Operational Impact

None for operators.

## Links

- Supersedes in part: [ADR-0454](ADR-0454-active-station-bolts.md)
- [Console tests](../../cloudflare/gocluster-pilot/test/filters.cjs)
- [Console guide](../../cloudflare/gocluster-pilot/README.md)

## Release impact

```yaml
id: bandmap-active-fade
title: The bandmap shows which stations were spotted in the last 3 minutes
audience: [console, website]
summary: Bandmap stations spotted in the last 3 minutes have a bold call at full strength, older ones fade, and a button shows only the active ones.
reason: The bandmap kept stations for 15 minutes without saying clearly which were still being spotted.
operator_action: none
impact: The header reads, for example, 18 of 43 active in place of the station count, and leaves out the frequency range where it does not fit. Rows fade 3 and 6 minutes after a spot arrives, not 2 and 6 minutes after its own time.
references: [ADR-0454, ADR-0455]
supersedes: [active-station-bolts]
```
