# ADR-0385: CW Retention Visibility on Telnet

- Status: Accepted
- Date: 2026-11-28
- Decision Origin: Owner selection, Scope Ledger v2

## Context

An RBN CW safeguard can veto an eligible rename and keep the incoming
callsign. Family display arbitration runs later. An ordinary Telnet lane can
hide the retained call using a still-eligible earlier offer of the exact rival.

## Decision

Carry the rejected normalized callsign through the current output attempt.
After secondary dedupe, disregard hiding authority from an earlier offer only
where its stored lane witness has that exact literal. Family aliases with
different normalized spellings and other qualifying rivals keep their normal
authority. The exception does not remove or refresh earlier witnesses.
Successful ordinary offers still record the offered lanes under ADR-0295.

Hold and re-hold ownership discard the current exception. On an eligible
temporal or stabilizer release, reevaluation can supply a fresh
frequency-separation or own-support veto
([ADR-0447](ADR-0447-cw-own-support-retention.md)). Burst/WPM remains
immediate-only.

Use one fresh evidence selection and the same per-lane witnesses to determine
whether ordinary arbitration would have hidden a lane the exception leaves
open. Count once after the broadcast queue accepts such an offer. An unchanged
mask or refused queue contributes zero. Emit the process total at the stats
cadence through the existing system logger in both console modes. Subscriber
receipt follows the queue and the subscriber's existing filters.

## Consequences

An ordinary subscriber can now see some spots that were previously hidden.
The secondary dedupe, SELF, history, archive, and peer gates retain their own
delivery permissions. The exception and this counter change no safeguard
criteria, resolver evidence, or persistent spot format.

## Links

- [ADR-0295](ADR-0295-fresh-admitted-family-display.md) defines fresh family
  evidence, admitted lanes, and their protection lifetimes.
- [ADR-0369](ADR-0369-cw-call-retention-shipped-defaults.md) defines the
  shipped safeguards and links to their eligibility rules.
- [Telnet delivery contract](../domain-contract.md)
