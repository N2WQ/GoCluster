# TSR-0179 - Command tests accepted invalid revision values

Status: Resolved
Date Opened: 2027-01-01
Date Resolved: 2027-01-01
Owner: GoCluster maintainers
Technical Area: Telnet command tests
Trigger Source: Chat request
Led To ADR(s): none

## RCA Summary

A human command and its following GET form one check. The schema 7 checker
accepted a true Boolean, positive integer, nonempty list or nonempty mapping
as a revision. A direct GET and the older schema 4 checker required a
nonempty string. The same stricter check now covers both schema 7 paths.

## Triggering Request

The January 1 test audit looked for duplicated code that could be removed
without losing a failure check.

## Symptoms and Impact

The offline echo tests ran through the older client. The live command driver
and checkout fixture use the schema 7 client. A malformed response could
pass the human command barrier. No malformed server response was observed.

## Timeline

1. The audit traced the two clients and their different revision checks.
2. The same day, offline tests reproduced eight false passes and verified
   the repair.

## Hypotheses and Tests

The old tests appeared to protect the current client. Running the controls
against its actual method disproved that assumption. All four wrong types
passed on the first reply and after a busy refusal. The same controls already
rejected an empty string and null. The busy control also checks both writes,
the retained refusal and a malformed retry prefix.

## Root cause or best current explanation

A truth test allowed values of the wrong type. The dispatcher inventory had
also tracked retired command families. The new control compares actual schema
7 selection with its independent inventory with and without optional shortcuts.
This selection check cannot establish remote command behavior.

## Decision Linkage

The revision type and the rule that only a read may be retried were already
required. No contract changes.

## Verification and Monitoring

Run `scripts/test_telnet_commands_test.py` with the pinned fixture interpreter.
All 61 offline tests passed after the repair. Check the field named in a
barrier failure and the matching response in the private transcript.
Never repeat a write to resolve a busy read.

## References

- [Client and dispatch](../../scripts/test-telnet-commands.py)
- [Offline controls](../../scripts/test_telnet_commands_test.py)
- [Checkout fixtures](../../scripts/test-command-fixes.py)
- [Prior fixture work](TSR-0135-ci-fixture-inputs-and-synchronization.md)

## Release impact

```yaml
id: command-test-revision-check
title: Command tests catch invalid revisions
audience: [internal]
summary: Command checks now reject malformed revisions on both initial and retried reads.
reason: A reply could previously pass with a number where a revision string was required.
operator_action: none
references: [TSR-0179]
```
