# TSR-0180 - Login expired before the partial command test

Status: Monitoring
Date Opened: 2027-01-02
Date Resolved: n/a
Owner: GoCluster maintainers
Technical Area: Telnet timeout tests
Trigger Source: Chat request
Led To ADR(s): none

## RCA Summary

The Windows test allowed only 250 ms of real time for login, including
profile setup. A slow login could close the pipe before the test sent any
command. The four cases now use Go's test clock with the real session handler
and both Telnet transports. Operators need no settings changes.

## Triggering Request

Investigate the January 2 failure on main and prevent a recurrence.

## Symptoms and Impact

The Ziutek command case received EOF while waiting for the greeting.
The Windows product job failed. The log does not identify the source of
the delay or establish a production login problem.

## Timeline

1. On January 1 the same test passed on Windows.
2. On January 2 the fourth connection closed 250 ms after it opened.
   The server reported a login timeout before the test finished.

## Hypotheses and Tests

A temporary test hook held the Ziutek profile commit for 400 ms on an
external clock. This reproduced the original greeting failure. With the
same delay the repaired test reached the command and passed.

Temporary controls set the idle deadline to 125 ms and 500 ms. Both
transports failed at the observed time in each control. Sending no input
instead of typing A and erasing it with Ctrl-U kept the command session
open and failed the EOF check. Cleanup joined the handler in each case.

## Root cause or best current explanation

The test coupled a real login deadline to machine speed. The login budget
starts at acceptance and covers registration. The command read can start
before the writer flushes the greeting. Measuring from receipt of that
greeting would miss part of the idle interval.

## Decision Linkage

The login cases keep the 250 ms login deadline. The command cases leave
the normal login allowance in place and check the 250 ms idle deadline
separately. No contract changes.

## Verification and Monitoring

Run `TestHumanPartialTimeoutDisconnectsLoginAndCommandCallers` and check
all four named cases. A login timeout can close even an empty connection.
Use `TestHumanPartialTimeoutSurvivesEditing` to distinguish erased
input from an empty read. Investigate any new greeting failure before
attributing it to a command timeout.

## References

- [Windows job at 2bb43487](https://github.com/N2WQ/GoCluster/actions/runs/53309600884/job/165093547520)
- [Human line tests](../../telnet/human_input_recovery_test.go)
- [ADR-0266](../decisions/ADR-0266-bounded-human-line-rejection.md)

## Release impact

```yaml
id: telnet-partial-input-test
title: Isolate Telnet timeout checks from login speed
audience: [internal]
summary: Both Telnet transports now use a controlled clock in the partial input test.
reason: Slow profile setup could end the test before it sent the command.
operator_action: none
references: [TSR-0180]
```
