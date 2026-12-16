# ADR-0424 - Share daily release admission across both schedulers

- Status: Accepted
- Date: 2026-12-16
- Decision Origin: Design

## Context

GitHub may delay or omit scheduled events. Two automatic Cloudflare rehearsals
([first](https://github.com/N2WQ/GoCluster/actions/runs/49872706483),
[second](https://github.com/N2WQ/GoCluster/actions/runs/49885281823))
verified the App identity and slot format. They did not exercise publication.

## Decision

Extend [ADR-0420](ADR-0420-release-schedule-recovery.md) after the isolated
[ADR-0422 rehearsal](ADR-0422-scheduler-proof.md). Cloudflare requests
release.yml on main at each hourly slot. GitHub cron remains enabled at the
same times. Either may arrive first. Both share the existing schedule group,
original comparison evidence and UTC day. Preserve the existing trigger commit,
qualification and [publication rules](ADR-0416-automatic-release.md).

Only the designated GitHub App may dispatch a production check. Verify its
original ID, login, initiating actor and repository variable. Reject reruns.
Require the supplied UTC slot to cover both run creation and admission.
After admission a long build can finish. The existing UTC selection and
publication safeguards still apply. A manual dispatch is ineligible. Read
the original actor and attempt even after a rerun or App suspension.

Use GitHub's [bounded queue](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#concurrency)
to avoid replacing a pending run when another request arrives. Never assume
execution order. Refuse a later candidate while an earlier one is unresolved.
If the evidence is incomplete, withhold publication and cleanup.

## Alternatives considered

Separate workflows would divide the run history. Separate locks would need
additional write access or state. Replacing GitHub cron would lose a fallback.

## Consequences

### Benefits

GitHub retains all release decisions. The Worker holds no release token.
No change to binaries, tags, retention or the daily comparison boundary.

### Risks

Actions write permission can disrupt other jobs and delete history. Protect
the App key and Worker deployment privileges. A burst can exhaust the
100-run history page or the queue of 100 pending requests. The separate
rehearsal push group can also queue up to 100 pending runs, increasing CI work.
Keep rehearsal pushes sparse. A GitHub outage can affect both sources.

### Operational impact

Actionlint 1.7.12 rejects the queue key. Limit the exception to its exact
diagnostic in release.yml. CI independently checks the unfiltered diagnostic,
location and literal queue settings. Remove both workarounds once the pinned
linter supports the setting. Keep dispatch-aware history when rolling back.

## Links

- [Activation and rollback](../../cloudflare/gocluster-scheduler/README.md)
- [Release recovery](../../scripts/README.md#automatic-release)
