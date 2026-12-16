"""Admit at most one automatic comparison per UTC day without writing a lock."""

from datetime import UTC, datetime, time, timedelta
import os
import re

from repository import GitHub, SCHEDULER_ID, SCHEDULER_LOGIN, production

RUNS = "actions/workflows/release.yml/runs?per_page=100"
COMPARE = "Compare captured commit with latest release"
OPEN = time(8, 30)


def require(condition, reason):
    if not condition:
        raise RuntimeError(f"Cannot verify daily release history: {reason}")


def comparison_started(api, run):
    # A rerun can replace the latest job list. Only attempt one ever had
    # permission to publish. A skipped step can also have a started_at value.
    number = run["id"]
    record = api.get(f"actions/runs/{number}/attempts/1/jobs?per_page=100")
    jobs = record["jobs"]
    require(isinstance(jobs, list) and 0 < len(jobs) == record["total_count"] <= 100,
            f"incomplete original job list for {number}")
    starts = [j for j in jobs if j["name"] == "start"]
    require(len(starts) == 1, f"missing or duplicate start job for {number}")
    start = starts[0]
    require(start["run_id"] == number and start["run_attempt"] == 1
            and start["head_sha"] == run["head_sha"] and start["status"] == "completed",
            f"wrong or unfinished start job for {number}")
    steps = start["steps"]
    if start["conclusion"] == "skipped" and steps == []:
        return False
    matches = [step for step in steps if step["name"] == COMPARE]
    require(len(matches) == 1 and matches[0]["status"] == "completed"
            and start["conclusion"] in ("success", "failure", "cancelled", "timed_out"),
            f"unknown comparison state for {number}")
    result = matches[0]["conclusion"]
    if result == "skipped" and start["conclusion"] != "success":
        return False
    require(result in ("success", "failure", "cancelled", "timed_out"),
            f"unknown comparison result for {number}")
    return True


def run_time(run):
    require(type(run["id"]) is int and run["id"] > 0
            and type(run["run_number"]) is int and run["run_number"] > 0
            and run["path"] == ".github/workflows/release.yml"
            and re.fullmatch("[a-f0-9]{40}", run["head_sha"])
            and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", run["created_at"]),
            "invalid workflow identity or time")
    return datetime.fromisoformat(run["created_at"])


def scheduler_dispatch(run):
    # actor is the original identity. triggering_actor may be a human rerunning
    # a job. Neither that change nor disabling the App reopens the UTC day.
    actor = run.get("actor")
    require(isinstance(actor, dict) and type(actor.get("id")) is int and actor["id"] > 0,
            "missing original dispatch identity")
    if actor["id"] != SCHEDULER_ID:
        return False
    require(run["head_branch"] == "main", "unexpected scheduler branch")
    return True


def valid_slot(text, created, now):
    # A queued request must have been valid at creation too. Once admitted,
    # the slot cannot expire partway through qualification or publication.
    if not isinstance(text, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:30:00[.]000Z", text):
        return False
    try:
        slot = datetime.fromisoformat(text)
    except ValueError:
        return False
    return (slot.time() >= OPEN and slot.date() == now.date()
            and slot <= created <= now and now - slot < timedelta(hours=1))


def admit(api, now, number, run_id, sha, *, slot=None):
    # Keep rehearsal pushes in the sequence. A filtered list could hide a
    # deleted or not-yet-visible scheduled run, including a failed publisher.
    records = api.get(RUNS)
    rows = records["workflow_runs"]
    require(isinstance(rows, list) and 0 < len(rows) <= 100 and len(rows) <= records["total_count"],
            "missing workflow runs")
    runs = {row["run_number"]: row for row in rows}
    require(len(rows) == len(runs) == len({r["id"] for r in rows}) and number in runs,
            "missing current run or duplicate records")
    current = runs[number]
    created = run_time(current)
    event = "schedule" if slot is None else "workflow_dispatch"
    require(current["id"] == run_id and current["head_sha"] == sha
            and current["event"] == event and current["head_branch"] == "main"
            and current["run_attempt"] == 1 and current["status"] == "in_progress",
            "wrong automatic release event")
    if event == "workflow_dispatch":
        require(scheduler_dispatch(current) and current["actor"]["login"] == SCHEDULER_LOGIN
                and current.get("triggering_actor", {}).get("id") == SCHEDULER_ID,
                "wrong scheduler identity")
        if not valid_slot(slot, created, now):
            return False, "Invalid or expired scheduler request"
    if created > now or created.date() != now.date() or created.time() < OPEN or now.time() < OPEN:
        return False, "Outside the current UTC release window"

    # Concurrency prevents overlap, but GitHub can dispatch out of order.
    # A higher number cannot win until every earlier candidate is resolved.
    previous = created
    for index in range(number - 1, 0, -1):
        require(index in runs, f"missing run #{index} before reaching the previous day")
        run = runs[index]
        stamp = run_time(run)
        require(stamp <= previous and run["workflow_id"] == current["workflow_id"],
                f"inconsistent run #{index}")
        previous = stamp
        if run["event"] == "workflow_dispatch" and not scheduler_dispatch(run):
            # An original human dispatch cannot reach start or consume the day.
            pass
        elif run["event"] in ("schedule", "workflow_dispatch"):
            require(run["head_branch"] == "main" and run["status"] == "completed",
                    f"unexpected or unfinished release #{index}")
            if stamp.date() == now.date() and comparison_started(api, run):
                return False, f"Run #{index} ({run['id']}) already started today's comparison"
        else:
            require(run["event"] == "push" and run["head_branch"] == "qualify-stage4",
                    f"unknown trigger for #{index}")
        if stamp.date() < now.date():
            break
    return True, f"First eligible comparison for {now.date()} UTC"


def main():
    now = datetime.now(UTC)
    if production():
        slot = os.environ["SCHEDULER_SLOT"] if os.environ["GITHUB_EVENT_NAME"] == "workflow_dispatch" else None
        allowed, reason = admit(GitHub(), now, int(os.environ["GITHUB_RUN_NUMBER"]),
                                int(os.environ["GITHUB_RUN_ID"]), os.environ["GITHUB_SHA"], slot=slot)
        if allowed and slot is not None:
            # The bounded REST history walk can cross the hourly cutoff.
            finished = datetime.now(UTC)
            if not valid_slot(slot, now, finished):
                allowed, reason = False, "Scheduler request expired during history check"
    else:
        allowed, reason = True, "Read-only branch rehearsal"
    print(reason)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
        print(reason, file=summary)
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print(f"allowed={str(allowed).lower()}", file=output)
        print(f"day={now.date()}", file=output)


if __name__ == "__main__":
    main()
