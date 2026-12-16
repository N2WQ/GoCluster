# GoCluster scheduler rehearsal

The isolated Worker calls only the scheduler-proof workflow on N2WQ/GoCluster
main. The workflow has empty permissions, no checkout and no publishing steps.
The current release schedule and ADR-0420 remain in force.

## Local checks

From this directory use Node 24, Python 3, actionlint and Wrangler 4.

```powershell
node --test test/scheduler.test.mjs
python -B test/test_workflow.py
actionlint ../../.github/workflows/scheduler-proof.yml
wrangler deploy --dry-run
```

The fixtures generate a disposable RSA key and replace fetch. No live credentials
are needed. Also exercise the scheduled handler in workerd with a mock outbound
service for both requests. Verify the cron timestamp, successful run ID and
exactly two POSTs. Node alone may accept unsupported redirect settings.

## Later activation with separate authorization

1. Review and merge the proof workflow to main. Confirm the release workflow is
   unchanged. Keep the Worker disconnected until the following controls are ready.
2. Register a private GitHub App owned by N2WQ. Disable webhooks. Install only
   on GoCluster with Actions read/write and required metadata. Grant no Contents
   write. Record its numeric App ID and installation ID. Resolve the App bot's
   numeric user ID via GitHub's users API for its slug followed by [bot].
   Confirm the login and bot type. Set repository Actions variable
   SCHEDULER_BOT_ID to this user ID, distinct from the two other IDs.
3. Use a dedicated Worker in the verified account. Confirm its name is unused,
   no HTTP routes, preview URLs, public endpoint or other bindings. Configure
   APP_ID and INSTALLATION_ID as decimal strings. Provision APP_KEY_PKCS8 as a
   Worker secret containing single-line base64 of the unencrypted PKCS#8 DER.
   Convert the downloaded GitHub PEM locally using a trusted key tool and pipe
   the result privately into secret provisioning. Never print it, put it on a
   command line, in chat, in the checkout or in a log. Protect the source PEM.
   Limit Worker deployment privileges. Anyone able to replace the code can read
   the key. Prepare bindings before enabling the cron. Verify the deployed
   version and trigger in the dashboard.
4. Observe actual cron deliveries at minute 30 from 08 through 23 UTC. Correlate
   the Worker slot and returned run ID with GitHub's run, original actor ID,
   triggering actor, main SHA at dispatch, timestamps and successful verify step.
   Compare multiple slots including a later delivery after a missed opportunity.
   Record delays and missing events separately. A dispatch response or a skipped
   job alone proves no identity check. Verify a human dispatch and rerun fail.
   Protect the repository variable and trust only reviewed workflow revisions.
   Stop before any production integration.

## Operations and rollback

Cloudflare may report a time such as 17:30:49 UTC. The Worker sends 17:30:00
as the slot and rejects it from 18:30:00 onward. Check the scheduled timestamp
in Cloudflare Cron Events when comparing GitHub runs.

Each invocation makes at most one token request and one dispatch, with a
10-second timeout per request. No redirects or application retries. An expired
slot fails. A repeated delivery may create a second harmless proof. The slot
is diagnostic input, never authority to release. For an unconfirmed dispatch,
inspect GitHub history before assuming failure. The next hourly invocation
is independent. Check the Worker invocation log, App installation, IDs,
permissions, GitHub API status and Actions history if evidence is missing.

Remove the cron and verify deliveries stop. Suspend the App installation in
GitHub to block access immediately, inspect in-flight jobs and audit Actions
history. Disable the proof workflow separately if needed. For suspected
exposure revoke the key, remove the Worker secret and investigate before
resuming. The App can also cancel, delete, disable or trigger other Actions
work in this repository. Rotation requires provisioning a replacement key,
verifying a proof, then revoking the old key. No release rollback is needed.
