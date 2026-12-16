# GoCluster release scheduler

The Worker requests [Automatic release](../../.github/workflows/release.yml)
on N2WQ/GoCluster main at minute 30 of hours 08 through 23 UTC. GitHub cron
requests the same checks. GitHub owns the shared daily limit, captured commit,
tests, publication and retention. The separate [proof workflow](../../.github/workflows/scheduler-proof.yml)
has no publication permissions and remains available for rollback.

## Local checks

From the repository root use Node 24, Python 3.11 or newer, the CI-pinned
actionlint and Wrangler 4. Use fixtures only. Running the production handler
with real credentials can initiate a release.

```powershell
node --test cloudflare/gocluster-scheduler/test/scheduler.test.mjs
python -B cloudflare/gocluster-scheduler/test/test_workflow.py
python -B -m unittest discover -s scripts/qualification
actionlint .github/workflows/*.yml
wrangler deploy --dry-run --config cloudflare/gocluster-scheduler/wrangler.toml
```

Exercise the scheduled handler in workerd with disposable RSA keys and a mock
outbound service. Expect one installation token request and one dispatch to
release.yml. Test a timestamp 49 seconds into the scheduled minute. Node alone
can accept unsupported redirect settings.

## Before activation

1. Confirm the private N2WQ GitHub App is installed only on GoCluster with
   Actions read/write and metadata read. No webhooks or Contents write.
   Verify the bot login gocluster-release-scheduler[bot] and numeric user ID
   369972313. Set the repository variable SCHEDULER_BOT_ID to that ID.
   An absent or different value disables App admission. Restrict administrative
   and branch write access to trusted maintainers.
2. Verify the dedicated gocluster-scheduler Worker has no public endpoint,
   preview URLs, routes or other bindings. Record its current proof version.
   Preserve APP_ID and INSTALLATION_ID as decimal strings and APP_KEY_PKCS8
   as a secret. The secret contains single-line base64 of unencrypted PKCS#8
   DER. For rotation convert the PEM locally, supply the secret privately and
   verify the new key before revoking the old key. Never print a credential or
   put it on the command line, in chat or in the checkout.
3. Complete the [release activation checks](../../scripts/README.md#automatic-release),
   including immutability, Latest, baseline, drafts and prior runs. Drain old
   runs before changing main. Merging the workflow enables automatic publication
   immediately through GitHub cron. Confirm the new workflow is active and CI
   passes on the exact revision before switching the Worker.
4. Deploy the reviewed Worker last. From this directory use Wrangler deploy
   with --keep-vars to preserve existing IDs and confirm the secret remains
   bound. Verify the live version, bindings and single cron. Do not start a
   manual production dispatch to test deployment.

## Confirm the outcome

Cloudflare may report 17:30:49 UTC. The Worker sends 17:30:00 as the slot.
Admission expires at 18:30:00 or UTC midnight, whichever comes first.
Each invocation allows one token request and at most one dispatch with
10-second request deadlines, no redirects and no application retries.

Correlate the Worker log's run ID with GitHub, original App actor, main SHA,
slot and first attempt. A successful dispatch proves only that GitHub accepted
the request. Check the original comparison, CI, race, native jobs, report,
published immutable Latest, exact tag commit, archives, checksums and cleanup
outcome. If unchanged, verify only eligible cleanup. Confirm later same-day
checks skip comparison and writes. Record any queue cancellation or incomplete
job evidence. A repeated delivery can create a separate run.

For an unconfirmed response inspect GitHub history. Never blindly repeat a
write or delete run records. Check App installation and IDs, key, Worker
invocations, UTC time and GitHub availability. See [ADR-0424](../../docs/decisions/ADR-0424-dual-release-scheduling.md).

## Rollback

Restore the recorded proof Worker version first, or disable the Worker cron.
Confirm which workflow receives the next trigger. Leave the GitHub workflow
and its dual-source history reader in place. Old schedule-only code rejects
dispatch records, even across the day boundary. Inspect queued and active runs
and drafts before further changes. Switching the Worker does not stop a run
already admitted, or the GitHub backup. To stop both sources disable Automatic
release and inspect any work already in progress.

Protect Worker deployment access. The App can also cancel, disable or delete
Actions work. For suspected compromise suspend the installation, revoke the
key, remove the Worker secret and audit Actions history before resuming.
