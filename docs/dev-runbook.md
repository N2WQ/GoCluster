---
title: Development Validation Runbook
description: Shared validation lanes, native Windows execution, and evidence boundaries.
---

This runbook owns validation lane selection and commands for all repository
agents under the shared workflow.

For production browser console changes, the [site update runbook](../cloudflare/gocluster-pilot/PRODUCTION.md) explains asset preparation, Worker tests, manual publication, release evidence and rollback.

## Principles

- Task classification controls approval; touched surface and engineering risk
  control validation.
- Run the smallest useful targeted checks while working, then one complete
  selected lane on the final relevant state.
- Apply [code map completion](#code-map-completion) in every change lane.
- A missing required tool is a reported gap. Missing optional investigation
  tooling matters only when that investigation is required.
- Report observed results honestly. Do not infer runtime, performance, or
  scientific confirmation from code shape.

Triggered race, fuzz, benchmark, profile, semantic-navigation, dependency, and
leak-investigation recipes live in
`docs/runbooks/codex-triggered-validation-tools.md` for all agents.

## Release coverage

Every authorized change includes the [release documentation check](runbooks/release-impact.md).
Run `python -B scripts/release_notes.py check --worktree` before closeout and
`python -B scripts/release_notes.py check` on committed work. Run
`python -B scripts/test_release_notes.py` when changing this gate.
Review the actual explanations and defaults against tests and implementation.

## Code Map Completion

For Small and approved Non-trivial changes, use the final authorized source
and documentation, including decision records. Preserve unrelated edits.
If other work affects map inputs or outputs, isolate the intended changes
in a clean checkout before generating. If that state cannot be established,
report the validation gap and stop.

As the final validation write, run `go run ./cmd/codemap generate -all`.
Then run `go run ./cmd/codemap check -all`. Require both commands to succeed,
review the complete diff including the generated Markdown and run
`git diff --check`. Repeat both commands and review after any later input
change, including review fixes.

This procedure is independent of Go test and analysis requirements. Ignore
only the required generated map outputs when selecting a lane for the
underlying change. Other generated artifacts retain their usual routing.

When a commit is authorized, include its required map updates with the
matching inputs. Verify the actual commit before publication with
`python -B scripts/push_maps.py HEAD` from a trusted checkout, substituting
the outgoing commit ID if different from HEAD. This catches omitted files
even when the working tree passes. The [installed hook](runbooks/commit-titles.md)
also checks the outgoing tip for updates to `refs/heads/main`. Neither
validation nor a passing hook authorizes a commit or push.

## Local Analyzer Toolchain Compatibility

Staticcheck and golangci-lint must support the Go toolchain used to load packages.
An older analyzer can fail on newer export data or panic before reporting source
issues. Check `go version`, `staticcheck -version`, and `golangci-lint --version`
before interpreting such failures as code defects.

Use Go 1.27.1 or newer in the Go 1.27 series, Staticcheck 2026.2.1
(`v0.8.1`), and golangci-lint 2.14.0. These versions are pinned in CI and
were verified with Go 1.27.1 on native Windows and Ubuntu 24.04 under WSL2.
Install the analyzers with the matching Go toolchain:

```powershell
go version
go install honnef.co/go/tools/cmd/staticcheck@v0.8.1
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0
staticcheck ./...
golangci-lint run ./... --config=.golangci.yaml
```

Each check must exit successfully; a loader failure or panic is not a clean lint
result. Do not retain the former Go 1.26.2 workaround for this checkout:
the module now requires Go 1.27.1. See
[TSR-0038](troubleshooting/TSR-0038-lint-analyzer-toolchain-compatibility.md)
for the original failure and subsequent repair, and
[environment setup](ENVIRONMENT.md#development-tools-and-wsl) for platform
dependencies and remaining machine-local setup.

## Native Windows Test Execution

For native Windows package tests, use the stable-path runner in place of the
lane's `go test ./...` command:

```powershell
pwsh -NoProfile -File scripts/test-windows.ps1
```

For a full race run use `-Race`; for targeted checks invoke the script with
`-Packages ./peer,./internal/cluster`, optional `-Run '<test regex>'`, and
`-Timeout 180s`. The runner compiles each selected package and executes saved
test binaries from stable paths in the package source directories. Tests run
without result caching, packages without tests are build-checked, and failures
stop the run. Existing vet, Staticcheck, lint and other lane requirements still
apply. CI/Linux commands remain as listed below. Commands requiring additional
Go test flags (such as coverage, fuzzing, or benchmarks) need separate selection.

First use `-PrepareOnly` to build without running tests and print full paths
for manual Windows Firewall approval. Ordinary and race builds reuse the paths;
the runner does not modify firewall settings. See the
[script guide](../scripts/README.md#windows-tests-with-stable-firewall-paths)
for paths, prerequisites, helper binaries, locking, and policy limitations.

When first-party `internal/cluster` is selected, preparation also builds and
prints its separately compiled real-main child. The child keeps a plain build
under ordinary and race parents. Its fixed image directory is separate from
temporary fixture configuration/data. Windows execution requires this runner;
a missing prepared child fails before fixture listeners, without a temporary
image fallback. A new checkout or newly prepared path can require initial
machine-local approval. See [TSR-0130](troubleshooting/TSR-0130-main-test-firewall-path.md).

The native runner forwards its actual PowerShell image privately to diagnostic
fixtures and restores the caller's prior variable state. Do not set a substitute
image to hide a failed native launch. PowerShell's Windows-host architecture
and Go's host/target architecture are recorded separately. Ordinary
checkout-relative fixture paths do not waive controlled qualification paths.
See [native test ownership](decisions/ADR-0314-ordinary-fixture-paths-and-native-test-ownership.md).

## CI Backstops

For changes to Telnet HELP output, its reviewed screens or command checks,
run the [paired HELP checks](runbooks/testing-architecture.md#telnet-help-changes)
before publication. Include wording-only edits. Go and Python can each pass
against separate expectations while disagreeing on the reply.

The [testing architecture runbook](runbooks/testing-architecture.md) owns explicit
command and maintained-module selections, required case identities, fixture
isolation and reduction accounting. Root `./...` does not run local Paho/SQLite
module tests. Windows product/command and dependency jobs extend the backstop
without replacing risk-triggered local validation.

Push-to-`main` CI is post-push verification. It can detect an invalid commit
after it lands, but it cannot prevent that commit from temporarily reaching
`main`. The nightly full race suite is a broad regression backstop; it does not
replace race validation triggered locally by concurrency, shared-state,
lifecycle, cancellation, queue, timer, or shutdown changes.

Both workflows also run the connected Custom SCP producer-to-consumer regression:
ordinary execution in push/manual CI and race execution in nightly/manual CI.
The stages run sequentially with one fresh database and matching run identity,
without test-result caching. Exact test-selection checks reject missing tests,
and either stage's failure fails the job. Plain `go test ./...` exercises those
tests with independent fixtures and does not establish the connected handoff.
See the [Custom SCP regression runbook](runbooks/custom-scp-regression.md) for
readback, delivery evidence and the native Windows runner.

CI path filters and filenames cannot determine semantic engineering risk. They
do not replace targeted tests during implementation or the Scope Ledger's
selection of fuzzing, benchmarks, pprof, runtime-config checks,
provenance-independent scientific or model vectors, evaluations, and other
validation required by the touched behavior. These backstops do not change the shared approval, validation, or workflow contract.

## Documentation-only Markdown

Use this lane only when all changed files are ordinary Markdown documentation
and the change does not touch workflow contracts, code, config, scripts, CI,
schemas, generated artifacts, runtime data, or runtime contracts.

1. Check changed terms, links, and cross-references.
2. Review the diff for documentation-only scope and internal consistency.
3. Run `git diff --check`.

Do not run Go tests, vet, static analysis, lint, race, fuzz, benchmarks, or
profiles solely because Markdown changed.

## Workflow And Skill Documentation

Use this lane for executor contracts, workflow docs, validation rules,
runbooks, review checklists, templates, repo-managed skills, and their
structured metadata.

1. Run targeted text, ownership, trigger, and cross-reference checks.
2. Run the applicable executor workflow checker and its positive/negative
   fixtures.
3. Validate changed skill metadata and referenced assets.
4. Review shared-document changes for cross-executor semantic drift.
5. Review the final diff and run `git diff --check`.

All agents use `docs/runbooks/codex-workflow-checks.md`. Review Claude
entry points, agent tool grants, and canonical skill references when changed.

Do not run Go validation solely because workflow Markdown, skill Markdown, or
skill metadata changed. If the diff changes scripts, add the script lane. If it
changes runtime surfaces, use the applicable code/config/mixed lane.

## Script-only

Use this lane when scripts change without changing Go code, runtime config, CI,
schemas, generated artifacts, or runtime-consumed data.

1. Parse or syntax-check each changed script with its native engine.
2. Run the narrow positive and negative fixtures owned by the script.
3. Review failure behavior, command output, and script documentation.
4. Run `git diff --check`.

Do not infer Go validation from a script extension or from a script that checks
workflow text. Beyond code map completion, run Go commands only if the script
changes Go build, test, generation, or runtime behavior.

## Small Go Change

1. Run the targeted package test or checker when available.
2. Run `go test ./...`.

Add `go vet ./...` and `staticcheck ./...` when exported, shared, parsing, or
cross-package behavior can be affected.

## Non-trivial Code, Config, Or Mixed Change

Every Non-trivial change that touches production Go runs targeted
package tests during implementation and this complete baseline once on the
final relevant state:

1. `go test ./...`;
2. `go vet ./...`;
3. `staticcheck ./...`;
4. `golangci-lint run ./... --config=.golangci.yaml`.

When independent implementation review applies, follow
[Review And Validation](change-workflow.md#review-and-validation) before
starting the complete baseline and its selected final checks.

Add as applicable:

- config/YAML rigor checks for first-party runtime configuration;
- comment-intent checks for support-critical Go;
- `go test -race ./...` for concurrency, lifecycle, or shared state;
- fuzzing for parser or protocol changes;
- benchmarks and pprof for performance claims.

For Non-trivial config or mixed changes with no production Go diff,
select the commands required by the actual non-Go surface rather than inferring
Go tests.

Run only commands relevant to the changed behavior. Report unavailable required
tools and failed or skipped checks rather than substituting a pass.

## Review Fixes

After a review fix, rerun affected targeted checks. Rerun the complete selected
lane only if the fix can invalidate broader evidence, such as shared behavior,
build configuration, interfaces, concurrency, or cross-package contracts.
