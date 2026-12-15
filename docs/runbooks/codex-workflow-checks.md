# Codex Workflow Checks

This component lists shared agent workflow checks for the workflow/skill-doc lane. It
does not select a validation lane; `docs/dev-runbook.md` remains authoritative.

Run only checks triggered by the changed surface:

- For code map publication or shared hook changes, run
  `python -B scripts/test_commit_titles.py`, `python -B scripts/test_hook_refresh.py`
  and `python -B scripts/test_push_maps.py`. The last suite needs Go and uses
  disposable local repositories. Verify [hook status](commit-titles.md#check-and-enable)
  after an authorized installation or refresh.
- `python -B scripts/test_commit_titles.py` and
  `python -B scripts/commit_titles.py history HEAD` for changes to
  [commit title enforcement](commit-titles.md), its hooks or CI wiring;
- `scripts/check-workflow-contract.ps1 -BaselineRevision <approved-baseline>`
  for shared authority, routing, retired-requirement, reference, and Claude
  skill/reviewer invariants, plus mechanically representable push-CI, Codex-contract-CI,
  nightly-race, and CI-backstop documentation requirements;
- `scripts/test-workflow-contract.ps1` when the contract checker or its owned
  semantics change;
- `scripts/verify-codex-skills.ps1` after repo-managed skill or metadata edits;
- `scripts/test-measure-codex-workflow-context.ps1` when informational context
  measurement changes;
- `scripts/test-agentic-tools.ps1` and
  `scripts/test-pc92-dxspider-preflight.ps1` when tool/dependency preflight changes;
- `scripts/test-consolidate-and-build-pgo.ps1` and
  `scripts/test-launch-cluster.ps1` when executable-pair publication or launcher
  handoff changes;
- `actionlint (Get-ChildItem .github/workflows/*.yml | Select-Object
  -ExpandProperty FullName)` from PowerShell when GitHub Actions workflows
  change;
- PowerShell parser checks for changed scripts;
- targeted cross-reference and metadata/body checks;
- review shared policy and platform-specific routing for contradictions;
- final diff review and `git diff --check`.

Static checks do not prove conversational approval, classification, discovery,
validation sufficiency, genuine independence, or engineering quality. Do not
run Go validation solely because Codex workflow Markdown, skill metadata, or
workflow-checker scripts changed.
