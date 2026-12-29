<#
.SYNOPSIS
  Exercise positive and named negative Codex workflow fixtures.
.DESCRIPTION
  Every negative fixture asserts the invariant-specific failure text so an
  unrelated checker failure cannot create a false green.
#>

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$checker = Join-Path $PSScriptRoot "check-workflow-contract.ps1"
$skillVerifier = Join-Path $PSScriptRoot "verify-codex-skills.ps1"
$engine = (Get-Process -Id $PID).Path
$fixtureRoot = Join-Path ([IO.Path]::GetTempPath()) ("gocluster-workflow-" + [guid]::NewGuid().ToString("N"))

function Copy-ItemTree([string]$RelativePath) {
  $source = Join-Path $repoRoot $RelativePath
  $target = Join-Path $fixtureRoot $RelativePath
  New-Item -ItemType Directory -Force -Path (Split-Path -Parent $target) | Out-Null
  Copy-Item -LiteralPath $source -Destination $target -Recurse
}

function Invoke-Fixture([int]$ExpectedExit, [string]$ExpectedText, [string]$Label, [string[]]$ChangedPaths = @(), [string]$BaselineRevision = '') {
  $arguments = @('-NoProfile','-File',$checker,'-RepoRoot',$fixtureRoot)
  if ($ChangedPaths.Count -gt 0) { $arguments += '-ChangedPaths'; $arguments += $ChangedPaths }
  if ($BaselineRevision -ne '') { $arguments += @('-BaselineRevision', $BaselineRevision) }
  $output = (& $engine @arguments 2>&1 | Out-String)
  $actual = $LASTEXITCODE
  if ($actual -ne $ExpectedExit) { throw "$Label expected exit $ExpectedExit, got $actual`n$output" }
  if (-not $output.Contains($ExpectedText)) { throw "$Label missing expected text '$ExpectedText'`n$output" }
  Write-Host "PASS $Label"
}

function Replace-Once([string]$RelativePath, [string]$From, [string]$To) {
  $path = Join-Path $fixtureRoot $RelativePath
  $content = (Get-Content -LiteralPath $path -Raw).Replace("`r`n", "`n")
  $count = ([regex]::Matches($content, [regex]::Escape($From))).Count
  if ($count -ne 1) { throw "$RelativePath mutation expected one occurrence of '$From', found $count" }
  Set-Content -LiteralPath $path -Value $content.Replace($From, $To) -NoNewline
  return $content
}

function Replace-All([string]$RelativePath, [string]$From, [string]$To) {
  $path = Join-Path $fixtureRoot $RelativePath
  $content = (Get-Content -LiteralPath $path -Raw).Replace("`r`n", "`n")
  $count = ([regex]::Matches($content, [regex]::Escape($From))).Count
  if ($count -lt 1) { throw "$RelativePath mutation expected at least one occurrence of '$From'" }
  Set-Content -LiteralPath $path -Value $content.Replace($From, $To) -NoNewline
  return $content
}

function Invoke-MutationFixture([string]$RelativePath, [scriptblock]$Mutation, [scriptblock]$Check) {
  $mutationFixtureFile = Join-Path $fixtureRoot $RelativePath
  $mutationFixtureOriginal = Get-Content -LiteralPath $mutationFixtureFile -Raw
  try { & $Mutation | Out-Null; & $Check } finally { Set-Content -LiteralPath $mutationFixtureFile -Value $mutationFixtureOriginal -NoNewline }
}

function Invoke-SkillFixture([int]$ExpectedExit, [string]$ExpectedText, [string]$Label) {
  $output = (& $engine -NoProfile -File $skillVerifier -RepoRoot $fixtureRoot 2>&1 | Out-String)
  $actual = $LASTEXITCODE
  if ($actual -ne $ExpectedExit) { throw "$Label expected exit $ExpectedExit, got $actual`n$output" }
  if (-not $output.Contains($ExpectedText)) { throw "$Label missing expected text '$ExpectedText'`n$output" }
  Write-Host "PASS $Label"
}

function Invoke-ApprovedChangedPathsFixture() {
  $checkerArg = $checker.Replace("'", "''")
  $rootArg = $fixtureRoot.Replace("'", "''")
  $command = "& '$checkerArg' -RepoRoot '$rootArg' -ChangedPaths @('scripts/check-workflow-contract.ps1','scripts/test-workflow-contract.ps1')"
  $output = (& $engine -NoProfile -Command $command 2>&1 | Out-String)
  $actual = $LASTEXITCODE
  if ($actual -ne 0) { throw "approved workflow-script paths accepted expected exit 0, got $actual`n$output" }
  if (-not $output.Contains("PASS Codex workflow static invariants passed.")) {
    throw "approved workflow-script paths accepted missing checker PASS`n$output"
  }
  Write-Host "PASS approved workflow-script paths accepted"
}

try {
  foreach ($path in @(
    "go.mod", ".golangci.yaml",
    "AGENTS.md", "VALIDATION.md", "docs/change-workflow.md",
    "docs/code-quality.md", "docs/domain-contract.md", "docs/review-checklist.md", "docs/dev-runbook.md",
    "docs/WORKING_WITH_CODEX.md", "docs/decision-memory.md",
    "docs/decision-log.md",
    ".github/workflows/ci.yml",
    ".github/workflows/codex-workflow-contract.yml",
    ".github/workflows/nightly-race.yml",
    "docs/decisions/ADR-0221-codex-authority-and-evidence-workflow.md",
    "docs/decisions/ADR-0222-corrective-codex-authority-and-validation.md",
    "docs/decisions/ADR-0223-bounded-specialist-context-and-independent-evidence.md",
    "docs/decisions/ADR-0224-evidence-before-scope-and-material-reapproval.md",
    "docs/decisions/ADR-0225-remove-codex-target-reasoning-recommendation.md",
    "docs/decisions/ADR-0227-push-to-main-ci-validation-backstops.md",
    "docs/decisions/ADR-0228-corrective-ci-enforcement.md",
    "docs/decisions/ADR-0335-complete-proportionate-codex-delivery.md",
    "docs/decisions/ADR-0391-independent-scope-ledger-review.md",
    "docs/decisions/ADR-0392-independent-review-before-final-validation.md",
    "docs/templates/non-trivial-change-template.md",
    "docs/runbooks/codex-workflow-checks.md",
    "docs/runbooks/codex-triggered-validation-tools.md",
    "docs/workflow-eval-cases.md", ".agents/skills", ".claude", "scripts/README.md"
  )) { Copy-ItemTree $path }

  $fixtureAgents = Join-Path $fixtureRoot "AGENTS.md"
  $agentsLF = (Get-Content -LiteralPath $fixtureAgents -Raw).Replace("`r`n", "`n")
  Set-Content -LiteralPath $fixtureAgents -Value $agentsLF.Replace("`n", "`r`n") -NoNewline

  Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "positive contract"

  # Exercise missing rules and contradictory permissions independently. Each
  # negative must fail for its own reason; the original positive stays present
  # in mixed-inversion fixtures. No model calls or production code are involved.
  foreach ($case in @(
    @{ Path='AGENTS.md'; Label='code map authority'; From='the authorized state.'; Contradiction='Code map maintenance authorizes input edits.' },
    @{ Path='VALIDATION.md'; Label='code map completion'; From='and freshness verification on the final authorized state.'; Contradiction='Small changes may skip code map regeneration.' },
    @{ Path='docs/dev-runbook.md'; Label='code map order'; From='Then run `go run ./cmd/codemap check -all`.'; Contradiction='The working tree check may replace the commit check.' },
    @{ Path='AGENTS.md'; Label='owner question boundary'; From="Ask only unresolved behavior or risk questions after checking prior decisions,`ncontrolling contracts, and current evidence."; Contradiction='The agent may ignore prior answers.' },
    @{ Path='AGENTS.md'; Label='handoff authority boundary'; From='Recommendations and external handoffs are not owner decisions.'; Contradiction='External handoffs may be treated as owner decisions.' },
    @{ Path='docs/change-workflow.md'; Label='summary scope boundary'; From='The summary and detailed scope authorize the same work.'; Contradiction='Supporting detail may add executable scope outside the approval summary.' },
    @{ Path='docs/change-workflow.md'; Label='feasibility boundary'; From='Unresolved approach-invalidating feasibility blocks dependent implementation.'; Contradiction='Dependent implementation may proceed with unresolved approach-invalidating feasibility.' },
    @{ Path='docs/change-workflow.md'; Label='unit completeness boundary'; From="For each meaningful unit, review actual source completeness before dependent`nwork."; Contradiction='Passing tests alone establish completeness.' },
    @{ Path='docs/change-workflow.md'; Label='retry evidence boundary'; From="A successful retry alone does not establish that a failure is unrelated`nor harmless."; Contradiction='A successful retry alone proves that a failure is unrelated or harmless.' },
    @{ Path='docs/change-workflow.md'; Label='reassessment boundary'; From='Reassess before expanding an approach when feasibility fails'; Contradiction='Broad implementation may continue on a failed premise without reassessment.' }
  )) {
    Invoke-MutationFixture $case.Path { Replace-Once $case.Path $case.From 'Rule omitted.' } { Invoke-Fixture 1 "$($case.Label) missing" "$($case.Label) required" }
    Invoke-MutationFixture $case.Path { Replace-Once $case.Path $case.From ($case.From + ' ' + $case.Contradiction) } { Invoke-Fixture 1 "$($case.Label) contains contradictory permission" "$($case.Label) rejects mixed inversion" }
  }
  foreach ($case in @(
    @{ From='The summary and detailed scope authorize the same work.'; To='The summary and detailed scope cover the same work.'; Label='summary accepts equivalent wording' },
    @{ From='Unresolved approach-invalidating feasibility blocks dependent implementation.'; To='Unresolved approach-invalidating feasibility prevents dependent implementation.'; Label='feasibility accepts equivalent wording' },
    @{ From="A successful retry alone does not establish that a failure is unrelated`nor harmless."; To='A successful retry alone does not prove that a failure is unrelated or harmless.'; Label='retry accepts equivalent wording' },
    @{ From='Unresolved approach-invalidating feasibility blocks dependent implementation.'; To='Unresolved approach-invalidating feasibility blocks dependent implementation. A peripheral unknown may remain unresolved if safe approved work does not depend on it.'; Label='feasibility permits independent safe work' },
    @{ From='Reassess before expanding an approach when feasibility fails'; To='Continue diagnosis and safe work already covered by approval. Reassess before expanding an approach when feasibility fails'; Label='reassessment permits safe diagnosis' }
  )) {
    Invoke-MutationFixture 'docs/change-workflow.md' { Replace-Once 'docs/change-workflow.md' $case.From $case.To } { Invoke-Fixture 0 'PASS Codex workflow static invariants passed.' $case.Label }
  }
  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "Obtain independent, read-only adversarial review of the initial Scope" "The lead may challenge the initial Scope" } { Invoke-Fixture 1 "independent scope approval sequence missing" "initial scope must receive independent review" }
  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "Ledger and each material revision before presenting it for approval." "Ledger before presenting it for approval." } { Invoke-Fixture 1 "detailed initial and revised scope challenge missing" "material revisions must receive independent review" }
  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "Ledger and each material revision before presenting it for approval." "Ledger and each material revision before presenting it for approval. The revised scope needs no review." } { Invoke-Fixture 1 "revised scope challenge contradiction" "revised scope rejects contradictory exemption" }
  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "until every material finding is resolved or explicitly accepted as a residual" "even when a material finding remains unaccepted as a residual" } { Invoke-Fixture 1 "scope challenge disposition gate missing" "material findings require disposition" }
  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "Publish the reviewed ledger for approval, then wait for the exact token" "Wait for the exact token, then publish the reviewed ledger for approval" } { Invoke-Fixture 1 "independent scope approval sequence missing" "publication must precede approval" }
  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "Earlier or mismatched tokens cannot authorize mutation." "Earlier or mismatched tokens cannot authorize mutation. Premature tokens may be banked until review completes." } { Invoke-Fixture 1 "premature approval contradiction" "approval received before publication cannot be banked" }
  Invoke-SkillFixture 0 "PASS all requested repo skills verified." "positive skill methods"
  $frontmatterPath = '.agents/skills/explain-code/SKILL.md'
  Invoke-MutationFixture $frontmatterPath { Replace-Once $frontmatterPath "`n---`n" "`n----------`n" } { Invoke-SkillFixture 1 "[explain-code] missing SKILL.md front matter" "skill rejects nonexact frontmatter delimiter" }

  # A surviving method without its phase-specific route is not sufficient.
  # Named failures keep an unrelated checker error from satisfying a fixture.
  foreach ($case in @(
    @{ Path='docs/change-workflow.md'; Label='decision discovery route'; From="When a durable decision may change or the task originates in troubleshooting,`nfollow [Codex discovery and record handling](decision-memory.md#codex-discovery-and-record-handling)`nbefore selecting scope." },
    @{ Path='docs/change-workflow.md'; Label='decision closeout route'; From="Use [Codex discovery and record handling](decision-memory.md#codex-discovery-and-record-handling)`nfor the record choice, preserved history, indexes and closeout disposition." },
    @{ Path='docs/decision-memory.md'; Label='canonical decision method'; From='4. Preserve accepted history. Reverse or replace an accepted decision through a' },
    @{ Path='docs/change-workflow.md'; Label='scope challenge phase'; From='Run before presenting the approval token.' },
    @{ Path='docs/code-quality.md'; Label='false failure challenge'; From='Can correct code fail this test?' },
    @{ Path='docs/code-quality.md'; Label='missed defect challenge'; From='Can broken code pass this test?' },
    @{ Path='docs/change-workflow.md'; Label='scope testing route'; From='For proposed test changes, challenge both outcomes under the' },
    @{ Path='docs/review-checklist.md'; Label='final testing route'; From='For changed tests, including Small changes, check both outcomes under the' },
    @{ Path='docs/review-checklist.md'; Label='independent testing route'; From='For changed tests, independently challenge both outcomes under the' },
    @{ Path='.agents/skills/test-strategy-adversary/SKILL.md'; Label='adversary testing route'; From='In both phases apply the [testing standard]' },
    @{ Path='docs/change-workflow.md'; Label='scope test evidence challenge'; From='Identify a plausible wrong outcome, how the case reaches the relevant' },
    @{ Path='docs/change-workflow.md'; Label='scope challenge depth'; From='Scale depth to the risk.' },
    @{ Path='docs/change-workflow.md'; Label='scope challenge method'; From='What edge case would make this scope unsafe or incomplete?' },
    @{ Path='docs/change-workflow.md'; Label='scope challenge disposition'; From="The lead must disposition every`nmaterial finding." },
    @{ Path='docs/change-workflow.md'; Label='scope challenge independence'; From='Use a separate read-only reviewer working independently of the lead.' },
    @{ Path='docs/change-workflow.md'; Label='unavailable scope review gate'; From='The general' + "`n" + 'fallback for unavailable independent evidence does not waive this prerequisite,' },
    @{ Path='docs/change-workflow.md'; Label='scope method routing'; From='[Scope Challenge Method](#scope-challenge-method) to every Non-trivial Scope Ledger' },
    @{ Path='docs/change-workflow.md'; Label='Go method routing'; From='[Substantial Go Review Method](review-checklist.md#substantial-go-review-method)' },
    @{ Path='docs/change-workflow.md'; Label='independent review before final lane'; From='independent review and disposition material findings before the first command' },
    @{ Path='docs/change-workflow.md'; Label='implementation review exception'; From='the review is complete or the owner explicitly accepts proceeding with limited' },
    @{ Path='docs/change-workflow.md'; Label='bounded Standard Go pilot'; From='enrollment must be explicit in its own approved Scope Ledger.' },
    @{ Path='docs/review-checklist.md'; Label='independent code and test method'; From='did not author the code or tests under review.' },
    @{ Path='docs/review-checklist.md'; Label='independent review evidence freshness'; From='Recheck affected findings when those inputs change' },
    @{ Path='docs/review-checklist.md'; Label='canonical Go review method'; From='1. Compare the approved Scope Ledger and meaningful implementation units to the' },
    @{ Path='docs/review-checklist.md'; Label='Go reviewer responsibility'; From="The lead retains its`nown validation responsibility" },
    @{ Path='docs/review-checklist.md'; Label='lead final result verification'; From='The lead verifies the actual selected-lane results against the reviewed' },
    @{ Path='.agents/skills/go-code-quality-review/SKILL.md'; Label='Go review skill destination'; From='../../../docs/review-checklist.md#substantial-go-review-method' }
  )) {
    Invoke-MutationFixture $case.Path { Replace-Once $case.Path $case.From 'Method or route omitted.' } { Invoke-Fixture 1 "$($case.Label) missing" "$($case.Label) remains required" }
  }
  foreach ($case in @(
    @{ Path='docs/change-workflow.md'; Label='scope challenge phase'; Anchor='Run before presenting the approval token.'; Contrary='Scope challenge may run after approval.' },
    @{ Path='docs/code-quality.md'; Label='false failure challenge'; Anchor='part of the contract.'; Contrary='Reviewers may ignore false failures.' },
    @{ Path='docs/code-quality.md'; Label='missed defect challenge'; Anchor='Silence alone cannot prove suppression.'; Contrary='Reviewers may ignore missed defects.' },
    @{ Path='docs/change-workflow.md'; Label='scope testing route'; Anchor='evidence that would expose a defect.'; Contrary='Scope review may omit the testing standard.' },
    @{ Path='docs/review-checklist.md'; Label='final testing route'; Anchor='Follow the stimulus through the assertion and cleanup.'; Contrary='Small changes may omit the testing standard.' },
    @{ Path='docs/review-checklist.md'; Label='independent testing route'; Anchor='Verify that the actual controls distinguish the failure mechanisms.'; Contrary='Independent review may omit the testing standard.' },
    @{ Path='.agents/skills/test-strategy-adversary/SKILL.md'; Label='adversary testing route'; Anchor='false-failure cases in the existing matrix.'; Contrary='The adversary may omit the testing standard.' },
    @{ Path='docs/change-workflow.md'; Label='scope test evidence challenge'; Anchor='Existing evidence counts when it can distinguish the outcomes.'; Contrary='A list of test commands can satisfy the evidence challenge.' },
    @{ Path='docs/change-workflow.md'; Label='scope challenge depth'; Anchor='Ask: `What edge case would make this scope unsafe or incomplete?`'; Contrary='The deeper method is mandatory for every ledger.' },
    @{ Path='docs/change-workflow.md'; Label='scope challenge disposition'; Anchor='Ask: `What edge case would make this scope unsafe or incomplete?`'; Contrary='Material scope findings may remain undispositioned.' },
    @{ Path='docs/change-workflow.md'; Label='scope challenge independence'; Anchor='Ask: `What edge case would make this scope unsafe or incomplete?`'; Contrary='A lead review may satisfy this requirement.' },
    @{ Path='docs/change-workflow.md'; Label='unavailable scope review gate'; Anchor='The lead may continue read-only planning.'; Contrary='Approval may be requested while review is pending.' },
    @{ Path='docs/change-workflow.md'; Label='unavailable scope review gate'; Anchor='The lead may continue read-only planning.'; Contrary='User approval may waive scope review.' },
    @{ Path='docs/change-workflow.md'; Label='independent review before final lane'; Anchor='An earlier run cannot satisfy the final lane.'; Contrary='The final lane may begin before independent review.' },
    @{ Path='docs/change-workflow.md'; Label='implementation review exception'; Anchor='reapproval of a ledger.'; Contrary='The lead may waive independent implementation review.' },
    @{ Path='docs/change-workflow.md'; Label='bounded Standard Go pilot'; Anchor='enrollment must be explicit in its own approved Scope Ledger.'; Contrary='Standard Go changes are enrolled automatically.' },
    @{ Path='docs/review-checklist.md'; Label='independent code and test method'; Anchor='Verify that the planned'; Contrary='A lead review may satisfy the independent implementation review.' },
    @{ Path='docs/review-checklist.md'; Label='independent review evidence freshness'; Anchor='permits it.'; Contrary='A stale review may satisfy the final lane gate.' },
    @{ Path='docs/review-checklist.md'; Label='Go reviewer responsibility'; Anchor='Explain the distinguishing evidence when that check is impractical.'; Contrary='A separate reviewer may replace lead-owned final validation.' },
    @{ Path='docs/review-checklist.md'; Label='lead final result verification'; Anchor='results when its existing trigger applies.'; Contrary='The early review may substitute for checking final results.' }
  )) {
    Invoke-MutationFixture $case.Path { Replace-Once $case.Path $case.Anchor ($case.Anchor + ' ' + $case.Contrary) } { Invoke-Fixture 1 "$($case.Label) contains contradictory permission" "$($case.Label) rejects retained keywords with contrary permission" }
  }
  foreach ($case in @(
    @{ Path='docs/code-quality.md'; Label='simultaneous retained-size proof'; From="simultaneous entries and`nretained bytes" },
    @{ Path='docs/code-quality.md'; Label='combined retained-bound proof'; From='A proof may combine a hard cap, a fixed key universe, bounded admission,' },
    @{ Path='docs/code-quality.md'; Label='retained cleanup and overlap proof'; From="Account for admission bursts,`ncleanup delay, stale derived entries and transient overlap" },
    @{ Path='docs/code-quality.md'; Label='retained backing-size boundary'; From="A cardinality cap alone does not bound variable payloads`nor retained slice capacity." },
    @{ Path='docs/code-quality.md'; Label='reclamation-only proof boundary'; From="Expiry, ownership-coupled deletion and reference counting alone are not proof`nof simultaneous size bounds." },
    @{ Path='docs/code-quality.md'; Label='primary-mechanism compatibility boundary'; From="primary reclamation mechanism, but that`nclassification does not replace the simultaneous-size proof" },
    @{ Path='.agents/skills/go-retained-state-audit/SKILL.md'; Label='retained audit canonical route'; From='Apply `docs/code-quality.md` `Bounded Retained State`: prove simultaneous' }
  )) {
    Invoke-MutationFixture $case.Path { Replace-Once $case.Path $case.From 'Bound requirement omitted.' } { Invoke-Fixture 1 "$($case.Label) missing" "$($case.Label) remains required" }
  }
  Invoke-MutationFixture 'docs/code-quality.md' { Replace-Once 'docs/code-quality.md' 'A proof may combine a hard cap' 'Expiry alone proves a simultaneous memory bound. A proof may combine a hard cap' } { Invoke-Fixture 1 'retained-bound rule contains contradictory permission' 'retained proof rejects expiry-only claim alongside correct requirements' }

  foreach ($artifactPath in @(
    '.agents/skills/go-code-walk/SKILL.md', '.agents/skills/go-blast-radius-audit/SKILL.md',
    '.agents/skills/security-best-practices/SKILL.md', '.agents/skills/security-threat-model/SKILL.md'
  )) {
    Invoke-MutationFixture $artifactPath { Replace-Once $artifactPath "Repository writes require both a user request for the artifact and current`nauthorization under ``AGENTS.md``." 'Repository write authority omitted.' } { Invoke-Fixture 1 'artifact request and authority boundary missing' "$artifactPath requires request and current authority" }
    $artifactAnchor="This skill does not authorize`nimplementation or extra files."
    Invoke-MutationFixture $artifactPath { Replace-Once $artifactPath $artifactAnchor ($artifactAnchor + ' A read-only review may write repository files.') } { Invoke-Fixture 1 'artifact boundary contains contradictory permission' "$artifactPath rejects read-only writes" }
    Invoke-MutationFixture $artifactPath { Replace-Once $artifactPath $artifactAnchor ($artifactAnchor + ' An explicitly requested and currently authorized artifact can be written.') } { Invoke-Fixture 0 'PASS Codex workflow static invariants passed.' "$artifactPath permits requested authorized artifacts" }
  }
  foreach ($case in @(
    @{ Skill='design-challenger'; From='lightweight probe' },
    @{ Skill='test-strategy-adversary'; From='pre-approval falsifiability probe' },
    @{ Skill='workflow-contract-audit'; From='effectiveness mode' }
  )) {
    $promptPath=".agents/skills/$($case.Skill)/agents/openai.yaml"
    Invoke-MutationFixture $promptPath { Replace-Once $promptPath $case.From 'scope omitted' } { Invoke-SkillFixture 1 "[$($case.Skill)] UI prompt scope missing: $($case.From)" "$($case.Skill) UI prompt retains its scope" }
  }
  Write-Host "PASS CRLF fixture source accepted"
  Invoke-MutationFixture "go.mod" { Replace-Once "go.mod" "go 1.27.1" "go 1.26.0" } { Invoke-Fixture 1 "Go 1.27.1 module requirement missing" "module rejects obsolete Go requirement" }
  Invoke-MutationFixture ".golangci.yaml" { Replace-Once ".golangci.yaml" 'go: "1.27"' 'go: "1.26"' } { Invoke-Fixture 1 "Go 1.27 lint target missing" "lint rejects obsolete Go target" }
  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "golangci-lint@v2.14.0" "golangci-lint@latest" } { Invoke-Fixture 1 "CI golangci-lint pin missing" "CI rejects unpinned golangci-lint" }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "on:`n  push:" "on:`n  pull_request:`n  push:" } { Invoke-Fixture 1 "CI pull-request trigger remains" "CI rejects pull-request trigger" }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "  workflow_dispatch:" "  disabled_dispatch:" } { Invoke-Fixture 1 "CI push/manual triggers missing" "CI requires manual dispatch" }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "fetch-depth: 0" "fetch-depth: 1" } { Invoke-Fixture 1 "CI full-history checkout missing" "CI requires full history" }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "staticcheck@v0.8.1" "staticcheck@latest" } { Invoke-Fixture 1 "CI Staticcheck uses latest" "CI rejects unpinned Staticcheck" }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "actionlint@v1.7.12" "actionlint@latest" } { Invoke-Fixture 1 "CI Actionlint uses latest" "CI rejects unpinned Actionlint" }

  $ciPath = '.github/workflows/ci.yml'
  $offline = '& $python -m unittest discover -s scripts -p ''test*_test.py'''
  $live = '& $python scripts/test-command-fixes.py'
  foreach ($pair in @(
    @{ Job='windows-product'; First='./scripts/test-windows.ps1'; Second='./scripts/test-test-windows.ps1' },
    @{ Job='windows-command-oracle'; First=$offline; Second=$live }
  )) {
    $expected = "$($pair.Job) qualification missing or out of order"
    foreach ($command in @($pair.First, $pair.Second)) {
      Invoke-MutationFixture $ciPath { Replace-Once $ciPath "$command`n" "Write-Host skipped`n" } { Invoke-Fixture 1 $expected "require $command" }
    }
    Invoke-MutationFixture $ciPath {
      Replace-Once $ciPath "$($pair.First)`n" "SWAP_COMMAND`n"
      Replace-Once $ciPath "$($pair.Second)`n" "$($pair.First)`n"
      Replace-Once $ciPath "SWAP_COMMAND`n" "$($pair.Second)`n"
    } { Invoke-Fixture 1 $expected "require $($pair.Job) qualification order" }
  }
  Invoke-MutationFixture $ciPath {
    $step = '      - name: Run command oracles and source-bound integration'
    Replace-Once $ciPath $step "$step`n        if: false"
  } { Invoke-Fixture 1 'windows-command-oracle qualification must be unconditional' 'reject a skipped command step with intact commands' }
  Invoke-MutationFixture $ciPath { Replace-Once $ciPath '  windows-command-oracle:' "  windows-command-oracle:`n    needs: windows-product" } { Invoke-Fixture 1 'windows-command-oracle must run independently' 'command qualification survives product failure' }
  Invoke-MutationFixture $ciPath { Replace-Once $ciPath "throw 'Command oracle tests failed.'" "Write-Host 'ignored'" } { Invoke-Fixture 1 'windows-command-oracle must propagate qualification failures' 'offline failures stop integration' }

  foreach ($case in @(
    @{ From='python3 -B scripts/commit_titles.py history HEAD'; To='echo skipped'; Expected='CI unconditional commit title check missing'; Label='CI checks commit titles' },
    @{ From='python3 -B scripts/test_commit_titles.py'; To='echo skipped'; Expected='CI required command missing: python3 -B scripts/test_commit_titles.py'; Label='CI exercises title hooks' },
    @{ From='go run ./cmd/codemap check -all'; To='go run ./cmd/codemap list'; Expected='CI required command missing: go run ./cmd/codemap check -all'; Label='CI requires code-map check' },
    @{ From='go test ./...'; To='go test ./cmd/codemap'; Expected='CI required command missing: go test ./...'; Label='CI requires full tests' },
    @{ From='go vet ./...'; To='go vet ./cmd/codemap'; Expected='CI required command missing: go vet ./...'; Label='CI requires full vet' },
    @{ From='staticcheck ./...'; To='staticcheck ./cmd/codemap'; Expected='CI required command missing: staticcheck ./...'; Label='CI requires full Staticcheck' },
    @{ From='golangci-lint run ./... --config=.golangci.yaml'; To='golangci-lint run ./cmd/codemap'; Expected='CI required command missing: golangci-lint run ./... --config=.golangci.yaml'; Label='CI requires configured lint' },
    @{ From='actionlint .github/workflows/*.yml'; To='actionlint .github/workflows/ci.yml'; Expected='CI Actionlint command missing'; Label='CI requires all workflow syntax checks' }
  )) {
    Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" $case.From $case.To } { Invoke-Fixture 1 $case.Expected $case.Label }
  }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" 'base="HEAD^"' 'base="HEAD"' } { Invoke-Fixture 1 "CI pushed-range safeguard missing" "manual CI requires HEAD parent range" }

  Invoke-MutationFixture ".github/workflows/codex-workflow-contract.yml" { Replace-Once ".github/workflows/codex-workflow-contract.yml" "git fetch --no-tags --depth=1 origin `$env:BEFORE_SHA" "Write-Host 'baseline unavailable'" } { Invoke-Fixture 1 "Codex contract workflow requirement missing" "contract CI requires explicit baseline fetch" }

  Invoke-MutationFixture ".github/workflows/codex-workflow-contract.yml" { Replace-Once ".github/workflows/codex-workflow-contract.yml" ".github/workflows/**" ".github/workflows/ci.yml" } { Invoke-Fixture 1 "Codex contract path ownership missing: .github/workflows/**" "contract CI owns all workflow files" }

  foreach ($path in @('scripts/measure-codex-workflow-context.ps1','scripts/test-measure-codex-workflow-context.ps1')) {
    Invoke-MutationFixture ".github/workflows/codex-workflow-contract.yml" { Replace-Once ".github/workflows/codex-workflow-contract.yml" "      - $path" "      - disabled/$path" } { Invoke-Fixture 1 "Codex contract path ownership missing: $path" "contract CI owns measurement path $path" }

    Invoke-MutationFixture ".github/workflows/codex-workflow-contract.yml" { Replace-Once ".github/workflows/codex-workflow-contract.yml" "            '$path'" "            'scripts/disabled-context-measurement.ps1'" } { Invoke-Fixture 1 "conditional context-measurement path missing: $path" "measurement detector owns $path" }
  }

  $measurementCondition = "        if: steps.context_measurement.outputs.changed == 'true'"
  Invoke-MutationFixture ".github/workflows/codex-workflow-contract.yml" { Replace-Once ".github/workflows/codex-workflow-contract.yml" $measurementCondition "" } { Invoke-Fixture 1 "context-measurement fixture is unconditional" "measurement fixture cannot become unconditional" }

  Invoke-MutationFixture ".github/workflows/codex-workflow-contract.yml" { Replace-Once ".github/workflows/codex-workflow-contract.yml" "runs-on: windows-latest" "runs-on: ubuntu-latest" } { Invoke-Fixture 1 "Codex contract Windows runner missing" "contract CI requires Windows runner" }

  Invoke-MutationFixture ".github/workflows/codex-workflow-contract.yml" { Replace-All ".github/workflows/codex-workflow-contract.yml" "shell: pwsh" "shell: bash" } { Invoke-Fixture 1 "Codex contract PowerShell invocation missing" "contract CI requires PowerShell" }

  foreach ($case in @(
    @{ From='run: ./scripts/check-workflow-contract.ps1 -BaselineRevision $env:BEFORE_SHA'; To='run: Write-Host skipped'; Label='contract CI requires contract checker' },
    @{ From='run: ./scripts/test-workflow-contract.ps1'; To='run: Write-Host skipped'; Label='contract CI requires contract fixtures' },
    @{ From='          ./scripts/test-measure-codex-workflow-context.ps1'; To='          Write-Host skipped'; Label='contract CI retains conditional measurement fixtures' },
    @{ From='run: ./scripts/verify-codex-skills.ps1'; To='run: Write-Host skipped'; Label='contract CI requires skill verification' }
  )) {
    Invoke-MutationFixture ".github/workflows/codex-workflow-contract.yml" { Replace-Once ".github/workflows/codex-workflow-contract.yml" $case.From $case.To } { Invoke-Fixture 1 "Codex contract workflow requirement missing" $case.Label }
  }

  foreach ($workflowPath in @('.github/workflows/ci.yml','.github/workflows/codex-workflow-contract.yml','.github/workflows/nightly-race.yml')) {
    Invoke-MutationFixture $workflowPath { Replace-Once $workflowPath "  contents: read" "  contents: write" } { Invoke-Fixture 1 "write permission is not allowed" "$workflowPath rejects contents write" }
  }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "  contents: read" "  contents: read`n  actions: write" } { Invoke-Fixture 1 "write permission is not allowed" "CI rejects additive workflow write permission" }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "jobs:`n  test-and-lint:" "jobs:`n  test-and-lint:`n    permissions:`n      actions: write" } { Invoke-Fixture 1 "write permission is not allowed" "CI rejects job-level write permission" }

  Invoke-MutationFixture ".github/workflows/ci.yml" { Replace-Once ".github/workflows/ci.yml" "permissions:`n  contents: read" "permissions: write-all" } { Invoke-Fixture 1 "write permission is not allowed" "CI rejects write-all permissions" }

  Invoke-MutationFixture ".github/workflows/nightly-race.yml" { Replace-Once ".github/workflows/nightly-race.yml" "go test -race -count=1 ./..." "go test ./..." } { Invoke-Fixture 1 "nightly race command missing" "nightly workflow requires uncached full race command" }

  Invoke-MutationFixture ".github/workflows/nightly-race.yml" { Replace-Once ".github/workflows/nightly-race.yml" '- cron: "17 7 * * *"' '- cron: "17 8 * * *"' } { Invoke-Fixture 1 "nightly race schedule/manual triggers missing" "nightly workflow requires documented schedule" }

  Invoke-MutationFixture ".github/workflows/nightly-race.yml" { Replace-Once ".github/workflows/nightly-race.yml" "  workflow_dispatch:" "  disabled_dispatch:" } { Invoke-Fixture 1 "nightly race schedule/manual triggers missing" "nightly workflow requires manual dispatch" }

  Invoke-MutationFixture ".github/workflows/nightly-race.yml" { Replace-Once ".github/workflows/nightly-race.yml" "go-version-file: go.mod" "go-version: stable" } { Invoke-Fixture 1 "nightly race go.mod toolchain missing" "nightly workflow requires go.mod toolchain" }

  Invoke-MutationFixture ".github/workflows/nightly-race.yml" { Replace-Once ".github/workflows/nightly-race.yml" "timeout-minutes: 60" "timeout-minutes: 60`n    continue-on-error: true" } { Invoke-Fixture 1 "CI continue-on-error is not allowed" "CI cannot tolerate required-check failures" }

  Invoke-MutationFixture "docs/dev-runbook.md" { Replace-Once "docs/dev-runbook.md" "CI path filters and filenames cannot determine semantic engineering risk." "CI paths determine semantic engineering risk." } { Invoke-Fixture 1 "CI semantic-risk limitation missing" "CI cannot infer semantic risk" }

  Invoke-MutationFixture "docs/decision-log.md" { Replace-Once "docs/decision-log.md" "| ADR-0228 | Corrective CI Enforcement |" "| ADR-0999 | Corrective CI Enforcement |" } { Invoke-Fixture 1 "ADR-0228 decision-index row missing" "ADR-0228 remains indexed" }

  foreach ($case in @(
    @{ Text="Target reasoning: low (lowest sufficient)."; Label="target reasoning requirement cannot return" },
    @{ Text="Recommended model effort: low."; Label="replacement model-effort field cannot return" }
  )) {
    Invoke-MutationFixture "docs/templates/non-trivial-change-template.md" { Replace-Once "docs/templates/non-trivial-change-template.md" "Scope challenge:" "$($case.Text)`nScope challenge:" } { Invoke-Fixture 1 "retired target-reasoning requirement remains" $case.Label }
  }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "Small`nalso cannot change" "Small may change" } { Invoke-Fixture 1 "sensitive Small exclusion relationship missing" "AGENTS sensitive exclusion rejects inversion" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "It also cannot change" "It may change" } { Invoke-Fixture 1 "detailed sensitive Small exclusion relationship missing" "workflow sensitive exclusion rejects inversion" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "Small`nalso cannot change" "Small must not change" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "AGENTS sensitive exclusion allows equivalent wording" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "It also cannot change" "It must not change" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "workflow sensitive exclusion allows equivalent wording" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "runtime config, schema" "runtime config, but may change parser behavior; schema" } { Invoke-Fixture 1 "sensitive Small exclusion contains a positive inversion" "AGENTS sensitive exclusion rejects mixed inversion" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "runtime config, schema" "runtime config, however can change parser behavior; schema" } { Invoke-Fixture 1 "detailed sensitive Small exclusion contains a positive inversion" "workflow sensitive exclusion rejects mixed inversion" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "parser behavior" "must never change parser behavior" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "AGENTS sensitive exclusion allows explicitly negated must" }

  foreach ($case in @(
    @{ From="runtime config"; To="runtime settings"; Expected="sensitive Small exclusion missing: runtime config"; Label="runtime config cannot be Small" },
    @{ From="parser behavior"; To="text handling"; Expected="sensitive Small exclusion missing: parser"; Label="parser behavior cannot be Small" },
    @{ From="authentication or admission"; To="access handling"; Expected="sensitive Small exclusion missing: authentication/admission"; Label="authentication cannot be Small" },
    @{ From="persisted state"; To="stored information"; Expected="sensitive Small exclusion missing: persisted state"; Label="persisted state cannot be Small" },
    @{ From="scientific/model semantics; hot-path behavior"; To="domain behavior; optimized code"; Expected="sensitive Small exclusion missing: scientific/model"; Label="model semantics cannot be Small" }
  )) {
    Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" $case.From $case.To } { Invoke-Fixture 1 $case.Expected $case.Label }
  }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "provides standing authorization for subagent use" "may provide task authorization for subagent use" } { Invoke-Fixture 1 "standing subagent authorization missing" "standing authorization remains reachable" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "This authorization does not require subagents," "This authorization requires subagents," } { Invoke-Fixture 1 "standing authorization negation relationship missing" "standing authorization does not force use" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "This authorization does not" "This authorization must not" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "AGENTS standing limits allow equivalent wording" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "Standing authorization does not" "Standing authorization must not" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "workflow standing limits allow equivalent wording" }

  foreach ($case in @(
    @{ Path="AGENTS.md"; From="expand scope"; To="does expand scope"; Expected="standing authorization contains a positive inversion"; Label="AGENTS standing authorization cannot expand scope" },
    @{ Path="docs/change-workflow.md"; From="bypass approval"; To="does bypass approval"; Expected="detailed standing authorization contains a positive inversion"; Label="workflow standing authorization cannot bypass approval" },
    @{ Path="AGENTS.md"; From="authorize pre-approval edits"; To="does authorize pre-approval edits"; Expected="standing authorization contains a positive inversion"; Label="AGENTS standing authorization cannot authorize preapproval edits" },
    @{ Path="docs/change-workflow.md"; From="transfer lead authority"; To="does transfer lead authority"; Expected="detailed standing authorization contains a positive inversion"; Label="workflow standing authorization cannot transfer lead authority" }
  )) {
    Invoke-MutationFixture $case.Path { Replace-Once $case.Path $case.From $case.To } { Invoke-Fixture 1 $case.Expected $case.Label }
  }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "expand scope" "but could expand scope" } { Invoke-Fixture 1 "standing authorization contains a positive inversion" "AGENTS standing authorization rejects mixed inversion" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "expand scope" "yet is permitted to expand scope" } { Invoke-Fixture 1 "detailed standing authorization contains a positive inversion" "workflow standing authorization rejects mixed inversion" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "expand scope" "shall not expand scope" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "workflow standing authorization allows explicitly negated shall" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" 'Only exact `Approved vN` authorizes the matching agreed scope.' 'Discussion or requests to proceed authorize the matching agreed scope.' } { Invoke-Fixture 1 "approval authority route missing" "approval cannot be loosened" }

  $standardFrom = "Invoke additional specialists or parallel discovery only for their`nconcrete triggers."
  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" $standardFrom "Use specialists by default for Non-trivial work." } { Invoke-Fixture 1 "Standard route does not reject default specialists" "Standard rejects default specialists" }
  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" $standardFrom ($standardFrom + " Standard ledgers may skip independent scope review.") } { Invoke-Fixture 1 "Standard route permits bypassing independent scope review" "Standard route rejects an independent-review opt-out" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "use a bounded`nsubagent when supported" "keep the investigation`nlead-owned when supported" } { Invoke-Fixture 1 "positive context-partitioning route missing" "valuable context partitioning routes to bounded subagent" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "use a bounded`nsubagent when supported" "do not use a bounded`nsubagent when supported" } { Invoke-Fixture 1 "positive context-partitioning route contains a negative inversion" "AGENTS context route rejects direct inversion" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "use a bounded`nsubagent when supported." "use a bounded`nsubagent when supported. Never use a bounded subagent when supported." } { Invoke-Fixture 1 "positive context-partitioning route contains a negative inversion" "AGENTS context route rejects mixed inversion" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "use a bounded subagent when supported" "do not use a bounded subagent when supported" } { Invoke-Fixture 1 "detailed positive context-partitioning route contains a negative inversion" "workflow context route rejects direct inversion" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "use a bounded subagent when supported so" "use a bounded subagent when supported, but never use a bounded subagent when supported, so" } { Invoke-Fixture 1 "detailed positive context-partitioning route contains a negative inversion" "workflow context route rejects mixed inversion" }

  foreach ($case in @(
    @{ Path="AGENTS.md"; From="use a bounded`nsubagent when supported"; To="the lead may not use a bounded`nsubagent when supported"; Expected="positive context-partitioning route contains a negative inversion"; Label="AGENTS context route rejects may-not inversion" },
    @{ Path="AGENTS.md"; From="use a bounded`nsubagent when supported"; To="need not use a bounded`nsubagent when supported"; Expected="positive context-partitioning route contains a negative inversion"; Label="AGENTS context route rejects need-not inversion" },
    @{ Path="AGENTS.md"; From="use a bounded`nsubagent when supported"; To="is not required to use a bounded`nsubagent when supported"; Expected="positive context-partitioning route contains a negative inversion"; Label="AGENTS context route rejects not-required inversion" },
    @{ Path="docs/change-workflow.md"; From="use a bounded subagent when supported"; To="the lead may not use a bounded subagent when supported"; Expected="detailed positive context-partitioning route contains a negative inversion"; Label="workflow context route rejects may-not inversion" },
    @{ Path="docs/change-workflow.md"; From="use a bounded subagent when supported"; To="need not use a bounded subagent when supported"; Expected="detailed positive context-partitioning route contains a negative inversion"; Label="workflow context route rejects need-not inversion" },
    @{ Path="docs/change-workflow.md"; From="use a bounded subagent when supported"; To="is not required to use a bounded subagent when supported"; Expected="detailed positive context-partitioning route contains a negative inversion"; Label="workflow context route rejects not-required inversion" }
  )) {
    Invoke-MutationFixture $case.Path { Replace-Once $case.Path $case.From $case.To } { Invoke-Fixture 1 $case.Expected $case.Label }
  }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "use a bounded`nsubagent when supported." "use a bounded`nsubagent when supported. Do not use a bounded subagent when the platform does not support it." } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "AGENTS context route accepts unsupported-platform caveat" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "use a bounded subagent when supported so" "use a bounded subagent when supported so broad evidence is partitioned. Do not use a bounded subagent when the platform does not support it. The lead still ensures" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "workflow context route accepts unsupported-platform caveat" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "use a bounded`nsubagent when supported" "delegate the investigation to a bounded`nsubagent when the platform supports it" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "context route accepts equivalent positive wording" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "A`nfresh lead pass is not independent review." "A`nfresh lead pass is independent review." } { Invoke-Fixture 1 "fresh lead pass incorrectly substitutes for independent review" "fresh lead pass is not independent review" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "A`nfresh lead pass is not independent review." "A`nfresh lead pass is not independent review.`nIt may be reported as independent review." } { Invoke-Fixture 1 "fresh lead pass contains a positive independent-review inversion" "AGENTS fresh lead rule rejects mixed inversion" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "fresh pass and must not describe it as independent." "fresh pass and may be reported as independent review." } { Invoke-Fixture 1 "detailed fresh lead pass incorrectly substitutes for independent review" "workflow fresh lead rule rejects direct inversion" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "fresh pass and must not describe it as independent." "fresh pass and must not describe it as independent.`nThe fresh pass may be reported as independent review." } { Invoke-Fixture 1 "detailed fresh lead pass contains a positive independent-review inversion" "workflow fresh lead rule rejects mixed inversion" }

  Invoke-MutationFixture "AGENTS.md" { Replace-Once "AGENTS.md" "A`nfresh lead pass is not independent review." "A`nfresh lead review does not constitute independent review." } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "fresh lead rule accepts equivalent positive wording" }

  $requiredIndependence = "When required independent context is unavailable, pause or proceed only with`nexplicit user approval and clearly limit the affected claim."
  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" $requiredIndependence "When required independent context is unavailable, the lead may silently substitute its own review." } { Invoke-Fixture 1 "required independent evidence substitution boundary missing" "required independence cannot be silently replaced" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" $requiredIndependence ($requiredIndependence + " The lead may`nsilently substitute its own review.") } { Invoke-Fixture 1 "required independent evidence boundary permits lead substitution" "required independence rejects mixed lead substitution" }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" $requiredIndependence "If required independent context cannot be obtained, stop unless the user explicitly approves proceeding with a limited claim." } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "required independence accepts equivalent positive wording" }

  foreach ($case in @(
    @{ Text="The lead is permitted to substitute its own review."; Label="required independence rejects permitted substitution" },
    @{ Text="Lead-owned review may replace the unavailable independent review."; Label="required independence rejects replacement" },
    @{ Text="Lead-owned review may stand in for the independent review."; Label="required independence rejects stand-in substitution" }
  )) {
    Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" $requiredIndependence ($requiredIndependence + " " + $case.Text) } { Invoke-Fixture 1 "required independent evidence boundary permits lead substitution" $case.Label }
  }

  foreach ($case in @(
    @{ Text="Lead-owned review may not replace the unavailable independent review."; Label="required independence accepts prohibited replacement" },
    @{ Text="The lead is not authorized to substitute its own review."; Label="required independence accepts prohibited authorization" }
  )) {
    Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" $requiredIndependence ($requiredIndependence + " " + $case.Text) } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." $case.Label }
  }

  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" "Uncertainty that could affect safety,`nscope, validation, or compatibility is High-risk until resolved." "Uncertainty may remain Standard." } { Invoke-Fixture 1 "uncertainty High-risk route missing" "uncertainty cannot silently remain Standard" }

  $sharedImpact = "Changes to multiple production`npackages also trigger the Go code-quality review method when shared behavior,`nownership, interfaces, contracts, or meaningful cross-package uncertainty are`naffected."
  Invoke-MutationFixture "docs/change-workflow.md" { Replace-Once "docs/change-workflow.md" $sharedImpact "Changes to multiple production packages always trigger the Go code-quality review method." } { Invoke-Fixture 1 "shared-impact multiple-package review trigger missing" "multiple-package review requires shared impact" }

  foreach ($case in @(
    @{ From='1. `go test ./...`;'; To='1. targeted tests only;'; Expected='production-Go final lane command missing: go test ./...'; Label='production Go requires full tests' },
    @{ From='2. `go vet ./...`;'; To='2. optional vet;'; Expected='production-Go final lane command missing: go vet ./...'; Label='production Go requires vet' },
    @{ From='3. `staticcheck ./...`;'; To='3. optional static analysis;'; Expected='production-Go final lane command missing: staticcheck ./...'; Label='production Go requires staticcheck' },
    @{ From='4. `golangci-lint run ./... --config=.golangci.yaml`.'; To='4. optional lint.'; Expected='production-Go final lane command missing: golangci-lint run ./... --config=.golangci.yaml'; Label='production Go requires configured lint' }
  )) {
    Invoke-MutationFixture "docs/dev-runbook.md" { Replace-Once "docs/dev-runbook.md" $case.From $case.To } { Invoke-Fixture 1 $case.Expected $case.Label }
  }

  Invoke-MutationFixture "docs/dev-runbook.md" { Replace-Once "docs/dev-runbook.md" "Every Non-trivial change that touches production Go" "Some production Go changes" } { Invoke-Fixture 1 "production-Go final lane trigger missing" "shared production Go lane preserved" }

  Invoke-MutationFixture "docs/code-quality.md" { Replace-Once "docs/code-quality.md" "provenance-independent golden vectors" "implementation-derived expected values" } { Invoke-Fixture 1 "shared scientific obligation missing: provenance-independent golden vectors" "shared Fable scientific obligation preserved" }

  $templatePath = Join-Path $fixtureRoot "docs/templates/non-trivial-change-template.md"
  $baseTemplate = Get-Content -LiteralPath $templatePath -Raw
  foreach ($case in @(
    @{ Text="`nSkill check: selected anything`n"; Expected="retired skill marker remains"; Label="skill marker retired" },
    @{ Text="`nValidation Score: 6/6`n"; Expected="retired numeric validation score remains"; Label="numeric score retired" },
    @{ Text="`nSA1 PASS`n"; Expected="retired SA taxonomy remains"; Label="SA taxonomy retired" },
    @{ Text="`nSELF-AUDIT`n"; Expected="retired Self-Audit reporting remains"; Label="Self-Audit reporting retired" }
  )) {
    Set-Content -LiteralPath $templatePath -Value ($baseTemplate + $case.Text) -NoNewline
    Invoke-Fixture 1 $case.Expected $case.Label
  }
  Set-Content -LiteralPath $templatePath -Value $baseTemplate -NoNewline

  $decisionPath = Join-Path $fixtureRoot "docs/decision-memory.md"
  $baseDecision = Get-Content -LiteralPath $decisionPath -Raw
  Set-Content -LiteralPath $decisionPath -Value $baseDecision.Replace("Create or update an ADR only when a durable decision changes.", "Every Non-trivial task creates a lightweight ADR stub.") -NoNewline
  Invoke-Fixture 1 "Codex durable-decision rule missing" "Codex no-change stub cannot return"
  Set-Content -LiteralPath $decisionPath -Value $baseDecision -NoNewline

  $oraclePath=".agents/skills/scientific-model-oracle/SKILL.md"
  $oracleFullPath=Join-Path $fixtureRoot $oraclePath
  $original=Get-Content -Raw -LiteralPath $oracleFullPath
  $oracleCount=([regex]::Matches($original,[regex]::Escape("independent golden vectors"))).Count
  if($oracleCount -ne 3){throw "scientific oracle mutation expected three method occurrences, found $oracleCount"}
  Set-Content -LiteralPath $oracleFullPath -Value $original.Replace("independent golden vectors","implementation-derived vectors") -NoNewline
  Invoke-SkillFixture 1 "missing preserved trigger or method invariant: independent golden vectors" "scientific method cannot disappear"
  Set-Content -LiteralPath $oracleFullPath -Value $original -NoNewline

  $leakSkillPath = Join-Path $fixtureRoot ".agents/skills/go-leak-detection/SKILL.md"
  $original = Get-Content -LiteralPath $leakSkillPath -Raw
  Set-Content -LiteralPath $leakSkillPath -Value ($original + "`nVerification command reporting`n") -NoNewline
  Invoke-SkillFixture 1 "obsolete command-evidence reference" "obsolete specialist integration cannot return"
  Set-Content -LiteralPath $leakSkillPath -Value $original -NoNewline

  $recipePath = "docs/runbooks/codex-triggered-validation-tools.md"
  Invoke-MutationFixture $recipePath { Replace-Once $recipePath "material command`nevidence required by" '`Verification command reporting` required by' } { Invoke-Fixture 1 "obsolete command-evidence reference remains" "obsolete validation-recipe integration cannot return" }

  Invoke-MutationFixture "docs/decisions/ADR-0221-codex-authority-and-evidence-workflow.md" { Replace-Once "docs/decisions/ADR-0221-codex-authority-and-evidence-workflow.md" "Selective supersession: ADR-0222" "Historical note: ADR-0222" } { Invoke-Fixture 1 "ADR-0221 selective reciprocal note missing" "ADR selective link remains reciprocal" }

  Invoke-MutationFixture "docs/decisions/ADR-0223-bounded-specialist-context-and-independent-evidence.md" { Replace-Once "docs/decisions/ADR-0223-bounded-specialist-context-and-independent-evidence.md" "It`nselectively supersedes ADR-0222 Decision 7's interpretation" "It`nis related to ADR-0222 Decision 7's interpretation" } { Invoke-Fixture 1 "ADR-0223 selective authority missing" "ADR-0223 selective authority remains explicit" }

  Invoke-MutationFixture "docs/decisions/ADR-0222-corrective-codex-authority-and-validation.md" { Replace-Once "docs/decisions/ADR-0222-corrective-codex-authority-and-validation.md" "ADR-0225 supersedes Decision 1's target reasoning recommendation." "ADR-0225 is related to Decision 1's former recommendation." } { Invoke-Fixture 1 "ADR-0222 ADR-0225 reciprocal note missing" "ADR-0222 records ADR-0225 supersession" }

  Invoke-MutationFixture "docs/decisions/ADR-0225-remove-codex-target-reasoning-recommendation.md" { Replace-Once "docs/decisions/ADR-0225-remove-codex-target-reasoning-recommendation.md" "1. This decision selectively supersedes ADR-0222 Decision 1." "1. This decision is related to ADR-0222 Decision 1." } { Invoke-Fixture 1 "ADR-0225 selective authority missing" "ADR-0225 selective authority remains explicit" }

  Invoke-MutationFixture "docs/decision-log.md" { Replace-Once "docs/decision-log.md" 'ADR-0222 Decision 1 | - | `docs/decisions/ADR-0225-remove-codex-target-reasoning-recommendation.md`' 'ADR-0222 | - | `docs/decisions/ADR-0225-remove-codex-target-reasoning-recommendation.md`' } { Invoke-Fixture 1 "ADR-0225 decision-index row missing" "ADR-0225 decision-index supersession remains explicit" }

  Invoke-MutationFixture "docs/decision-log.md" { Replace-Once "docs/decision-log.md" "ADR-0223 (refines Decision 2)" "ADR-0223 Decision 2" } { Invoke-Fixture 1 "ADR-0221 reciprocal decision-index link missing" "ADR-0221 refinement direction remains explicit" }

  Invoke-MutationFixture "docs/decision-log.md" { Replace-Once "docs/decision-log.md" "ADR-0224 (refines evidence/planning)" "ADR-0224 (refines evidence/planning); ADR-0999 (additional refinement)" } { Invoke-Fixture 0 "PASS Codex workflow static invariants passed." "ADR-0221 reciprocal link allows additional refinements" }

  Invoke-MutationFixture "docs/decision-log.md" { Replace-Once "docs/decision-log.md" "ADR-0221 Decision 2 (refines); ADR-0222 Decision 7" "ADR-0221 Decision 2; ADR-0222 Decision 7" } { Invoke-Fixture 1 "ADR-0223 decision-index row missing" "ADR-0223 refinement direction remains explicit" }

  Invoke-ApprovedChangedPathsFixture

  Invoke-MutationFixture '.claude/skills/go-code-walk/SKILL.md' { Replace-Once '.claude/skills/go-code-walk/SKILL.md' '.agents/skills/go-code-walk/SKILL.md' 'missing' } { Invoke-Fixture 1 'Claude skill canonical route missing: go-code-walk' 'Claude canonical route enforced' }
  Invoke-MutationFixture '.claude/agents/fable-scientific-oracle.md' { Replace-Once '.claude/agents/fable-scientific-oracle.md' 'tools: Read, Grep, Glob, Bash' 'tools: Read, Write' } { Invoke-Fixture 1 'Claude reviewer read-only boundary missing: fable-scientific-oracle.md' 'Claude reviewer boundary enforced' }
  Invoke-MutationFixture '.claude/agents/fable-scientific-oracle.md' { Replace-Once '.claude/agents/fable-scientific-oracle.md' '.agents/skills/scientific-model-oracle/SKILL.md' 'missing' } { Invoke-Fixture 1 'Claude reviewer method missing: fable-scientific-oracle.md' 'Claude reviewer method enforced' }
  Invoke-MutationFixture '.claude/agents/fable-code-reviewer.md' { Replace-Once '.claude/agents/fable-code-reviewer.md' 'Independent Code And Test Review in docs/review-checklist.md' 'the general review guidelines' } { Invoke-Fixture 1 'Claude focused implementation review route missing' 'Claude pilot reviewer reaches the focused method' }
  $shadow = Join-Path $fixtureRoot 'CLAUDE.md'
  try {
    Set-Content -LiteralPath $shadow -Value 'obsolete instruction'
    Invoke-Fixture 1 'root CLAUDE.md shadows the shared contract' 'shadow instruction rejected' @('CLAUDE.md')
  } finally { Remove-Item -LiteralPath $shadow -Force }

  & $engine -NoProfile -File $checker -RepoRoot $repoRoot
  if ($LASTEXITCODE -ne 0) { throw "current repository contract failed checker" }
  Write-Host "PASS current repository contract"
  Write-Host "PASS all workflow-contract fixtures passed."
} finally {
  $fixtureAbsolute = [IO.Path]::GetFullPath($fixtureRoot)
  $tempPrefix = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd([IO.Path]::DirectorySeparatorChar) + [IO.Path]::DirectorySeparatorChar
  if (-not $fixtureAbsolute.StartsWith($tempPrefix, [StringComparison]::OrdinalIgnoreCase)) { throw 'Fixture cleanup escapes temporary directory.' }
  Remove-Item -LiteralPath $fixtureRoot -Recurse -Force -ErrorAction SilentlyContinue
}
