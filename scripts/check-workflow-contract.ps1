<#
.SYNOPSIS
  Check mechanically representable Codex workflow invariants.
.DESCRIPTION
  Verifies canonical files, authority routes, positive and negative risk
  routing, retired Codex-only requirements, references, and optional changed-
  path exclusions. It cannot prove conversational compliance or engineering
  quality.
.PARAMETER RepoRoot
  Repository root to inspect.
.PARAMETER BaselineRevision
  Optional Git revision used to derive changed paths.
.PARAMETER ChangedPaths
  Optional explicit changed-path list, primarily for fixtures.
#>

[CmdletBinding()]
Param(
  [string]$RepoRoot = "",
  [string]$BaselineRevision = "",
  [string[]]$ChangedPaths = @()
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if ($RepoRoot -eq "") { $RepoRoot = Join-Path $PSScriptRoot ".." }
$root = (Resolve-Path -LiteralPath $RepoRoot).Path
$failures = [System.Collections.Generic.List[string]]::new()

function Add-Failure([string]$Message) {
  $failures.Add($Message)
  Write-Host "FAIL $Message"
}

function Get-RepoText([string]$Path) {
  $full = Join-Path $root $Path
  if (-not (Test-Path -LiteralPath $full -PathType Leaf)) {
    Add-Failure "missing required file: $Path"
    return ""
  }
  return (Get-Content -LiteralPath $full -Raw).Replace("`r`n", "`n")
}

function Require-Text([string]$Path, [string]$Text, [string]$Required, [string]$Label) {
  if (-not $Text.Contains($Required)) { Add-Failure "$Label [$Path]" }
}

function Require-Pattern([string]$Path, [string]$Text, [string]$Pattern, [string]$Label) {
  if ($Text -notmatch $Pattern) { Add-Failure "$Label [$Path]" }
}

function Forbid-Pattern([string]$Path, [string]$Text, [string]$Pattern, [string]$Label) {
  if ($Text -match $Pattern) { Add-Failure "$Label [$Path]" }
}

function Get-MarkdownSection([string]$Text, [string]$Heading) {
  $pattern = "(?ms)^$([regex]::Escape($Heading))\s*`n(.*?)(?=^#{1,6}\s|\z)"
  $match = [regex]::Match($Text, $pattern)
  if (-not $match.Success) { return "" }
  return $match.Groups[1].Value
}

function Get-PatternGroup([string]$Path, [string]$Text, [string]$Pattern, [string]$Group, [string]$Label) {
  $match = [regex]::Match($Text, $Pattern)
  if (-not $match.Success) {
    Add-Failure "$Label [$Path]"
    return ""
  }
  return $match.Groups[$Group].Value
}

function Normalize-RelationshipText([string]$Text) {
  return ([regex]::Replace($Text, '\s+', ' ')).Trim()
}

function Check-WorkflowPermissions([string]$Path, [string]$Text) {
  $lines = $Text -split "`n"
  for ($i = 0; $i -lt $lines.Count; $i++) {
    $match = [regex]::Match($lines[$i], '^(?<indent>\s*)permissions:\s*(?<inline>.*)$')
    if (-not $match.Success) { continue }
    $indent = $match.Groups['indent'].Value.Length
    $inline = $match.Groups['inline'].Value.Trim()
    $normalizedInline = $inline.Replace("'", "").Replace('"', '')
    if ($normalizedInline -match '(?i)\bwrite-all\b|:\s*write(?:\s*[,}]|\s*$)') {
      Add-Failure "write permission is not allowed [$Path]"
    }
    if ($inline -ne '') { continue }
    for ($j = $i + 1; $j -lt $lines.Count; $j++) {
      $line = $lines[$j]
      if ($line.Trim() -eq '' -or $line.TrimStart().StartsWith('#')) { continue }
      $entry = [regex]::Match($line, '^(?<indent>\s*)(?<key>[A-Za-z0-9_-]+):\s*(?<value>[^#\s]+)')
      $lineIndent = ([regex]::Match($line, '^\s*')).Value.Length
      if ($lineIndent -le $indent) { break }
      $value = $entry.Groups['value'].Value.Trim("'`"")
      if ($entry.Success -and $value -eq 'write') {
        Add-Failure "write permission is not allowed [$Path]"
      }
    }
  }
}

$requiredFiles = @(
  "go.mod",
  ".golangci.yaml",
  "AGENTS.md",
  "VALIDATION.md",
  "docs/change-workflow.md",
  "docs/code-quality.md",
  "docs/review-checklist.md",
  "docs/dev-runbook.md",
  "docs/WORKING_WITH_CODEX.md",
  "docs/decision-memory.md",
  "docs/templates/non-trivial-change-template.md",
  "docs/runbooks/codex-workflow-checks.md",
  "docs/runbooks/codex-triggered-validation-tools.md",
  "docs/workflow-eval-cases.md",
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
  ".agents/skills/README.md",
  "scripts/README.md"
)
$text = @{}
foreach ($path in $requiredFiles) { $text[$path] = Get-RepoText $path }

$agents = $text["AGENTS.md"]
$workflow = $text["docs/change-workflow.md"]
$runbook = $text["docs/dev-runbook.md"]
$codeQuality = $text["docs/code-quality.md"]
$decisionMemory = $text["docs/decision-memory.md"]
$adr0221 = $text["docs/decisions/ADR-0221-codex-authority-and-evidence-workflow.md"]
$adr0222 = $text["docs/decisions/ADR-0222-corrective-codex-authority-and-validation.md"]
$adr0223 = $text["docs/decisions/ADR-0223-bounded-specialist-context-and-independent-evidence.md"]
$adr0224 = $text["docs/decisions/ADR-0224-evidence-before-scope-and-material-reapproval.md"]
$adr0225 = $text["docs/decisions/ADR-0225-remove-codex-target-reasoning-recommendation.md"]
$adr0223Decision = Get-MarkdownSection $adr0223 "## Decision"
$adr0225Decision = Get-MarkdownSection $adr0225 "## Decision"
$decisionLog = $text["docs/decision-log.md"]
$ciWorkflow = $text[".github/workflows/ci.yml"]
$contractWorkflow = $text[".github/workflows/codex-workflow-contract.yml"]
$raceWorkflow = $text[".github/workflows/nightly-race.yml"]
$adr0227 = $text["docs/decisions/ADR-0227-push-to-main-ci-validation-backstops.md"]
$adr0228 = $text["docs/decisions/ADR-0228-corrective-ci-enforcement.md"]

# Guard representable relationships in the current policy owners. These are
# deliberately bounded text checks, not a semantic parser or agent evaluation.
$communication = Normalize-RelationshipText (Get-MarkdownSection $agents "### Communicating with the owner")
$deliveryPolicy = Normalize-RelationshipText $workflow
$deliveryGuards = @(
  @{ Path='AGENTS.md'; Text=(Normalize-RelationshipText (Get-MarkdownSection $agents '## Implementation And Closeout')); Label='code map authority';
     Required='Every authorized Small change and every approved Non-trivial scope includes the required generated code map updates.*standing authorization covers only the generated Markdown outputs for the authorized state\.';
     Forbidden='Code map maintenance (?:authorizes|permits) (?:input edits|unrelated changes|automatic commits)' },
  @{ Path='VALIDATION.md'; Text=(Normalize-RelationshipText $text['VALIDATION.md']); Label='code map completion';
     Required='Every Small and Non-trivial change requires successful code map regeneration and freshness verification on the final authorized state\..*Repeat both steps after later changes to map inputs\..*A skipped or failed step blocks completion\.';
     Forbidden='(?:Small changes|Non-trivial changes|Agents) (?:may|can) skip code map (?:regeneration|verification)' },
  @{ Path='docs/dev-runbook.md'; Text=(Normalize-RelationshipText (Get-MarkdownSection $runbook '## Code Map Completion')); Label='code map order';
     Required='As the final validation write, run `go run \./cmd/codemap generate -all`\. Then run `go run \./cmd/codemap check -all`\..*Verify the actual commit before publication with `python -B scripts/push_maps\.py HEAD`';
     Forbidden='(?:The )?working tree check (?:can|may) replace (?:the )?commit check' },
  @{ Path='AGENTS.md'; Text=$communication; Label='owner question boundary';
     Required='(?i)Ask only unresolved behavior or risk questions after checking prior decisions, controlling contracts, and current evidence\.';
     Forbidden='(?i)\b(?:The agent|Codex) (?:may|can) ignore prior (?:answers|decisions)\b' },
  @{ Path='AGENTS.md'; Text=$communication; Label='handoff authority boundary';
     Required='(?i)Recommendations and external handoffs are not owner decisions\.';
     Forbidden='(?i)\b(?:Recommendations|External handoffs) (?:are|may be (?:treated|recorded) as) owner decisions\b' },
  @{ Path='docs/change-workflow.md'; Text=$deliveryPolicy; Label='summary scope boundary';
     Required='(?i)The summary and detailed scope (?:authorize|cover) the same work\.';
     Forbidden='(?i)\b(?:Supporting|Engineering) detail (?:may|can) add executable scope (?:absent from|outside) the approval summary\b' },
  @{ Path='docs/change-workflow.md'; Text=$deliveryPolicy; Label='feasibility boundary';
     Required='(?i)Unresolved approach-invalidating feasibility (?:blocks|prevents) dependent implementation\.';
     Forbidden='(?i)\bDependent (?:implementation|work) (?:may|can) (?:proceed|continue) (?:with|despite) unresolved approach-invalidating feasibility\b' },
  @{ Path='docs/change-workflow.md'; Text=$deliveryPolicy; Label='unit completeness boundary';
     Required='(?i)For each meaningful unit, review actual source completeness before dependent work\.';
     Forbidden='(?i)\bPassing (?:tests|checks) alone (?:establish|prove) completeness\b' },
  @{ Path='docs/change-workflow.md'; Text=$deliveryPolicy; Label='retry evidence boundary';
     Required='(?i)A successful retry alone does not (?:establish|prove) that a failure is unrelated or harmless\.';
     Forbidden='(?i)\bA successful retry alone (?:establishes|proves) that a failure is unrelated or harmless\b' },
  @{ Path='docs/change-workflow.md'; Text=$deliveryPolicy; Label='reassessment boundary';
     Required='(?i)Reassess before expanding an approach when feasibility fails';
     Forbidden='(?i)\bBroad implementation (?:may|can) continue on a failed premise without reassessment\b' }
)
foreach ($guard in $deliveryGuards) {
  Require-Pattern $guard.Path $guard.Text $guard.Required "$($guard.Label) missing"
  Forbid-Pattern $guard.Path $guard.Text $guard.Forbidden "$($guard.Label) contains contradictory permission"
}
Require-Text "docs/decisions/ADR-0221-codex-authority-and-evidence-workflow.md" $adr0221 'ADR-0335-complete-proportionate-codex-delivery.md' 'ADR-0221 delivery refinement link missing'
Require-Text "docs/decisions/ADR-0224-evidence-before-scope-and-material-reapproval.md" $adr0224 'ADR-0335-complete-proportionate-codex-delivery.md' 'ADR-0224 delivery refinement link missing'
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0335 \|.*\| Accepted \|.*ADR-0221.*ADR-0224' 'ADR-0335 decision-index row missing'

Require-Text "AGENTS.md" $agents 'Only exact `Approved vN` authorizes the matching agreed scope.' "approval authority route missing"
$authority = Normalize-RelationshipText (Get-MarkdownSection $agents "## Non-trivial Authority")
Require-Pattern "AGENTS.md#Non-trivial Authority" $authority 'Obtain independent, read-only adversarial review of the initial Scope Ledger and each material revision\..*withhold the approval request and token\..*Publish the reviewed ledger for approval, then wait for the exact token' "independent scope approval sequence missing"
Require-Text "AGENTS.md#Non-trivial Authority" $authority 'A token received before publication cannot authorize mutation.' "premature approval boundary missing"
Require-Text "AGENTS.md" $agents "Only explicitly agreed items are executable." "agreed-scope authority missing"
Require-Pattern "AGENTS.md" $agents 'Stop\s+and obtain revised approval' "scope-expansion reapproval route missing"
Require-Text "AGENTS.md" $agents "validation follows the touched surface" "touched-surface validation authority missing"
Require-Text "AGENTS.md" $agents "Read-only explanation, review, audit, diagnosis, and prioritization" "read-only route missing"
Require-Text "AGENTS.md" $agents "A bounded coherent change may remain one slice." "meaningful slicing safeguard missing"
Require-Pattern "AGENTS.md" $agents 'Broad\s+refactor-shaped scope is not approval-ready' "broad-refactor refusal missing"
Require-Pattern "AGENTS.md" $agents 'never claim a check or behavior\s+that was not actually observed' "claim-evidence rule missing"
Require-Pattern "AGENTS.md" $agents 'High-risk work requires a fresh final verification pass' "high-risk fresh verification missing"

$agentRoutes = Get-MarkdownSection $agents "## Work Routes"
$agentSmallExclusions = Get-PatternGroup "AGENTS.md#Work Routes" $agentRoutes '(?is)Small\s+(?:also\s+)?(?:cannot|must not)\s+change(?<excluded>.*?)(?:If that|Stop and reclassify)' "excluded" "sensitive Small exclusion relationship missing"
$positiveSensitiveChange = '(?i)\b(?:(?:may|can|could|might|will|shall|must)\s+(?!(?:not|never)\b)|is\s+(?:allowed|permitted|authorized)\s+to\s+)change\b'
$prohibitionContrast = '(?i)\b(?:but|except|however|yet)\b'
foreach ($concept in @(
  @{ Pattern='runtime config'; Label='runtime config' },
  @{ Pattern='schema'; Label='schema' },
  @{ Pattern='default'; Label='default' },
  @{ Pattern='sentinel'; Label='sentinel' },
  @{ Pattern='parser'; Label='parser' },
  @{ Pattern='authentication|admission'; Label='authentication/admission' },
  @{ Pattern='persisted state'; Label='persisted state' },
  @{ Pattern='scientific/model'; Label='scientific/model' },
  @{ Pattern='hot-path'; Label='hot path' },
  @{ Pattern='shared contracts'; Label='shared contracts' },
  @{ Pattern='operator-visible'; Label='operator-visible behavior' },
  @{ Pattern='durable decisions'; Label='durable decisions' }
)) { Require-Pattern "AGENTS.md#Work Routes" $agentSmallExclusions $concept.Pattern "sensitive Small exclusion missing: $($concept.Label)" }
Forbid-Pattern "AGENTS.md#Work Routes" $agentSmallExclusions $positiveSensitiveChange "sensitive Small exclusion contains a positive inversion"
Forbid-Pattern "AGENTS.md#Work Routes" $agentSmallExclusions $prohibitionContrast "sensitive Small exclusion contains a positive inversion"

$agentRisk = Get-MarkdownSection $agents "## Risk Routing"
Require-Pattern "AGENTS.md#Risk Routing" $agentRisk '(?s)standing authorization.*active platform policy permits' "standing subagent authorization missing"
$agentAuthorizationLimits = Get-PatternGroup "AGENTS.md#Risk Routing" $agentRisk '(?is)This authorization\s+(?:does not|must not)(?<limits>.*?)(?:\.\s|$)' "limits" "standing authorization negation relationship missing"
foreach ($concept in @(
  @{ Pattern='require\s+subagents'; Label='require subagents' },
  @{ Pattern='expand\s+scope'; Label='expand scope' },
  @{ Pattern='bypass\s+approval'; Label='bypass approval' },
  @{ Pattern='authorize\s+pre-approval\s+edits'; Label='authorize pre-approval edits' },
  @{ Pattern='transfer\s+lead\s+authority'; Label='transfer lead authority' }
)) {
  Require-Pattern "AGENTS.md#Risk Routing" $agentAuthorizationLimits $concept.Pattern "standing authorization prohibition missing: $($concept.Label)"
}
$agentAuthorizationPositive = '(?i)\b(?:(?:does|may|can|could|might|will|shall|must)\s+(?!(?:not|never)\b)|is\s+(?:allowed|permitted|authorized)\s+to\s+)(?:require\s+subagents|expand\s+scope|bypass\s+approval|authorize\s+pre-approval\s+edits|transfer\s+lead\s+authority)'
Forbid-Pattern "AGENTS.md#Risk Routing" $agentAuthorizationLimits $agentAuthorizationPositive "standing authorization contains a positive inversion"
Forbid-Pattern "AGENTS.md#Risk Routing" $agentAuthorizationLimits $prohibitionContrast "standing authorization contains a positive inversion"
$agentContextRoute = Get-PatternGroup "AGENTS.md#Risk Routing" $agentRisk '(?is)(?<route>When a triggered specialist\s+investigation materially benefits from context partitioning,.*?)(?:\n\n|$)' "route" "positive context-partitioning route missing"
$agentContextRoute = Normalize-RelationshipText $agentContextRoute
$positiveBoundedSubagent = '(?i)\b(?:use\s+a|delegate(?:\s+the investigation)?\s+to\s+a)\s+bounded\s+subagent\b.*\b(?:supported|platform supports)\b'
$negativeBoundedSubagent = '(?i)\b(?:(?:do not|never|must not|cannot|should not|may not|need not)\s+(?:use\s+a|delegate(?:\s+the investigation)?\s+to\s+a)|(?:the lead\s+)?is not required to\s+(?:use\s+a|delegate(?:\s+the investigation)?\s+to\s+a))\s+bounded\s+subagent\b.*?\b(?:when supported|when the platform supports it)\b'
Require-Pattern "AGENTS.md#Context Routing" $agentContextRoute $positiveBoundedSubagent "positive context-partitioning route missing"
Forbid-Pattern "AGENTS.md#Context Routing" $agentContextRoute $negativeBoundedSubagent "positive context-partitioning route contains a negative inversion"
$agentFreshLead = Get-PatternGroup "AGENTS.md#Risk Routing" $agentRisk '(?is)(?<fresh>Require a separate non-steered context.*?fresh lead (?:pass|review).*?)(?:\n\n|$)' "fresh" "fresh lead review relationship missing"
$agentFreshLead = Normalize-RelationshipText $agentFreshLead
$freshLeadNotIndependent = '(?i)(?:fresh lead (?:pass|review)|fresh pass).*?(?:is not\s+independent review|does not constitute\s+independent review|must not be (?:described|reported) as\s+independent review|must not describe it as independent)'
$freshLeadReclassified = '(?i)(?:fresh lead (?:pass|review)|fresh pass).*?(?:\bis\b|constitutes|counts as|may be (?:described|reported) as|can be (?:described|reported) as)\s+independent review'
Require-Pattern "AGENTS.md#Fresh Lead Review" $agentFreshLead $freshLeadNotIndependent "fresh lead pass incorrectly substitutes for independent review"
Forbid-Pattern "AGENTS.md#Fresh Lead Review" $agentFreshLead $freshLeadReclassified "fresh lead pass contains a positive independent-review inversion"

Require-Pattern "docs/change-workflow.md" $workflow 'Only explicitly\s+agreed items may be implemented\.' "detailed agreed-scope rule missing"
$scope = Normalize-RelationshipText (Get-MarkdownSection $workflow "### Scope")
Require-Text "docs/change-workflow.md#Scope" $scope 'Obtain independent adversarial review of every initial Non-trivial Scope Ledger and each material revision before presenting it for approval.' "detailed initial and revised scope challenge missing"
Require-Text "docs/change-workflow.md#Scope" $scope 'Repeat until every material finding is resolved or explicitly accepted as a residual risk. Unresolved product decisions and unaccepted material risks block an approval-ready ledger.' "scope challenge disposition gate missing"
Require-Text "docs/change-workflow.md#Scope" $scope 'Wording-only changes do not require a new version or another review.' "wording-only scope revision boundary missing"
Require-Text "docs/change-workflow.md#Scope" $scope 'Publish the reviewed ledger for approval before accepting exact `Approved vN` for that version. Earlier or mismatched tokens cannot authorize mutation.' "detailed approval route missing"
Forbid-Pattern "docs/change-workflow.md#Scope" $scope '(?i)(?:no further (?:challenge|review) is required|revised scope (?:needs|requires) no (?:challenge|review))' "revised scope challenge contradiction"
Forbid-Pattern "docs/change-workflow.md#Scope" $scope '(?i)(?:early|earlier|premature|mismatched) (?:approval )?tokens? (?:may|can) (?:be (?:accepted|reused|banked)|authorize mutation)' "premature approval contradiction"
Require-Text "docs/change-workflow.md" $workflow "Standard and High-risk are internal routes." "internal risk-routing rule missing"
Require-Pattern "docs/change-workflow.md" $workflow 'Uncertainty that could affect safety,\s+scope, validation, or compatibility is High-risk until resolved\.' "uncertainty High-risk route missing"
Require-Text "docs/change-workflow.md" $workflow "Line count alone does not determine substantiality." "substantial-Go rule missing"
Require-Text "docs/change-workflow.md" $workflow "Retained specialist skills preserve their unique engineering methods" "specialist-method preservation missing"
Require-Pattern "docs/change-workflow.md" $workflow 'Run the complete\s+selected lane once on the final relevant state\.' "final-lane rule missing"

$workflowClassification = Get-MarkdownSection $workflow "## Change Classification"
$workflowSmallExclusions = Get-PatternGroup "docs/change-workflow.md#Change Classification" $workflowClassification '(?is)(?:Small|It)\s+(?:also\s+)?(?:cannot|must not)\s+change(?<excluded>.*?)(?:Anything\s+else|If that)' "excluded" "detailed sensitive Small exclusion relationship missing"
foreach ($concept in @('runtime config','schema','default','sentinel','parser','authentication|admission','persisted state','scientific/model','hot-path','shared\s+contracts','operator-visible','durable decisions')) {
  Require-Pattern "docs/change-workflow.md#Change Classification" $workflowSmallExclusions $concept "detailed sensitive Small exclusion missing: $concept"
}
Forbid-Pattern "docs/change-workflow.md#Change Classification" $workflowSmallExclusions $positiveSensitiveChange "detailed sensitive Small exclusion contains a positive inversion"
Forbid-Pattern "docs/change-workflow.md#Change Classification" $workflowSmallExclusions $prohibitionContrast "detailed sensitive Small exclusion contains a positive inversion"
$standard = Get-MarkdownSection $workflow "### Standard"
if ($standard -eq "") { Add-Failure "Standard routing section missing" }
Require-Pattern "docs/change-workflow.md#Standard" $standard 'Obtain the independent Scope Ledger review before\s+approval\.' "Standard route missing independent scope review"
Require-Pattern "docs/change-workflow.md#Standard" $standard 'Invoke additional specialists or parallel discovery only for their\s+concrete triggers\.' "Standard route does not reject default specialists"
Forbid-Pattern "docs/change-workflow.md#Standard" $standard '(?i)use (all |every )?(specialists|independent agents) by default' "Standard route reintroduces default specialists"
Forbid-Pattern "docs/change-workflow.md#Standard" $standard '(?i)(?:(?:may|can) skip independent (?:scope )?review|lead-owned scope challenge|independent (?:scope )?review is optional)' "Standard route permits bypassing independent scope review"

$highRisk = Get-MarkdownSection $workflow "### High-risk And Specialist Triggers"
if ($highRisk -eq "") { Add-Failure "High-risk routing section missing" }
foreach ($required in @(
  "Requirements ambiguity",
  "Scientific/model oracle",
  "Design challenge",
  "Test-strategy adversary",
  "Scope adversary",
  "Go code-quality review",
  "Code walk",
  "Blast-radius audit"
)) { Require-Text "docs/change-workflow.md#High-risk" $highRisk $required "positive specialist trigger missing: $required" }
Require-Pattern "docs/change-workflow.md#High-risk" $highRisk '(?s)multiple production\s+packages.*shared behavior.*ownership.*interfaces.*contracts.*cross-package uncertainty' "shared-impact multiple-package review trigger missing"

# These guards check the new canonical owners and their phase-specific routes.
# They deliberately do not infer agent behavior from matching documentation.
$discovery = Normalize-RelationshipText (Get-MarkdownSection $workflow "### Discovery")
$closeout = Normalize-RelationshipText (Get-MarkdownSection $workflow "## Documentation, Decisions, And Closeout")
$scopeMethod = Normalize-RelationshipText (Get-MarkdownSection $workflow "### Scope Challenge Method")
$reviewSequence = Normalize-RelationshipText (Get-MarkdownSection $workflow "## Review And Validation")
$reviewPilot = Normalize-RelationshipText (Get-MarkdownSection $workflow "### Standard Go Pilot")
$independentMethod = Normalize-RelationshipText (Get-MarkdownSection $text["docs/review-checklist.md"] "## Independent Code And Test Review")
$goMethod = Normalize-RelationshipText (Get-MarkdownSection $text["docs/review-checklist.md"] "## Substantial Go Review Method")
$finalVerification = Normalize-RelationshipText (Get-MarkdownSection $text["docs/review-checklist.md"] "## Fresh Verification And Invalidation")
$decisionMethod = Normalize-RelationshipText (Get-MarkdownSection $decisionMemory "## Codex Discovery And Record Handling")
$goWrapperPath = '.agents/skills/go-code-quality-review/SKILL.md'
$goWrapper = Normalize-RelationshipText (Get-RepoText $goWrapperPath)
$testingRule = Normalize-RelationshipText (Get-MarkdownSection $codeQuality '## Proportionate Permanent Testing')
$finalDiff = Normalize-RelationshipText (Get-MarkdownSection $text['docs/review-checklist.md'] '## Final-diff Review')
$strategyPath = '.agents/skills/test-strategy-adversary/SKILL.md'
$strategyPurpose = Normalize-RelationshipText (Get-MarkdownSection (Get-RepoText $strategyPath) '## Purpose')
$testingLink = '\[testing standard\]\(code-quality\.md#proportionate-permanent-testing\)'
$movedGuards = @(
  @{ Path='docs/code-quality.md#Testing'; Text=$testingRule; Label='false failure challenge';
     Required='For every new or materially changed test, including Small changes, ask both questions\..*Can correct code fail this test\?';
     Forbidden='(?i)(?:reviewers (?:may|can) ignore false failures|a successful rerun (?:may|can) clear an unexplained failure)' },
  @{ Path='docs/code-quality.md#Testing'; Text=$testingRule; Label='missed defect challenge';
     Required='Can broken code pass this test\?.*a deliberate fault that fails for the intended reason';
     Forbidden='(?i)(?:reviewers (?:may|can) ignore missed defects|a watchdog expiry (?:may|can) count as success)' },
  @{ Path='docs/change-workflow.md#Scope Challenge'; Text=$scopeMethod; Label='scope testing route';
     Required=('For proposed test changes, challenge both outcomes under the ' + $testingLink);
     Forbidden='(?i)scope review (?:may|can) omit the testing standard' },
  @{ Path='docs/review-checklist.md#Final-diff Review'; Text=$finalDiff; Label='final testing route';
     Required=('For changed tests, including Small changes, check both outcomes under the ' + $testingLink);
     Forbidden='(?i)Small changes (?:may|can) omit the testing standard' },
  @{ Path='docs/review-checklist.md#Independent Code And Test Review'; Text=$independentMethod; Label='independent testing route';
     Required=('For changed tests, independently challenge both outcomes under the ' + $testingLink);
     Forbidden='(?i)independent review (?:may|can) omit the testing standard' },
  @{ Path=$strategyPath; Text=$strategyPurpose; Label='adversary testing route';
     Required='In both phases apply the \[testing standard\]\(\.\./\.\./\.\./docs/code-quality\.md#proportionate-permanent-testing\)';
     Forbidden='(?i)the adversary (?:may|can) omit the testing standard' },
  @{ Path='docs/change-workflow.md#Discovery'; Text=$discovery; Label='decision discovery route';
     Required='(?s)When a durable decision may change or the task originates in troubleshooting, follow \[Codex discovery and record handling\]\(decision-memory\.md#codex-discovery-and-record-handling\) before selecting scope\.';
     Forbidden='(?i)Decision discovery (?:may|can) wait until closeout' },
  @{ Path='docs/change-workflow.md#Closeout'; Text=$closeout; Label='decision closeout route';
     Required='decision-memory\.md#codex-discovery-and-record-handling';
     Forbidden='(?i)Closeout (?:may|can) omit the decision disposition' },
  @{ Path='docs/decision-memory.md#Codex Discovery'; Text=$decisionMethod; Label='canonical decision method';
     Required='(?s)Search `docs/decision-log\.md` and `docs/troubleshooting-log\.md`.*Classify the origin.*Preserve accepted history.*new superseding ADR and link both directions.*Maintain applicable indexes and cross-links.*At closeout';
     Forbidden='(?i)Accepted history (?:may|can) be overwritten' },
  @{ Path='docs/change-workflow.md#Scope Challenge'; Text=$scopeMethod; Label='scope challenge phase';
     Required='Run before presenting the approval token\.';
     Forbidden='(?i)Scope challenge (?:may|can) run after (?:exact )?approval' },
  @{ Path='docs/change-workflow.md#Scope Challenge'; Text=$scopeMethod; Label='scope test evidence challenge';
     Required='Identify a plausible wrong outcome, how the case reaches the relevant production path, and the expected result and its source\..*Existing evidence counts when it can distinguish the outcomes';
     Forbidden='(?i)A list of test commands (?:may|can) satisfy the evidence challenge' },
  @{ Path='docs/change-workflow.md#Scope Challenge'; Text=$scopeMethod; Label='scope challenge depth';
     Required='Scale depth to the risk\. Use the deeper prompts below when scope is High-risk.*focusing on the affected areas unless broader assumptions changed';
     Forbidden='(?i)The deeper method is mandatory for every ledger' },
  @{ Path='docs/change-workflow.md#Scope Challenge'; Text=$scopeMethod; Label='scope challenge method';
     Required='(?s)What edge case would make this scope unsafe or incomplete\?.*lifecycle.*backpressure.*retained state.*boundary inputs.*sentinel values.*protocols.*performance claims.*fuzzing.*support routing.*semantic callers';
     Forbidden='(?i)Checking for the approval token alone completes scope challenge' },
  @{ Path='docs/change-workflow.md#Scope Challenge'; Text=$scopeMethod; Label='scope challenge disposition';
     Required='Classify each material issue.*The lead must disposition every material finding.*material-revision challenge and unresolved-decision gates.*The reviewer supplies findings and evidence\. The lead verifies and dispositions those findings';
     Forbidden='(?i)Material scope findings (?:may|can) remain undispositioned' },
  @{ Path='docs/change-workflow.md#Scope Challenge'; Text=$scopeMethod; Label='scope challenge independence';
     Required="Use a separate read-only reviewer working independently of the lead\. Give the reviewer the current candidate ledger.*forms their own conclusions before seeing the lead's review judgments";
     Forbidden='(?i)(?:the method may remain lead-owned|(?:a )?lead(?:-owned)? (?:review|pass) (?:may|can) (?:satisfy|replace|substitute for))' },
  @{ Path='docs/change-workflow.md#Scope Challenge'; Text=$scopeMethod; Label='unavailable scope review gate';
     Required='If a qualifying review is unavailable, failed, or incomplete, disclose the blocker and withhold the approval-ready ledger and approval token until the review is complete\..*The general fallback for unavailable independent evidence does not waive this prerequisite';
     Forbidden='(?i)(?:approval (?:may|can) be requested (?:while|if) (?:independent )?review (?:is )?(?:pending|unavailable|incomplete)|(?:user approval|the general fallback) (?:may|can) waive (?:the )?(?:scope )?review)' },
  @{ Path='docs/change-workflow.md#High-risk'; Text=$highRisk; Label='scope method routing';
     Required='\[Scope Challenge Method\]\(#scope-challenge-method\) to every Non-trivial Scope Ledger';
     Forbidden='(?i)High-risk scope (?:may|can) bypass scope challenge' },
  @{ Path='docs/change-workflow.md#High-risk'; Text=$highRisk; Label='Go method routing';
     Required='review-checklist\.md#substantial-go-review-method';
     Forbidden='(?i)Substantial Go work (?:may|can) bypass code review' },
  @{ Path='docs/change-workflow.md#Review And Validation'; Text=$reviewSequence; Label='independent review before final lane';
     Required='When independent implementation review is required or the approved ledger enrolls the work in the pilot below.*review-checklist\.md#independent-code-and-test-review.*Complete the independent review and disposition material findings before the first command of the selected final lane\..*Targeted diagnostics and feasibility checks may run while review is pending\. An earlier run cannot satisfy the final lane';
     Forbidden='(?i)(?:the )?(?:selected )?final lane (?:may|can) (?:start|begin) before (?:the )?independent review' },
  @{ Path='docs/change-workflow.md#Review And Validation'; Text=$reviewSequence; Label='implementation review exception';
     Required='If the independent implementation review is unavailable, failed, or incomplete, disclose the gap before starting the selected final lane\..*Pause that lane until the review is complete or the owner explicitly accepts proceeding with limited evidence';
     Forbidden='(?i)(?:the )?lead (?:may|can) waive (?:the )?independent implementation review' },
  @{ Path='docs/change-workflow.md#Standard Go Pilot'; Text=$reviewPilot; Label='bounded Standard Go pilot';
     Required='Enroll up to three owner-selected Standard Non-trivial production Go changes.*Each enrollment must be explicit in its own approved Scope Ledger';
     Forbidden='(?i)Standard Go changes are enrolled automatically' },
  @{ Path='docs/review-checklist.md#Independent Code And Test Review'; Text=$independentMethod; Label='independent code and test method';
     Required='Use a separate reviewer who did not author the code or tests under review\..*Check the production path against the approved behavior.*what establishes the expected result';
     Forbidden='(?i)(?:a )?lead(?:-owned)? (?:review|pass) (?:may|can) satisfy the independent implementation review' },
  @{ Path='docs/review-checklist.md#Independent Code And Test Review'; Text=$independentMethod; Label='independent review evidence freshness';
     Required='Identify the reviewed diff and its material fixtures, configuration, build tags, and test selection\. Recheck affected findings when those inputs change materially\.';
     Forbidden='(?i)A stale review (?:may|can) satisfy the final lane gate' },
  @{ Path='docs/review-checklist.md#Substantial Go'; Text=$goMethod; Label='canonical Go review method';
     Required='(?s)Use after Go implementation and before final closeout.*Compare the approved Scope Ledger.*actual diff.*cardinality and retained-byte bounds.*deletion/eviction coupling.*goroutines.*shutdown.*file handles.*Command Evidence.*Report findings by severity';
     Forbidden='(?i)A test pass alone completes substantial Go review' },
  @{ Path='docs/review-checklist.md#Independent Code And Test Review'; Text=$independentMethod; Label='Go reviewer responsibility';
     Required='(?s)A separate reviewer is read-only and findings-only: do not generate transcript evidence or run final validation for the lead\. The lead retains its own validation responsibility';
     Forbidden='(?i)(?:A separate reviewer (?:may|can) replace lead-owned final validation|The lead must not run final validation)' },
  @{ Path='docs/review-checklist.md#Fresh Verification'; Text=$finalVerification; Label='lead final result verification';
     Required='The lead verifies the actual selected-lane results against the reviewed implementation, test inputs, and claims\..*Use specialist or independent review of final results when its existing trigger applies';
     Forbidden='(?i)The early review (?:may|can) substitute for checking final results' },
  @{ Path=$goWrapperPath; Text=$goWrapper; Label='Go review skill destination';
     Required='\[Substantial Go Review Method\]\(\.\./\.\./\.\./docs/review-checklist\.md#substantial-go-review-method\)';
     Forbidden='(?i)The checklist method is optional' }
)
foreach ($guard in $movedGuards) {
  Require-Pattern $guard.Path $guard.Text $guard.Required "$($guard.Label) missing"
  Forbid-Pattern $guard.Path $guard.Text $guard.Forbidden "$($guard.Label) contains contradictory permission"
}

$artifactPaths = @(
  '.agents/skills/go-code-walk/SKILL.md',
  '.agents/skills/go-blast-radius-audit/SKILL.md',
  '.agents/skills/security-best-practices/SKILL.md',
  '.agents/skills/security-threat-model/SKILL.md'
)
foreach ($path in $artifactPaths) {
  $artifact = Normalize-RelationshipText (Get-MarkdownSection (Get-RepoText $path) '## Artifact Authority')
  Require-Pattern $path $artifact 'Repository writes require both a user request for the artifact and current authorization under `AGENTS\.md`\.' 'artifact request and authority boundary missing'
  Require-Pattern $path $artifact 'A read-only review returns its findings in the response\.' 'read-only artifact boundary missing'
  Require-Pattern $path $artifact 'When both requirements are met, create the requested artifact at the authorized path; otherwise do not write it\.' 'authorized artifact delivery missing'
  Forbid-Pattern $path $artifact '(?i)(?:A read-only review (?:may|can) write repository files|User-requested and currently authorized artifacts must never be written)' 'artifact boundary contains contradictory permission'
}

$retained = Normalize-RelationshipText (Get-MarkdownSection $codeQuality '## Bounded Retained State')
Require-Pattern 'docs/code-quality.md#Retained State' $retained 'simultaneous entries and retained bytes.*retained backing storage and secondary state' 'simultaneous retained-size proof missing'
Require-Pattern 'docs/code-quality.md#Retained State' $retained 'A proof may combine a hard cap, a fixed key universe, bounded admission, maximum entry/backing size' 'combined retained-bound proof missing'
Require-Pattern 'docs/code-quality.md#Retained State' $retained 'Account for admission bursts, cleanup delay, stale derived entries and transient overlap' 'retained cleanup and overlap proof missing'
Require-Pattern 'docs/code-quality.md#Retained State' $retained 'A cardinality cap alone does not bound variable payloads or retained slice capacity' 'retained backing-size boundary missing'
Require-Pattern 'docs/code-quality.md#Retained State' $retained 'Expiry, ownership-coupled deletion and reference counting alone are not proof of simultaneous size bounds' 'reclamation-only proof boundary missing'
Require-Pattern 'docs/code-quality.md#Retained State' $retained 'primary reclamation mechanism, but that classification does not replace the simultaneous-size proof' 'primary-mechanism compatibility boundary missing'
Forbid-Pattern 'docs/code-quality.md#Retained State' $retained '(?i)Expiry alone proves a simultaneous memory bound' 'retained-bound rule contains contradictory permission'
$retainedSkill = Normalize-RelationshipText (Get-RepoText '.agents/skills/go-retained-state-audit/SKILL.md')
Require-Pattern '.agents/skills/go-retained-state-audit/SKILL.md' $retainedSkill 'Apply `docs/code-quality\.md` `Bounded Retained State`: prove simultaneous entries and retained bytes' 'retained audit canonical route missing'

$subagents = Get-MarkdownSection $workflow "## Subagents When Used"
Require-Pattern "docs/change-workflow.md#Subagents" $subagents '(?s)standing authorization.*active platform policy permits' "detailed standing authorization missing"
$workflowAuthorizationLimits = Get-PatternGroup "docs/change-workflow.md#Subagents" $subagents '(?is)Standing authorization\s+(?:does not|must not)(?<limits>.*?)(?:\.\s|$)' "limits" "detailed standing authorization negation relationship missing"
foreach ($concept in @(
  @{ Pattern='require\s+use'; Label='require use' },
  @{ Pattern='expand\s+scope'; Label='expand scope' },
  @{ Pattern='bypass\s+approval'; Label='bypass approval' },
  @{ Pattern='authorize\s+pre-approval\s+edits'; Label='authorize pre-approval edits' },
  @{ Pattern='transfer\s+lead\s+authority'; Label='transfer lead authority' }
)) {
  Require-Pattern "docs/change-workflow.md#Subagents" $workflowAuthorizationLimits $concept.Pattern "detailed standing authorization prohibition missing: $($concept.Label)"
}
$workflowAuthorizationPositive = '(?i)\b(?:(?:does|may|can|could|might|will|shall|must)\s+(?!(?:not|never)\b)|is\s+(?:allowed|permitted|authorized)\s+to\s+)(?:require\s+use|expand\s+scope|bypass\s+approval|authorize\s+pre-approval\s+edits|transfer\s+lead\s+authority)'
Forbid-Pattern "docs/change-workflow.md#Subagents" $workflowAuthorizationLimits $workflowAuthorizationPositive "detailed standing authorization contains a positive inversion"
Forbid-Pattern "docs/change-workflow.md#Subagents" $workflowAuthorizationLimits $prohibitionContrast "detailed standing authorization contains a positive inversion"
$workflowContextRoute = Get-PatternGroup "docs/change-workflow.md#Subagents" $subagents '(?is)(?<route>When a triggered specialist investigation materially\s+benefits from context partitioning,.*?)(?:\n\n|$)' "route" "detailed positive context-partitioning route missing"
$workflowContextRoute = Normalize-RelationshipText $workflowContextRoute
Require-Pattern "docs/change-workflow.md#Context Routing" $workflowContextRoute $positiveBoundedSubagent "detailed positive context-partitioning route missing"
Forbid-Pattern "docs/change-workflow.md#Context Routing" $workflowContextRoute $negativeBoundedSubagent "detailed positive context-partitioning route contains a negative inversion"
$workflowFallback = Get-PatternGroup "docs/change-workflow.md#Subagents" $subagents '(?is)(?<fallback>When preferred delegation is unavailable,.*?)(?:\n\n|$)' "fallback" "preferred-delegation fallback relationship missing"
$workflowFallback = Normalize-RelationshipText $workflowFallback
Require-Pattern "docs/change-workflow.md#Fresh Lead Review" $workflowFallback $freshLeadNotIndependent "detailed fresh lead pass incorrectly substitutes for independent review"
Forbid-Pattern "docs/change-workflow.md#Fresh Lead Review" $workflowFallback $freshLeadReclassified "detailed fresh lead pass contains a positive independent-review inversion"
$requiredIndependenceBoundary = '(?is)\b(?:when|if)\s+required independent context\s+(?:is unavailable|cannot be obtained).*?\b(?:pause|stop)\b.*?\b(?:explicit user approval|user explicitly approves)\b.*?\blimit\w*\b.*?\bclaim\b'
$silentLeadSubstitution = '(?i)(?:(?:the )?lead(?:-owned review)?\s+(?:may|can)\s+(?!not\b)(?:silently\s+)?(?:substitut\w*|replace|stand in for)|(?:the )?lead(?:-owned review)?\s+is\s+(?!not\b)(?:allowed|permitted|authorized)\s+to\s+(?:substitut\w*|replace|stand in for)|lead-owned review\s+is\s+an equivalent substitute)'
Require-Pattern "docs/change-workflow.md#Required Independence" $workflowFallback $requiredIndependenceBoundary "required independent evidence substitution boundary missing"
Forbid-Pattern "docs/change-workflow.md#Required Independence" $workflowFallback $silentLeadSubstitution "required independent evidence boundary permits lead substitution"

Require-Text "docs/dev-runbook.md" $runbook "Task classification controls approval; touched surface and engineering risk`n  control validation." "runbook lane authority missing"
Require-Text "docs/dev-runbook.md" $runbook "Do not run Go validation solely because workflow Markdown" "workflow lane incorrectly permits inferred Go validation"
Require-Text "docs/dev-runbook.md" $runbook "All agents use" "shared workflow validation route missing"

$productionGo = Get-MarkdownSection $runbook "## Non-trivial Code, Config, Or Mixed Change"
Require-Pattern "docs/dev-runbook.md#Non-trivial production Go" $productionGo 'every Non-trivial change that touches production Go' "production-Go final lane trigger missing"
Require-Pattern "docs/dev-runbook.md#Non-trivial production Go" $productionGo 'Every Non-trivial change that touches production Go' "shared production-Go validation lane changed"
foreach ($command in @('go test ./...','go vet ./...','staticcheck ./...','golangci-lint run ./... --config=.golangci.yaml')) {
  Require-Text "docs/dev-runbook.md#Non-trivial production Go" $productionGo $command "production-Go final lane command missing: $command"
}
Require-Pattern "docs/dev-runbook.md#Non-trivial production Go" $productionGo 'complete baseline once on the\s+final relevant state' "production-Go final-once rule missing"

$ciBackstops = Get-MarkdownSection $runbook "## CI Backstops"
if ($ciBackstops -eq "") { Add-Failure "CI backstop boundary missing" }
Require-Pattern "docs/dev-runbook.md#CI Backstops" $ciBackstops '(?s)post-push verification.*cannot prevent.*temporarily reaching\s+`main`' "post-push limitation missing"
Require-Pattern "docs/dev-runbook.md#CI Backstops" $ciBackstops '(?s)nightly full race suite.*does not\s+replace race validation triggered locally' "nightly race boundary missing"
Require-Pattern "docs/dev-runbook.md#CI Backstops" $ciBackstops '(?s)path filters and filenames cannot determine semantic engineering risk' "CI semantic-risk limitation missing"
foreach ($concept in @('fuzzing','benchmarks','pprof','runtime-config','provenance-independent scientific or model vectors','evaluations')) {
  Require-Pattern "docs/dev-runbook.md#CI Backstops" $ciBackstops $concept "CI triggered-validation boundary missing: $concept"
}
Require-Pattern "docs/dev-runbook.md#CI Backstops" $ciBackstops 'do not change the shared approval, validation, or workflow contract' "CI shared workflow boundary missing"

Require-Pattern ".github/workflows/ci.yml" $ciWorkflow '(?ms)^on:\s*\n\s+push:\s*\n\s+branches:\s*\n\s+- main\s*\n\s+workflow_dispatch:' "CI push/manual triggers missing"
Forbid-Pattern ".github/workflows/ci.yml" $ciWorkflow '(?m)^\s*pull_request:' "CI pull-request trigger remains"
Require-Pattern ".github/workflows/ci.yml" $ciWorkflow '(?ms)^permissions:\s*\n\s+contents: read' "CI least-privilege permissions missing"
Require-Text ".github/workflows/ci.yml" $ciWorkflow "fetch-depth: 0" "CI full-history checkout missing"
# Restrict each ordered command check to its own job. A command elsewhere
# in CI cannot qualify a missing Windows step. Actionlint checks YAML syntax.
$windowsChecks = @{
  'windows-product' = @('./scripts/test-windows.ps1', './scripts/test-test-windows.ps1')
  'windows-command-oracle' = @(
    '& $python -m unittest discover -s scripts -p ''test*_test.py''',
    '& $python scripts/test-command-fixes.py'
  )
}
foreach ($job in $windowsChecks.Keys) {
  $body = Get-PatternGroup 'ci.yml' $ciWorkflow "(?ms)^  ${job}:\s*\n(?<body>.*?)(?=^  [\w-]+:|\z)" 'body' "Missing $job"
  Require-Pattern 'ci.yml' $body '(?m)^    runs-on: windows-latest\s*$' "$job requires Windows"
  Forbid-Pattern 'ci.yml' $body '(?m)^    (needs|if):' "$job must run independently"
  # A skipped step still contains the commands. Only the diagnostic
  # upload after qualification may be conditional.
  $qualification = ($body -split '(?m)^      - uses: actions/upload-artifact@', 2)[0]
  Forbid-Pattern 'ci.yml' $qualification '(?m)^      (?:- |  )if\s*:' "$job qualification must be unconditional"
  $lines = @($qualification -split '\n' | ForEach-Object { $_.Trim() })
  $first = [array]::IndexOf($lines, $windowsChecks[$job][0])
  $second = [array]::IndexOf($lines, $windowsChecks[$job][1])
  if ($first -lt 0 -or $second -le $first) {
    Add-Failure "$job qualification missing or out of order"
  } elseif ($job -eq 'windows-command-oracle') {
    foreach ($index in @($first, $second)) {
      if ($lines[$index + 1] -notmatch '^if \(\$LASTEXITCODE\) \{ throw ') {
        Add-Failure "$job must propagate qualification failures"
      }
    }
  }
}
Require-Pattern ".github/workflows/ci.yml" $ciWorkflow '(?m)^      - name: Validate commit titles\r?\n        run: python3 -B scripts/commit_titles\.py history HEAD\r?$' "CI unconditional commit title check missing"
foreach ($command in @(
  'python3 -B scripts/test_commit_titles.py',
  'go run ./cmd/codemap check -all',
  'go test ./...',
  'go vet ./...',
  'staticcheck ./...',
  'golangci-lint run ./... --config=.golangci.yaml'
)) { Require-Text ".github/workflows/ci.yml" $ciWorkflow $command "CI required command missing: $command" }
Require-Text ".github/workflows/ci.yml" $ciWorkflow 'honnef.co/go/tools/cmd/staticcheck@v0.8.1' "CI Staticcheck pin missing"
Require-Pattern "go.mod" $text['go.mod'] '(?m)^go 1\.27\.1$' "Go 1.27.1 module requirement missing"
Require-Pattern ".golangci.yaml" $text['.golangci.yaml'] '(?m)^  go: "1\.27"$' "Go 1.27 lint target missing"
Require-Text ".github/workflows/ci.yml" $ciWorkflow 'github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0' "CI golangci-lint pin missing"
Forbid-Pattern ".github/workflows/ci.yml" $ciWorkflow 'golangci-lint@latest' "CI golangci-lint uses latest"
Forbid-Pattern ".github/workflows/ci.yml" $ciWorkflow 'staticcheck@latest' "CI Staticcheck uses latest"
Require-Text ".github/workflows/ci.yml" $ciWorkflow 'github.com/rhysd/actionlint/cmd/actionlint@v1.7.12' "CI Actionlint pin missing"
Require-Text ".github/workflows/ci.yml" $ciWorkflow 'actionlint .github/workflows/*.yml' "CI Actionlint command missing"
Forbid-Pattern ".github/workflows/ci.yml" $ciWorkflow 'actionlint@latest' "CI Actionlint uses latest"
foreach ($required in @(
  'BEFORE_SHA: ${{ github.event.before }}',
  'AFTER_SHA: ${{ github.sha }}',
  '"$BEFORE_SHA" =~ ^0+$',
  'git fetch --no-tags --depth=1 origin "$BEFORE_SHA"',
  'git diff --check "$base" "$AFTER_SHA" --',
  'base="HEAD^"',
  'AFTER_SHA="HEAD"'
)) { Require-Text ".github/workflows/ci.yml" $ciWorkflow $required "CI pushed-range safeguard missing: $required" }

Require-Pattern ".github/workflows/codex-workflow-contract.yml" $contractWorkflow '(?ms)^on:\s*\n\s+push:\s*\n\s+branches:\s*\n\s+- main\s*\n\s+paths:' "Codex contract push/path trigger missing"
Forbid-Pattern ".github/workflows/codex-workflow-contract.yml" $contractWorkflow '(?m)^\s*workflow_dispatch:' "Codex contract manual trigger is not allowed"
Require-Pattern ".github/workflows/codex-workflow-contract.yml" $contractWorkflow '(?ms)^permissions:\s*\n\s+contents: read' "Codex contract least-privilege permissions missing"
Require-Text ".github/workflows/codex-workflow-contract.yml" $contractWorkflow "runs-on: windows-latest" "Codex contract Windows runner missing"
Require-Text ".github/workflows/codex-workflow-contract.yml" $contractWorkflow "fetch-depth: 0" "Codex contract full-history checkout missing"
Require-Text ".github/workflows/codex-workflow-contract.yml" $contractWorkflow "shell: pwsh" "Codex contract PowerShell invocation missing"
foreach ($required in @(
  './scripts/check-workflow-contract.ps1 -BaselineRevision $env:BEFORE_SHA',
  './scripts/test-workflow-contract.ps1',
  './scripts/test-measure-codex-workflow-context.ps1',
  './scripts/verify-codex-skills.ps1',
  './scripts/test-consolidate-and-build-pgo.ps1',
  './scripts/test-launch-cluster.ps1',
  './scripts/test-agentic-tools.ps1',
  './scripts/test-pc92-dxspider-preflight.ps1',
  'BEFORE_SHA: ${{ github.event.before }}',
  'git fetch --no-tags --depth=1 origin $env:BEFORE_SHA',
  'git diff --check $env:BEFORE_SHA $env:AFTER_SHA --'
)) { Require-Text ".github/workflows/codex-workflow-contract.yml" $contractWorkflow $required "Codex contract workflow requirement missing: $required" }
foreach ($required in @(
  'id: context_measurement',
  'git diff --name-only $env:BEFORE_SHA $env:AFTER_SHA --',
  '"changed=$($null -ne $changed)".ToLowerInvariant() >> $env:GITHUB_OUTPUT',
  "if: steps.context_measurement.outputs.changed == 'true'"
)) { Require-Text ".github/workflows/codex-workflow-contract.yml" $contractWorkflow $required "conditional context-measurement route missing: $required" }
foreach ($path in @(
  'scripts/measure-codex-workflow-context.ps1',
  'scripts/test-measure-codex-workflow-context.ps1'
)) { Require-Text ".github/workflows/codex-workflow-contract.yml" $contractWorkflow "'$path'" "conditional context-measurement path missing: $path" }
Forbid-Pattern ".github/workflows/codex-workflow-contract.yml" $contractWorkflow '(?ms)^\s*- name: Run workflow-context measurement fixtures\s*\n\s*shell:' "context-measurement fixture is unconditional"
$requiredContractPaths = @(
  'AGENTS.md', 'VALIDATION.md', 'go.mod', '.golangci.yaml',
  '.github/workflows/**', '.agents/skills/**',
  'docs/WORKING_WITH_CODEX.md', 'docs/change-workflow.md',
  'docs/code-quality.md', 'docs/decision-log.md', 'docs/decision-memory.md',
  'docs/dev-runbook.md', 'docs/review-checklist.md',
  'docs/workflow-eval-cases.md',
  'docs/runbooks/codex-triggered-validation-tools.md',
  'docs/runbooks/codex-workflow-checks.md',
  'docs/templates/adr-template.md',
  'docs/troubleshooting/TSR-TEMPLATE.md',
  'docs/runbooks/release-impact.md',
  'scripts/check-troubleshooting-records.ps1',
  'docs/templates/non-trivial-change-template.md',
  'docs/decisions/ADR-0147-generated-code-map-freshness-gate.md',
  'docs/decisions/ADR-0155-repo-authoritative-codex-skills.md',
  'docs/decisions/ADR-0156-expanded-repo-managed-audit-skills.md',
  'docs/decisions/ADR-0179-documentation-only-validation-lane.md',
  'docs/decisions/ADR-0194-llm-workflow-verification-and-claim-evidence.md',
  'docs/decisions/ADR-0210-executor-aware-workflow-skill-doc-runbook-lane.md',
  'docs/decisions/ADR-0221-codex-authority-and-evidence-workflow.md',
  'docs/decisions/ADR-0222-corrective-codex-authority-and-validation.md',
  'docs/decisions/ADR-0223-bounded-specialist-context-and-independent-evidence.md',
  'docs/decisions/ADR-0224-evidence-before-scope-and-material-reapproval.md',
  'docs/decisions/ADR-0225-remove-codex-target-reasoning-recommendation.md',
  'docs/decisions/ADR-0227-push-to-main-ci-validation-backstops.md',
  'docs/decisions/ADR-0335-complete-proportionate-codex-delivery.md',
  'docs/decisions/ADR-0391-independent-scope-ledger-review.md',
  'docs/decisions/ADR-0392-independent-review-before-final-validation.md',
  'scripts/README.md', 'scripts/check-workflow-contract.ps1',
  'scripts/measure-codex-workflow-context.ps1',
  'scripts/test-measure-codex-workflow-context.ps1',
  'scripts/test-workflow-contract.ps1', 'scripts/verify-codex-skills.ps1'
)
foreach ($path in $requiredContractPaths) {
  Require-Text ".github/workflows/codex-workflow-contract.yml" $contractWorkflow "- $path" "Codex contract path ownership missing: $path"
}

Require-Pattern ".github/workflows/nightly-race.yml" $raceWorkflow '(?ms)^on:\s*\n\s+schedule:.*cron: "17 7 \* \* \*"\s*\n\s+workflow_dispatch:' "nightly race schedule/manual triggers missing"
Require-Pattern ".github/workflows/nightly-race.yml" $raceWorkflow '(?ms)^permissions:\s*\n\s+contents: read' "nightly race least-privilege permissions missing"
Require-Text ".github/workflows/nightly-race.yml" $raceWorkflow "timeout-minutes: 60" "nightly race timeout missing"
Require-Text ".github/workflows/nightly-race.yml" $raceWorkflow "go-version-file: go.mod" "nightly race go.mod toolchain missing"
Require-Text ".github/workflows/nightly-race.yml" $raceWorkflow "go test -race -count=1 ./..." "nightly race command missing"

foreach ($workflow in @(
  @{ Path='.github/workflows/ci.yml'; Text=$ciWorkflow },
  @{ Path='.github/workflows/codex-workflow-contract.yml'; Text=$contractWorkflow },
  @{ Path='.github/workflows/nightly-race.yml'; Text=$raceWorkflow }
)) {
  Forbid-Pattern $workflow.Path $workflow.Text '(?m)^\s*continue-on-error:' "CI continue-on-error is not allowed"
  Check-WorkflowPermissions $workflow.Path $workflow.Text
}

Require-Pattern "ADR-0227" $adr0227 '(?s)Status: Accepted.*Push CI is post-push verification.*nightly race job is a broad\s+regression backstop' "ADR-0227 CI policy missing"
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0227 \| Push-to-Main CI Validation Backstops \| Accepted \| 2026-07-11 \| workflow, CI, validation, GitHub Actions \| - \| ADR-0228 \(selected clauses\) \|' "ADR-0227 decision-index row missing"
Require-Pattern "ADR-0227" $adr0227 '(?s)Selective supersession: ADR-0228.*context-measurement.*All other ADR-0227 decisions remain accepted' "ADR-0227 reciprocal correction missing"
Require-Pattern "ADR-0228" $adr0228 '(?s)Status: Accepted.*selectively supersedes ADR-0227.*context-measurement.*runs only' "ADR-0228 corrective policy missing"
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0228 \| Corrective CI Enforcement \| Accepted \| 2026-07-12 \| workflow, CI, validation, GitHub Actions \| ADR-0227 \(selected clauses\) \| - \|' "ADR-0228 decision-index row missing"

$networkQuality = Get-MarkdownSection $codeQuality "## Network And Lifecycle"
Require-Pattern "docs/code-quality.md#Network" $networkQuality '(?s)context cancellation.*deadlines.*idle/stall timeouts' "shared network/lifecycle obligation changed"
$retainedQuality = Get-MarkdownSection $codeQuality "## Bounded Retained State"
foreach ($concept in @('cardinality cap','expiry','ownership-coupled deletion','reference(?:-counted reclamation|\s+counting)','(?:bounded by another structure|another explicitly bounded owner)')) {
  Require-Pattern "docs/code-quality.md#Bounded Retained State" $retainedQuality $concept "shared retained-state obligation missing: $concept"
}
$hotQuality = Get-MarkdownSection $codeQuality "## Hot Paths And Performance"
foreach ($concept in @('single-victim','zero or near-zero allocation','Performance claims require measurements')) {
  Require-Text "docs/code-quality.md#Hot Paths" $hotQuality $concept "shared hot-path obligation missing: $concept"
}
$modelQuality = Get-MarkdownSection $codeQuality "## Scientific And Model Claims"
foreach ($concept in @('definitions','units','boundaries','provenance-independent golden vectors','remaining uncertainty')) {
  Require-Text "docs/code-quality.md#Scientific" $modelQuality $concept "shared scientific obligation missing: $concept"
}
Require-Pattern "docs/code-quality.md" $codeQuality '## Support-critical Comments \(Go Comment Intent\)' "shared Go Comment Intent route missing"

$codexDecision = Get-MarkdownSection $decisionMemory "## Codex Application"
if ($codexDecision -eq "") { Add-Failure "Codex decision-memory section missing" }
if ($codexDecision -ne "") {
  Require-Text "docs/decision-memory.md#Codex" $codexDecision "Create or update an ADR only when a durable decision changes." "Codex durable-decision rule missing"
  Forbid-Pattern "docs/decision-memory.md#Codex" $codexDecision '(?i)(lightweight ADR stub|No durable decision change.{0,40}(file|ADR)|every Non-trivial.{0,60}(new|updated|stub))' "Codex no-change ADR requirement remains active"
}
$activeCodexPaths = @(
  "AGENTS.md",
  "VALIDATION.md",
  "docs/change-workflow.md",
  "docs/review-checklist.md",
  "docs/WORKING_WITH_CODEX.md",
  "docs/templates/non-trivial-change-template.md",
  ".agents/skills/README.md"
)
$activeCodexPaths += Get-ChildItem -LiteralPath (Join-Path $root ".agents/skills") -Recurse -File |
  Where-Object { $_.Name -in @("SKILL.md", "openai.yaml") } |
  ForEach-Object { $_.FullName.Substring($root.Length).TrimStart('\').Replace('\','/') }

$retiredPatterns = @(
  @{ Pattern = '(?m)^\s*Skill check:'; Label = "retired skill marker remains" },
  @{ Pattern = 'Validation Score:'; Label = "retired numeric validation score remains" },
  @{ Pattern = '\bSA(?:[1-9]|1[0-5])\b'; Label = "retired SA taxonomy remains" },
  @{ Pattern = 'SELF-AUDIT'; Label = "retired Self-Audit reporting remains" },
  @{ Pattern = 'Ledger status: Approved'; Label = "retired ledger-status echo remains" },
  @{ Pattern = 'canonical four-field independent-result envelope'; Label = "retired agent result envelope remains" },
  @{ Pattern = '(?i)\b(?:lowest\s+sufficient\s+(?:target\s+)?reasoning\s+(?:level|effort)|target\s+reasoning\s*:|reasoning\s+budget\s*:|(?:target|recommended)\s+model\s+effort\s*:)'; Label = "retired target-reasoning requirement remains" }
)
foreach ($path in $activeCodexPaths | Sort-Object -Unique) {
  $content = if ($text.ContainsKey($path)) { $text[$path] } else { Get-RepoText $path }
  foreach ($retired in $retiredPatterns) { Forbid-Pattern $path $content $retired.Pattern $retired.Label }
}

$obsoleteReferencePaths = @($activeCodexPaths | Where-Object { $_ -like '.agents/skills/*' })
$obsoleteReferencePaths += "docs/runbooks/codex-triggered-validation-tools.md"
foreach ($path in $obsoleteReferencePaths | Sort-Object -Unique) {
  $content = if ($text.ContainsKey($path)) { $text[$path] } else { Get-RepoText $path }
  Forbid-Pattern $path $content 'Verification command reporting' "obsolete command-evidence reference remains"
  Forbid-Pattern $path $content 'workflow markers' "obsolete workflow-marker reference remains"
  Forbid-Pattern $path $content '`DESIGN`' "obsolete DESIGN-marker reference remains"
}

Require-Pattern "ADR-0221" $adr0221 '(?s)Status: Accepted.*Selective supersession: ADR-0222.*All other ADR-0221\s+decisions remain accepted' "ADR-0221 selective reciprocal note missing"
Require-Pattern "ADR-0221" $adr0221 '(?s)ADR-0223 refines Decision 2.*specialist triggering.*context selection.*independent-evidence requirements' "ADR-0221 ADR-0223 reciprocal note missing"
Require-Pattern "ADR-0222" $adr0222 '(?s)Status: Accepted.*Selectively supersede ADR-0221 only as follows' "ADR-0222 selective authority missing"
Require-Pattern "ADR-0222" $adr0222 '(?s)ADR-0223 supersedes Decision 7.*separate independent reviewer' "ADR-0222 ADR-0223 reciprocal note missing"
Require-Pattern "ADR-0222" $adr0222 '(?s)ADR-0225 supersedes Decision 1.*target reasoning recommendation' "ADR-0222 ADR-0225 reciprocal note missing"
Require-Pattern "ADR-0223#Decision" $adr0223Decision '(?s)selectively refines ADR-0221 Decision 2.*selectively supersedes ADR-0222 Decision 7' "ADR-0223 selective authority missing"
Require-Pattern "ADR-0224" $adr0224 '(?s)Status: Accepted.*refines ADR-0221.*current-evidence and planning' "ADR-0224 refinement authority missing"
Require-Pattern "ADR-0225#Decision" $adr0225Decision '(?s)selectively supersedes ADR-0222 Decision 1.*does not change.*exact.*Approved vN.*Fable' "ADR-0225 selective authority missing"
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0225 \|.*\| Accepted \|.*\| ADR-0222 Decision 1 \| - \|' "ADR-0225 decision-index row missing"
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0223 \|.*\| Accepted \|.*\| ADR-0221 Decision 2 \(refines\); ADR-0222 Decision 7 \| ADR-0391 \(Scope Ledger review\)[^|\r\n]*\|' "ADR-0223 decision-index row missing"
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0391 \|.*\| Accepted \|.*Scope Ledger provisions of ADR-0223, ADR-0331, ADR-0335, ADR-0336' "ADR-0391 decision-index row missing"
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0392 \|.*\| Accepted \|.*Refines ADR-0391 evidence challenge and ADR-0335 review sequence' "ADR-0392 decision-index row missing"
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0222 \|.*\| Accepted \|.*ADR-0221 \(selected clauses\).*\| (?=[^|\r\n]*ADR-0223 \(Decision 7\))(?=[^|\r\n]*ADR-0225 \(Decision 1\))[^|\r\n]*\|' "ADR-0222 decision-index reciprocal link missing"
Require-Pattern "docs/decision-log.md" $decisionLog '(?m)^\| ADR-0221 \|.*\| Accepted \|.*\| (?=[^|\r\n]*ADR-0222 \(selected clauses\))(?=[^|\r\n]*ADR-0223 \(refines Decision 2\))(?=[^|\r\n]*ADR-0224 \(refines evidence/planning\))[^|\r\n]*\|' "ADR-0221 reciprocal decision-index link missing"

Require-Text "docs/workflow-eval-cases.md" $text["docs/workflow-eval-cases.md"] "optional, non-authoritative" "workflow evaluation cases are not marked optional"

$map = Get-MarkdownSection $agents "## Detailed Routes"
if ($map -eq "") { Add-Failure "AGENTS.md detailed route map missing" }
foreach ($target in [regex]::Matches($map, '`([^`]+)`') | ForEach-Object { $_.Groups[1].Value } | Sort-Object -Unique) {
  if (-not (Test-Path -LiteralPath (Join-Path $root $target) -PathType Leaf)) { Add-Failure "AGENTS.md route target missing: $target" }
}

if ($BaselineRevision -ne "") {
  $ChangedPaths += @(& git -C $root diff --name-only $BaselineRevision --)
  if ($LASTEXITCODE -ne 0) { Add-Failure "unable to derive changed paths from baseline $BaselineRevision" }
}
# Verify shared Claude discovery routes and read-only reviewer tool boundaries.
if (Test-Path -LiteralPath (Join-Path $root 'CLAUDE.md')) {
  Add-Failure "root CLAUDE.md shadows the shared contract"
}
$canonicalSkills = Join-Path $root '.agents/skills'
$claudeSkills = Join-Path $root '.claude/skills'
foreach ($skill in Get-ChildItem -LiteralPath $canonicalSkills -Directory) {
  $canonical = Join-Path $skill.FullName 'SKILL.md'
  if (-not (Test-Path -LiteralPath $canonical)) { continue }
  $entry = Join-Path $claudeSkills "$($skill.Name)/SKILL.md"
  if (-not (Test-Path -LiteralPath $entry)) {
    Add-Failure "Claude skill route missing: $($skill.Name)"
    continue
  }
  $entryText = Get-Content -LiteralPath $entry -Raw
  $canonicalText = Get-Content -LiteralPath $canonical -Raw
  $desc = [regex]::Match($canonicalText, '(?m)^description: .+$').Value.Trim()
  if (-not $desc -or -not $entryText.Contains($desc)) {
    Add-Failure "Claude skill trigger differs: $($skill.Name)"
  }
  if (-not $entryText.Contains(".agents/skills/$($skill.Name)/SKILL.md")) {
    Add-Failure "Claude skill canonical route missing: $($skill.Name)"
  }
}
foreach ($skill in Get-ChildItem -LiteralPath $claudeSkills -Directory) {
  if (-not (Test-Path -LiteralPath (Join-Path $canonicalSkills "$($skill.Name)/SKILL.md"))) {
    Add-Failure "Claude skill has no canonical method: $($skill.Name)"
  }
}
$reviewers = @{
  'fable-scientific-oracle.md' = '.agents/skills/scientific-model-oracle/SKILL.md'
  'fable-requirements-adversary.md' = '.agents/skills/requirements-ambiguity-review/SKILL.md'
  'fable-design-challenger.md' = '.agents/skills/design-challenger/SKILL.md'
  'fable-test-strategy-adversary.md' = '.agents/skills/test-strategy-adversary/SKILL.md'
  'fable-code-reviewer.md' = '.agents/skills/go-code-quality-review/SKILL.md'
  'fable-scope-adversary.md' = 'docs/change-workflow.md'
  'fable-fresh-verifier.md' = 'docs/review-checklist.md'
}
foreach ($name in $reviewers.Keys) {
  $path = Join-Path $root ".claude/agents/$name"
  if (-not (Test-Path -LiteralPath $path)) { Add-Failure "Claude reviewer missing: $name"; continue }
  $body = Get-Content -LiteralPath $path -Raw
  if (-not $body.Contains($reviewers[$name])) { Add-Failure "Claude reviewer method missing: $name" }
  if ($name -eq 'fable-code-reviewer.md') {
    Require-Text ".claude/agents/$name" $body 'Independent Code And Test Review in docs/review-checklist.md' "Claude focused implementation review route missing"
  }
}
foreach ($agent in Get-ChildItem -LiteralPath (Join-Path $root '.claude/agents') -Filter '*.md') {
  $body = Get-Content -LiteralPath $agent.FullName -Raw
  if ($body -notmatch '(?m)^tools: Read, Grep, Glob, Bash\s*$' -or
      $body -notmatch 'do not use Edit, Write, or mutating Bash') {
    Add-Failure "Claude reviewer read-only boundary missing: $($agent.Name)"
  }
}

Write-Host "INFO static checks prove text, ownership, references, trigger representation, and supplied path boundaries only."
Write-Host "INFO they do not prove conversational approval, classification, discovery, validation sufficiency, independence, or engineering quality."
if ($failures.Count -gt 0) {
  Write-Host "FAIL workflow contract check found $($failures.Count) issue(s)."
  exit 1
}
Write-Host "PASS Codex workflow static invariants passed."
exit 0
