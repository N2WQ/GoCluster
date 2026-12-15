<#
.SYNOPSIS
    Check automatic commit-suffix tags and local package parameters.
.DESCRIPTION
    Parses the release script, exercises its parameter block in a noninteractive
    child process and runs the shared identity assignments. The safety suite
    checks actual invocations with and without -PackageOnly.
.NOTES
    Prerequisites: Windows PowerShell. Writes one temporary parameter probe file.
    Side effects: no network calls, Git mutations, or release publication.
#>
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$tokens = $null
$parseErrors = $null
$sourcePath = Join-Path $PSScriptRoot 'create-release.ps1'
$ast = [Management.Automation.Language.Parser]::ParseFile($sourcePath, [ref]$tokens, [ref]$parseErrors)
if ($parseErrors.Count) { throw ($parseErrors | Out-String) }

$probePath = Join-Path ([IO.Path]::GetTempPath()) ('release-parameters-' + [guid]::NewGuid().ToString('N') + '.ps1')
function Invoke-ParameterProbe([string[]]$ProbeArguments) {
    # Windows PowerShell wraps native stderr in ErrorRecords even when redirected.
    # Expected binding failures are evidence, not terminating fixture failures.
    $ErrorActionPreference = 'Continue'
    $output = & powershell.exe -NoProfile -NonInteractive -File $probePath @ProbeArguments 2>&1
    return [pscustomobject]@{ Output = ($output | Out-String).Trim(); ExitCode = $LASTEXITCODE }
}
try {
    $parameterAttributes = ($ast.ParamBlock.Attributes | ForEach-Object { $_.Extent.Text }) -join "`n"
    ($parameterAttributes + "`n" + $ast.ParamBlock.Extent.Text + "`n" + 'Write-Output "bound"') | Set-Content -LiteralPath $probePath
    foreach ($packageOnly in @($false, $true)) {
        $probeArguments = if ($packageOnly) { @('-PackageOnly') } else { @() }
        $result = Invoke-ParameterProbe $probeArguments
        if ($result.ExitCode -ne 0 -or $result.Output -cne 'bound') { throw 'Release parameters prompted or failed without a release number' }
    }
    $result = Invoke-ParameterProbe @('-ReleaseNumber', '2')
    if ($result.ExitCode -eq 0 -or $result.Output -notmatch 'ReleaseNumber') { throw 'Removed release number parameter was accepted' }
} finally {
    Remove-Item -LiteralPath $probePath -Force -ErrorAction SilentlyContinue
}

$shared = [Management.Automation.Language.Parser]::ParseFile((Join-Path $PSScriptRoot 'release-package.ps1'), [ref]$tokens, [ref]$parseErrors)
if ($parseErrors.Count) { throw ($parseErrors | Out-String) }
function Get-IdentityAssignment([string]$Name) {
    $assignment = @($shared.FindAll({ param($node)
        $node -is [Management.Automation.Language.AssignmentStatementAst] -and
        $node.Left -is [Management.Automation.Language.VariableExpressionAst] -and
        $node.Left.VariablePath.UserPath -ceq $Name
    }, $true))
    if ($assignment.Count -ne 1) { throw "Expected one assignment for $Name" }
    return [scriptblock]::Create($assignment[0].Extent.Text)
}
& {
    $thread = [Threading.Thread]::CurrentThread
    $original = $thread.CurrentCulture
    try {
        $thread.CurrentCulture = [Globalization.CultureInfo]::new('th-TH')
        $buildUtc = [datetime]::new(2026,10,3,16,42,10,[DateTimeKind]::Utc)
        . (Get-IdentityAssignment 'version')
        . (Get-IdentityAssignment 'buildTime')
        if ($version -cne '261003' -or $buildTime -cne '2026-10-03T16:42:10Z') { throw 'Culture-dependent release identity' }
    } finally { $thread.CurrentCulture = $original }
}
$commit = '3d8c007ae164'
$buildTime = '2026-10-03T16:42:10Z'
foreach ($vector in @(
    @{ CommitId = '3d8c007ae164012345678901234567890123459abc'; Tag = '261003r9abc' },
    @{ CommitId = '3d8c007ae16401234567890123456789012345000f'; Tag = '261003r000f' },
    @{ CommitId = ('3d8c007ae164' + ('0' * 48) + '9abc'); Tag = '261003r9abc' }
)) {
    $commitId = $vector.CommitId
    $buildUtc = [DateTimeOffset]::Parse($buildTime).UtcDateTime
    . (Get-IdentityAssignment 'version')
    . (Get-IdentityAssignment 'releaseTag')
    . (Get-IdentityAssignment 'ldflags')
    if ($version -cne '261003' -or $releaseTag -cne $vector.Tag -or
        $ldflags -cne "-X main.Version=261003 -X main.ReleaseTag=$($vector.Tag) -X main.Commit=$commit -X main.BuildTime=$buildTime") {
        throw 'Product version, full commit suffix, or executable stamping drifted'
    }
}
# The UTC date changes across midnight even with identical source.
$buildUtc = [DateTimeOffset]::Parse('2026-10-04T00:00:00Z').UtcDateTime
. (Get-IdentityAssignment 'version')
. (Get-IdentityAssignment 'releaseTag')
if ($releaseTag -cne '261004r9abc') { throw 'Release date did not advance at UTC midnight' }
Write-Output 'Local package parameters, automatic tags and stamping passed.'
