# Run against a trusted clean checkout. No tags, publication or cluster startup.
[CmdletBinding()]
param([string]$BaseReleaseTag, [switch]$TestLastFailure)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
. (Join-Path $PSScriptRoot 'release-package.ps1')
$invoke = ${function:Invoke-CheckedCommand}
$builds = [Collections.Generic.List[object]]::new()
$attempts = [Collections.Generic.List[string]]::new()
$inject = $false

# Record the real linker invocation. Trimmed Go build info omits -ldflags.
function Invoke-CheckedCommand {
    param([string]$CommandName, [string[]]$Arguments, [string]$FailureMessage)

    if ($CommandName -eq 'go' -and $Arguments[0] -eq 'build') {
        $builds.Add(@{ Target = "$env:GOOS-$env:GOARCH"; Flags = $Arguments[[array]::IndexOf($Arguments,'-ldflags') + 1] })
    }
    if ($Arguments -contains './cmd/release_package') {
        $out = $Arguments[[array]::IndexOf($Arguments,'-out') + 1]
        $attempts.Add($out)
        if ($inject -and $attempts.Count -eq 4) {
            if (@($attempts[0..2] | Where-Object { Test-Path -LiteralPath $_ -PathType Leaf }).Count -ne 3) {
                throw 'Earlier packages were never built.'
            }
            throw 'Injected fourth archive failure.'
        }
    }
    & $invoke @PSBoundParameters
}

function Assert-PreservedArchives {
    param($Set, [string[]]$Paths)
    foreach ($path in $Paths) {
        $key = [IO.Path]::GetFileName($path) -replace '^gocluster-|\.zip$|\.tar\.gz$',''
        if ((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash -cne $Set.SHA256[$key]) {
            throw "Lost or changed archive $path"
        }
    }
}

Push-Location (Resolve-RepoRoot)
try {
    $set = New-ReleasePackageSet -BaseReleaseTag $BaseReleaseTag
    $id = $set.Identity
    $expected = "-X main.Version=$($id.ReleaseTag.Substring(0,6)) -X main.ReleaseTag=$($id.ReleaseTag) -X main.Commit=$($id.Commit) -X main.BuildTime=$($id.BuildTime)"
    if ($builds.Count -ne 4 -or $attempts.Count -ne 4 -or $set.SHA256.Count -ne 4) { throw 'Incomplete set.' }
    foreach ($key in $set.SHA256.Keys) {
        $match = @($builds | Where-Object { $_.Target -ceq $key })
        if ($match.Count -ne 1 -or $match[0].Flags -cne $expected) { throw "Wrong build stamp for $key" }
    }
    $paths = $attempts.ToArray()
    Assert-PreservedArchives $set $paths
    $python = if ($env:OS -eq 'Windows_NT') { 'python' } else { 'python3' }
    $check = @('-B','scripts/test-release-package.py','--dir',$set.Root,'--commit',$id.CommitId,
        '--short',$id.Commit,'--tag',$id.ReleaseTag,'--built',$id.BuildTime)
    if ($BaseReleaseTag) { $check += @('--base',$set.BaseCommit,'--base-tag',$BaseReleaseTag) }
    & $python @check
    if ($LASTEXITCODE -ne 0) { throw 'Independent archive inspection failed.' }
    if ($TestLastFailure) {
        $attempts.Clear()
        $inject = $true
        try {
            $null = New-ReleasePackageSet -BaseReleaseTag $BaseReleaseTag
            throw 'Partial package set accepted.'
        } catch {
            if ($_.Exception.Message -cne 'Injected fourth archive failure.') { throw }
        }
        if (Test-Path -LiteralPath (Split-Path -Parent $attempts[3])) { throw 'Partial package workspace remains.' }
        Assert-PreservedArchives $set $paths
        Write-Host 'Fourth archive failure preserved all prior outputs.'
    }
    Write-Host "Verified private package set $($set.Root)"
} finally { Pop-Location }
