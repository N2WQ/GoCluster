# Hosted read-only preflight, build, and final recheck. Only the two
# preflight invocations need a read token. Never load create-release.ps1.
[CmdletBinding()]
param([Parameter(Mandatory)][ValidateSet('preflight','build','recheck')][string]$Phase)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../release-package.ps1')

function Assert-PublicTargetFree([string]$Tag) {
    $ref = "refs/tags/$Tag"
    $lookup = Invoke-NativeResult git @('ls-remote','--exit-code','--tags','https://github.com/N2WQ/GoCluster.git',$ref)
    if ($lookup.ExitCode -ne 2 -or $lookup.Output) { throw "Tag $Tag exists or cannot be verified." }
    # Read access cannot rule out private drafts. Check published releases
    # including prereleases even if a corresponding Git tag was removed.
    $lookup = Invoke-NativeResult gh @('api','--hostname','github.com','--method','GET',
        'repos/N2WQ/GoCluster/releases?per_page=100','--paginate','--jq','.[].tag_name')
    if ($lookup.ExitCode -ne 0 -or -not $lookup.Output -or $lookup.Lines -ccontains $Tag) {
        throw "Release $Tag exists or cannot be verified."
    }
}

function Test-PublicBaseline([string]$Tag, [string]$Commit) {
    $target = @{
        HostName = 'github.com'
        NameWithOwner = 'N2WQ/GoCluster'
        Repository = 'github.com/N2WQ/GoCluster'
        PushUrl = 'https://github.com/N2WQ/GoCluster.git'
    }
    $latest = Get-LatestPublishedBaseline $target
    $resolved = Resolve-UpgradeBaseline $latest $env:GITHUB_SHA
    Assert-RemoteUpgradeBaseline $target $latest $resolved
    if ($Tag -and ($latest -cne $Tag -or $resolved -cne $Commit)) {
        throw 'Latest stable release changed during rehearsal.'
    }
    return @{base_tag=$latest; base=$resolved}
}

if ($env:GITHUB_REPOSITORY -cne 'N2WQ/GoCluster' -or $env:GITHUB_REF -cne 'refs/heads/qualify-stage3' -or
    $env:GITHUB_EVENT_NAME -cne 'push' -or $env:RUNNER_ENVIRONMENT -cne 'github-hosted' -or
    (Get-HeadCommit) -cne $env:GITHUB_SHA) { throw 'Expected the hosted rehearsal push commit.' }

$plan = Join-Path $env:RUNNER_TEMP 'preflight.json'
if ($Phase -eq 'preflight') {
    $data = Test-PublicBaseline '' ''
    $id = New-ReleaseIdentity $env:GITHUB_SHA
    Assert-PublicTargetFree $id.ReleaseTag
    $data.tag = $id.ReleaseTag
    $data.built = $id.BuildTime
    $data | ConvertTo-Json | Set-Content -LiteralPath $plan
    return
}
if ($Phase -eq 'recheck') {
    $data = $env:BUILD_RECORD | ConvertFrom-Json
    Assert-PublicTargetFree $data.tag
    $null = Test-PublicBaseline $data.base_tag $data.base
    return
}

$data = Get-Content -LiteralPath $plan -Raw | ConvertFrom-Json
$set = New-ReleasePackageSet -BaseReleaseTag $data.base_tag -BuildUtc ([datetime]$data.built).ToUniversalTime()
$id = $set.Identity
if ($set.BaseCommit -cne $data.base -or $id.ReleaseTag -cne $data.tag -or $id.CommitId -cne $env:GITHUB_SHA) {
    throw 'Build differs from preflight.'
}
& python3 -B scripts/test-release-package.py --static-only --dir $set.Root --commit $id.CommitId `
    --short $id.Commit --tag $id.ReleaseTag --built $id.BuildTime --base $set.BaseCommit
if ($LASTEXITCODE) { throw 'Independent package inspection failed.' }

# Copy only the four verified outputs. Keep the expected hashes separate
# from the downloadable bundle so a replacement manifest cannot bless it.
$out = Join-Path $env:RUNNER_TEMP 'packages'
New-Item -ItemType Directory -Path $out | Out-Null
$record = [ordered]@{
    sha=$id.CommitId; short=$id.Commit; tag=$id.ReleaseTag; built=$id.BuildTime
    run_id=$env:GITHUB_RUN_ID; run_attempt=$env:GITHUB_RUN_ATTEMPT
    base=$set.BaseCommit; base_tag=$data.base_tag; archives=@{}; binaries=@{}
}
$lines = foreach ($platform in $set.SHA256.Keys) {
    $windows = $platform.StartsWith('windows-')
    $suffix = if ($windows) { 'zip' } else { 'tar.gz' }
    $exe = if ($windows) { 'gocluster.exe' } else { 'gocluster' }
    $name = "gocluster-$platform.$suffix"
    Copy-Item -LiteralPath (Join-Path $set.Root $name) -Destination $out
    $record.archives[$platform] = $set.SHA256[$platform].ToLowerInvariant()
    $record.binaries[$platform] = (Get-FileHash -LiteralPath (Join-Path $set.Root "$platform/$exe") -Algorithm SHA256).Hash.ToLowerInvariant()
    "$($record.archives[$platform])  $name"
}
$lines | Set-Content -LiteralPath (Join-Path $out 'SHA256SUMS') -Encoding ascii
$env:BUILD_RECORD = $record | ConvertTo-Json -Compress
& python3 -B scripts/qualification/report.py check
if ($LASTEXITCODE) { throw 'Invalid build record or package set.' }
"record=$env:BUILD_RECORD" | Add-Content -LiteralPath $env:GITHUB_OUTPUT
