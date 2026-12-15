<#
.SYNOPSIS
	Build a Windows amd64 ready-to-run GoCluster release package.

.DESCRIPTION
    Builds a local ZIP and validates an isolated installation. Scheduled
    automation owns publication. The script refuses a missing or false
    -PackageOnly switch before preparing any files.

.PARAMETER PackageOnly
    Required. Create the local package.

.PARAMETER AllowDirty
    Allow local package creation from a dirty worktree without an upgrade report.

.PARAMETER OutputDir
	ZIP output directory, absolute or relative to the repository. Defaults to the repository root.

.PARAMETER PackageName
	Safe single-component base name for the generated zip package.

.PARAMETER PackageDirectoryName
	Safe single-component directory name at the repository root and inside the ZIP.

.PARAMETER Remote
    Git remote whose configured push URL supplies the optional source comparison
    link. Defaults to origin. The lookup reads local Git configuration only.

.PARAMETER BaseReleaseTag
    Optional local tag pointing to a strict ancestor of HEAD. Include the
    upgrade report and configuration comparison for that baseline.

.PARAMETER SkipCodeMapCheck
	Skip the generated code-map freshness check. Only allowed with -PackageOnly
	for local package testing.

.NOTES
    Prerequisites include native Windows, Go, Git and hydrated Git LFS assets.
    Reports require dyff 1.12.0. A networked build host requires elevation
    for the clean-extract test's temporary program-specific firewall blocks.
	Executed Go helpers disable CGO temporarily; caller CGO settings are restored.
	Packaged binaries retain the caller CGO settings.
    Builds a binary and creates package directories and a ZIP.
    Packages stamp the UTC date and last four commit hash characters,
    for example 261006r9abc. Keep credentials and operational state private.
	Markerless legacy outputs are backed up automatically after preparation.
	Marked outputs require an unchanged ownership manifest. Source and output
	directories must have no concurrent writers during packaging.
#>

[CmdletBinding()]
param(
    [switch]$PackageOnly,
    [switch]$AllowDirty,
    [string]$OutputDir = ".",
    [string]$PackageName = "gocluster-windows-amd64",
    [string]$PackageDirectoryName = "ready_to_run",
    [string]$Remote = "origin",
    [switch]$SkipCodeMapCheck,
    [string]$BaseReleaseTag
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
if (-not $PackageOnly) {
    throw 'Manual publication is disabled. Use -PackageOnly to build a local ZIP.'
}
. (Join-Path $PSScriptRoot 'release-package.ps1')

function Resolve-ComparisonUrl {
    param([string]$Remote)

    $result = Invoke-NativeResult -CommandName 'git' -Arguments @('remote', 'get-url', '--push', '--all', $Remote)
    if ($result.ExitCode -ne 0 -or $result.Lines.Count -ne 1) { throw "Remote $Remote must have one unambiguous push URL." }
    $pushUrl = $result.Output.Trim()
    if ($pushUrl -match '^git@(?<server>[^/:\s]+):(?<owner>[^/\s]+)/(?<repo>[^/\s]+?)(?:\.git)?$') {
        $hostName = $Matches.server; $owner = $Matches.owner; $repo = $Matches.repo
    } else {
        $uri = $null
        if (-not [Uri]::TryCreate($pushUrl, [UriKind]::Absolute, [ref]$uri) -or $uri.Scheme -notin @('https', 'ssh') -or
            -not $uri.IsDefaultPort -or $uri.Query -or $uri.Fragment -or $uri.AbsolutePath -notmatch '^/(?<owner>[^/]+)/(?<repo>[^/]+?)(?:\.git)?$') {
            throw "Remote $Remote is not an unambiguous GitHub repository URL."
        }
        $hostName = $uri.DnsSafeHost; $owner = $Matches.owner; $repo = $Matches.repo
    }
    if ($owner -notmatch '^[A-Za-z0-9_.-]+$' -or $repo -notmatch '^[A-Za-z0-9_.-]+$' -or $owner -in @('.', '..') -or $repo -in @('.', '..')) {
        throw "Remote $Remote contains an invalid repository identity."
    }
    return "https://$hostName/$owner/$repo"
}

function Assert-ReleaseArchive {
    param([string]$ZipPath, [string]$PackageDirectoryName, [object[]]$Inventory, [string]$AssetManifest)

    # The working tree and staging directory are not authorities for release
    # assets. Their expected hashes come from the captured release commit.
    $required = @{}
    foreach ($asset in (Get-Content -Raw -LiteralPath $AssetManifest | ConvertFrom-Json)) {
        $required.Add($asset.path, $asset.sha256)
    }
    if (-not $required.Count) { throw 'Empty release asset manifest.' }
    $expected = @{}
    $directories = @{}
    $directories[$PackageDirectoryName] = $true
    foreach ($item in $Inventory) {
        if ($item.Kind -eq 'directory') {
            if ($item.Path -match '^data/(fcc|rbn)(/|$)' -and -not @($required.Keys | Where-Object { $_.StartsWith($item.Path + '/', [StringComparison]::Ordinal) }).Count) {
                throw "Unexpected restricted release directory: $($item.Path)"
            }
            $directories.Add("$PackageDirectoryName/$($item.Path)", $true)
            continue
        }
        if ($item.Path -match '^data/(fcc|rbn)/' -and -not $required.ContainsKey($item.Path)) {
            throw "Unexpected restricted release asset: $($item.Path)"
        }
        if ($required.ContainsKey($item.Path) -and $item.Sha256 -ine $required[$item.Path]) {
            throw "Release commit SHA-256 mismatch in staging: $($item.Path)"
        }
        $expected.Add("$PackageDirectoryName/$($item.Path)", $item.Sha256)
    }
    foreach ($path in $required.Keys) {
        if (-not $expected.ContainsKey("$PackageDirectoryName/$path")) { throw "Missing required release asset: $path" }
    }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [IO.Compression.ZipFile]::OpenRead($ZipPath)
    try {
        $sha = [Security.Cryptography.SHA256]::Create()
        try {
            foreach ($entry in $zip.Entries) {
                $name = $entry.FullName.Replace('\', '/')
                if ($name.EndsWith('/')) {
                    # Empty directory entries are permitted only for genuine staged directories.
                    if (-not $directories.ContainsKey($name.Substring(0, $name.Length - 1))) {
                        throw "Unexpected ZIP directory: $name"
                    }
                    continue
                }
                if (-not $expected.ContainsKey($name)) { throw "Unexpected or duplicate ZIP file: $name" }
                $stream = $entry.Open()
                try { $actual = [BitConverter]::ToString($sha.ComputeHash($stream)).Replace('-', '') }
                finally { $stream.Dispose() }
                if ($actual -ine $expected[$name]) { throw "Release ZIP SHA-256 mismatch: $name" }
                $expected.Remove($name)
            }
            if ($expected.Count) { throw "Missing ZIP file: $(($expected.Keys | Sort-Object) -join ', ')" }
        } finally { $sha.Dispose() }
    } finally { $zip.Dispose() }
}

function Assert-SafePackageName {
    param([string]$Name, [string]$Description)

    if ([string]::IsNullOrWhiteSpace($Name) -or $Name -in @('.', '..') -or $Name.EndsWith('.') -or $Name.EndsWith(' ') -or
        $Name.IndexOfAny([IO.Path]::GetInvalidFileNameChars()) -ge 0 -or
        $Name -match '[\\/:*?"<>|\x00-\x1f]' -or $Name -match '^(?i:CON|PRN|AUX|NUL|COM[1-9\u00b9\u00b2\u00b3]|LPT[1-9\u00b9\u00b2\u00b3])(?:\.|$)') {
        throw "$Description must be a safe single Windows path component."
    }
}

function Get-ReleasePaths {
    param([string]$RepoRoot, [string]$OutputDir, [string]$PackageName, [string]$PackageDirectoryName)

    Assert-SafePackageName $PackageName 'PackageName'
    Assert-SafePackageName $PackageDirectoryName 'PackageDirectoryName'
    if ($PackageDirectoryName -ieq '.tmp') { throw 'PackageDirectoryName collides with the private build directory.' }
    if ([string]::IsNullOrWhiteSpace($OutputDir)) { throw 'OutputDir must not be empty.' }
    if ($OutputDir -match '^[A-Za-z]:(?![\\/])|^[\\/](?![\\/])') { throw 'OutputDir must be repository-relative or a fully qualified absolute directory.' }
    if ($OutputDir -match '(?:^|[\\/])\.\.(?:[\\/]|$)') { throw 'OutputDir must not contain parent-directory traversal; use an explicit absolute directory.' }
    # Windows canonicalization can erase trailing dots/spaces in intermediate
    # components. Validate the spelling before resolving it to a destination.
    $rawComponents = @($OutputDir -split '[\\/]')
    for ($index = 0; $index -lt $rawComponents.Count; $index++) {
        $component = $rawComponents[$index]
        if (-not $component -or $component -ceq '.' -or ($index -eq 0 -and $component -match '^[A-Za-z]:$')) { continue }
        Assert-SafePackageName $component 'OutputDir component'
    }
    $repoPath = [IO.Path]::GetFullPath($RepoRoot).TrimEnd('\', '/')
    $outputPath = if ([IO.Path]::IsPathRooted($OutputDir)) { [IO.Path]::GetFullPath($OutputDir) } else { [IO.Path]::GetFullPath((Join-Path $repoPath $OutputDir)) }
    $outputRootPath = [IO.Path]::GetPathRoot($outputPath)
    if ($outputPath.TrimEnd('\', '/') -ieq $outputRootPath.TrimEnd('\', '/')) {
        $outputPath = $outputRootPath
    } else {
        $outputPath = $outputPath.TrimEnd('\', '/')
    }
    foreach ($component in ($outputPath.Substring([IO.Path]::GetPathRoot($outputPath).Length) -split '[\\/]')) {
        if ($component) { Assert-SafePackageName $component 'OutputDir component' }
    }
    $stagePath = [IO.Path]::GetFullPath((Join-Path $repoPath $PackageDirectoryName))
    $zipPath = [IO.Path]::GetFullPath((Join-Path $outputPath "$PackageName.zip"))
    if ($outputPath -match '(?i)(?:^|[\\/])\.git(?:[\\/]|$)' -or $PackageDirectoryName -ieq '.git' -or
        (Test-PathWithin $outputPath $stagePath) -or
        (Test-PathWithin $zipPath $stagePath) -or
        ((Test-PathWithin $repoPath $outputPath) -and -not $outputPath.Equals($repoPath, [StringComparison]::OrdinalIgnoreCase))) {
        throw 'Output paths overlap staging, repository ancestors, or Git metadata.'
    }
    foreach ($path in @($repoPath, $outputPath, $stagePath, $zipPath)) { Assert-NoReparsePath $path }
    if ((Test-Path -LiteralPath $outputPath) -and -not (Test-Path -LiteralPath $outputPath -PathType Container)) { throw 'OutputDir is not a directory.' }
    # Git's tracked list protects source even when a tracked destination is
    # missing locally. Directory ownership protects unrelated untracked data.
    $tracked = Invoke-NativeResult -CommandName 'git' -Arguments @('-C', $repoPath, 'ls-files', '-z')
    if ($tracked.ExitCode -ne 0) { throw "Unable to verify output/source collisions.`n$($tracked.Output)" }
    foreach ($relative in $tracked.Output.Split([char]0)) {
        if (-not $relative) { continue }
        $source = [IO.Path]::GetFullPath((Join-Path $repoPath $relative))
        if ((Test-PathWithin $source $stagePath) -or $source.Equals($zipPath, [StringComparison]::OrdinalIgnoreCase)) { throw "Output collides with tracked source: $relative" }
    }
    return [pscustomobject]@{ RepoRoot = $repoPath; OutputRoot = $outputPath; StageRoot = $stagePath; ZipPath = $zipPath }
}

function Assert-OwnedReleaseOutputs {
    param([object]$Paths, [switch]$AllowLegacy)

    $stageExists = Test-Path -LiteralPath $Paths.StageRoot
    $zipExists = Test-Path -LiteralPath $Paths.ZipPath
    if (-not $stageExists -and -not $zipExists) { return $null }
    $markerPath = Join-Path $Paths.StageRoot '.gocluster-release-owner.json'
    if ($AllowLegacy -and -not (Test-Path -LiteralPath $markerPath)) {
        if (($stageExists -and -not (Test-Path -LiteralPath $Paths.StageRoot -PathType Container)) -or
            ($zipExists -and -not (Test-Path -LiteralPath $Paths.ZipPath -PathType Leaf))) {
            throw 'Existing release destinations have incompatible types; staging must be a directory and the ZIP must be a file.'
        }
        foreach ($path in @($Paths.StageRoot, $Paths.ZipPath)) { Assert-NoReparsePath $path }
        if ($stageExists) { Get-StageInventory $Paths.StageRoot | Out-Null }
        return $null
    }
    if (-not (Test-Path -LiteralPath $Paths.StageRoot -PathType Container) -or
        -not (Test-Path -LiteralPath $Paths.ZipPath -PathType Leaf) -or -not (Test-Path -LiteralPath $markerPath -PathType Leaf)) {
        throw 'Existing release outputs have no verifiable ownership. Move legacy or unrelated outputs aside before retrying.'
    }
    foreach ($path in @($Paths.StageRoot, $Paths.ZipPath, $markerPath)) { Assert-NoReparsePath $path }
    $owner = [IO.File]::ReadAllText($markerPath) | ConvertFrom-Json
    if ($owner.Schema -ne 1 -or $owner.RepoRoot -ine $Paths.RepoRoot -or $owner.StageRoot -ine $Paths.StageRoot -or $owner.ZipPath -ine $Paths.ZipPath -or
        $owner.ZipSha256 -cne (Get-FileHash -LiteralPath $Paths.ZipPath -Algorithm SHA256).Hash) {
        throw 'Existing release output ownership or ZIP contents changed. Move outputs aside before retrying.'
    }
    Assert-StageInventory -StageRoot $Paths.StageRoot -Expected @($owner.Entries)
    return $owner
}

function Write-ReleaseOwnership {
    param([object]$Paths, [string]$PreparedStage, [string]$PreparedZip)

    $owner = [ordered]@{ Schema = 1; RepoRoot = $Paths.RepoRoot; StageRoot = $Paths.StageRoot; ZipPath = $Paths.ZipPath
        ZipSha256 = (Get-FileHash -LiteralPath $PreparedZip -Algorithm SHA256).Hash; Entries = @(Get-StageInventory $PreparedStage) }
    # Written after archiving: private replacement bookkeeping is never shipped.
    $owner | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath (Join-Path $PreparedStage '.gocluster-release-owner.json') -Encoding UTF8
    return [pscustomobject]$owner
}

function Complete-ReleaseOutputs {
    param([object]$Paths, [string]$PreparedStage, [string]$PreparedZip, [string]$RunRoot, [object]$NewOwner)

    $verifiedPaths = Get-ReleasePaths -RepoRoot $Paths.RepoRoot -OutputDir $Paths.OutputRoot -PackageName $PackageName -PackageDirectoryName $PackageDirectoryName
    $oldOwner = Assert-OwnedReleaseOutputs $verifiedPaths -AllowLegacy
    $stageBackup = Join-Path $RunRoot 'previous-stage'
    $zipBackup = $Paths.ZipPath + '.rollback-' + [guid]::NewGuid().ToString('N')
    $stageSaved = $false; $zipSaved = $false; $stagePromoted = $false; $zipPromoted = $false
    New-Item -ItemType Directory -Path $Paths.OutputRoot -Force | Out-Null
    try {
        if (Test-Path -LiteralPath $Paths.StageRoot) { [IO.Directory]::Move($Paths.StageRoot, $stageBackup); $stageSaved = $true }
        if (Test-Path -LiteralPath $Paths.ZipPath) { [IO.File]::Move($Paths.ZipPath, $zipBackup); $zipSaved = $true }
        [IO.Directory]::Move($PreparedStage, $Paths.StageRoot); $stagePromoted = $true
        [IO.File]::Move($PreparedZip, $Paths.ZipPath); $zipPromoted = $true
        Assert-OwnedReleaseOutputs $Paths | Out-Null
    } catch {
        $promotionError = $_
        try {
            if ($stagePromoted) {
                Assert-StageInventory -StageRoot $Paths.StageRoot -Expected @($NewOwner.Entries)
                Assert-NoReparsePath $Paths.StageRoot
                # The freshly promoted stage has the run's independently checked
                # inventory. Move it back into the owned run before cleanup.
                [IO.Directory]::Move($Paths.StageRoot, $PreparedStage)
            }
            if ($zipPromoted) {
                Assert-NoReparsePath $Paths.ZipPath
                if ((Get-FileHash -LiteralPath $Paths.ZipPath -Algorithm SHA256).Hash -cne $NewOwner.ZipSha256) { throw 'Promoted ZIP changed during recovery.' }
                [IO.File]::Move($Paths.ZipPath, $PreparedZip)
            }
            if ($stageSaved) { [IO.Directory]::Move($stageBackup, $Paths.StageRoot) }
            if ($zipSaved) { [IO.File]::Move($zipBackup, $Paths.ZipPath) }
        } catch {
            $script:retainRunRoot = $true
            Write-Warning "Output recovery failed: $($_.Exception.Message). Preserve $RunRoot and $zipBackup; inspect both destinations before retrying."
        }
        throw $promotionError
    }
    try {
        if ($null -eq $oldOwner -and ($stageSaved -or $zipSaved)) {
            # Legacy contents are unknown user data: preserve them permanently,
            # and exempt this run from the outer temporary-directory cleanup.
            $script:retainRunRoot = $true
            if ($zipSaved) { [IO.File]::Move($zipBackup, (Join-Path $RunRoot 'previous-package.zip')) }
            Write-Host "Legacy release outputs preserved at: $RunRoot"
            return
        }
        if ($stageSaved) {
            Assert-StageInventory -StageRoot $stageBackup -Expected @($oldOwner.Entries)
            Remove-RunDirectory -Path $stageBackup -RunRoot $RunRoot
        }
        if ($zipSaved) {
            Assert-NoReparsePath $zipBackup
            if ((Get-FileHash -LiteralPath $zipBackup -Algorithm SHA256).Hash -cne $oldOwner.ZipSha256) { throw "Previous ZIP changed; preserved at $zipBackup" }
            Remove-Item -LiteralPath $zipBackup -Force
        }
    } catch {
        $script:retainRunRoot = $true
        Write-Warning "Previous output disposal failed: $($_.Exception.Message). Preserve $stageBackup and $zipBackup; inspect both destinations before retrying."
        throw
    }
}

$repoRoot = Resolve-RepoRoot
$oldGOOS = $env:GOOS
$oldGOARCH = $env:GOARCH
$runRoot = $null
$script:retainRunRoot = $false
Push-Location $repoRoot
try {
    $dirtyPreview = @(Assert-CleanWorktree -RepoRoot $repoRoot -AllowDirty:$AllowDirty).Count -gt 0
    if ($BaseReleaseTag -and $dirtyPreview) {
        throw 'Upgrade reports require a clean worktree. Omit -BaseReleaseTag for a dirty package-only preview.'
    }
    Assert-GoModulesTidy
    if ($SkipCodeMapCheck) {
        Write-Warning "Skipping generated code-map freshness check for package-only testing."
    } else {
        Assert-CodeMapsFresh
    }

    $commitId = Get-HeadCommit
    $identity = New-ReleaseIdentity $commitId
    $version = $identity.Version
    $releaseTag = $identity.ReleaseTag

    $paths = Get-ReleasePaths -RepoRoot $repoRoot -OutputDir $OutputDir -PackageName $PackageName -PackageDirectoryName $PackageDirectoryName
    Assert-OwnedReleaseOutputs $paths -AllowLegacy | Out-Null
    $repositoryUrl = ''
    $baseCommit = $null
    if ($BaseReleaseTag) {
        $repositoryUrl = Resolve-ComparisonUrl $Remote
        $baseCommit = Resolve-UpgradeBaseline -Tag $BaseReleaseTag -CommitId $commitId
    }

    # One run directory on the repository's volume permits directory promotion
    # without cross-volume moves. .tmp is an existing ignored build boundary.
    $runRoot = [IO.Path]::GetFullPath((Join-Path $repoRoot ('.tmp/release-' + [guid]::NewGuid().ToString('N'))))
    Assert-NoReparsePath $runRoot
    if (Test-Path -LiteralPath $runRoot) { throw 'Release run directory already exists.' }
    $stageRoot = Join-Path $runRoot $PackageDirectoryName
    $preparedZip = Join-Path $runRoot "$PackageName.zip"
    $zipPath = $paths.ZipPath
    $assetManifest = New-CommonPayload $repoRoot $runRoot $stageRoot $identity $dirtyPreview `
        $BaseReleaseTag $baseCommit $repositoryUrl @("$PackageName.zip") $PackageDirectoryName
    New-TargetArchive -RepoRoot $repoRoot -StageRoot $stageRoot -DirectoryName $PackageDirectoryName `
        -Identity $identity -Platform windows-amd64 -Archive $preparedZip -Local
    $owner = Write-ReleaseOwnership -Paths $paths -PreparedStage $stageRoot -PreparedZip $preparedZip
    Assert-ReleaseArchive $preparedZip $PackageDirectoryName $owner.Entries $assetManifest
    & (Join-Path $PSScriptRoot 'test-release-smoke.ps1') -ZipPath $preparedZip -PackageDirectoryName $PackageDirectoryName
    Assert-ReleaseSourceUnchanged -RepoRoot $repoRoot -CommitId $commitId -AllowDirty:$AllowDirty
    Complete-ReleaseOutputs -Paths $paths -PreparedStage $stageRoot -PreparedZip $preparedZip -RunRoot $runRoot -NewOwner $owner

    Write-Host "Release package: $zipPath"
    Write-Host "Release version: $version"
    Write-Host "Release tag: $releaseTag"

    Write-Host "Package-only mode: no tag, push, or GitHub Release was created."
}
finally {
    try {
        if ($null -ne $runRoot -and -not $script:retainRunRoot) { Remove-RunDirectory -Path $runRoot -RunRoot $runRoot }
    } finally {
        if ($null -eq $oldGOOS) { Remove-Item Env:GOOS -ErrorAction SilentlyContinue } else { $env:GOOS = $oldGOOS }
        if ($null -eq $oldGOARCH) { Remove-Item Env:GOARCH -ErrorAction SilentlyContinue } else { $env:GOARCH = $oldGOARCH }
        Pop-Location
    }
}
