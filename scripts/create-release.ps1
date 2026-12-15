<#
.SYNOPSIS
	Build a Windows amd64 ready-to-run GoCluster release package.

.DESCRIPTION
	Creates the ready_to_run payload, renders release README content, builds the
	Windows binary with stamped metadata, writes the release zip, and optionally
	publishes a GitHub release when PackageOnly is not set.

.PARAMETER PackageOnly
	Create the local package without publishing a GitHub release.

.PARAMETER AllowDirty
	Allow local package creation from a dirty worktree. Publishing still requires
	clean, intentional source.

.PARAMETER OutputDir
	ZIP output directory, absolute or relative to the repository. Defaults to the repository root.

.PARAMETER PackageName
	Safe single-component base name for the generated zip package.

.PARAMETER PackageDirectoryName
	Safe single-component directory name at the repository root and inside the ZIP.

.PARAMETER Remote
	Git remote used to resolve the release repository. Defaults to origin.

.PARAMETER BaseReleaseTag
    Optional exact published baseline tag. Publication automatically selects
    the latest stable release when omitted.
.PARAMETER SkipCodeMapCheck
	Skip the generated code-map freshness check. Only allowed with -PackageOnly
	for local package testing.

.NOTES
	Prerequisites: Native Windows, Go, hydrated Git LFS assets, and GitHub CLI
	authentication for publishing. A networked build host requires elevation
	for the clean-extract test's temporary program-specific firewall blocks.
	Executed Go helpers disable CGO temporarily; caller CGO settings are restored.
	Packaged binaries retain the caller CGO settings.
	Side effects: builds a binary, creates package directories/zips, and can
	publish a GitHub release when PackageOnly is omitted.
	Release tags use the UTC date and last four full commit hash characters,
	for example 261006r9abc. Package-only builds stamp the intended tag.
	Safety: do not publish from a dirty worktree; real secrets and private
	operational state must not enter the release payload.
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
. (Join-Path $PSScriptRoot 'release-package.ps1')

function Assert-GitHubCliReady {
    param([string]$HostName)
    if ($null -eq (Get-Command gh -ErrorAction SilentlyContinue)) {
        throw "GitHub CLI 'gh' is required to publish a release. Install gh and run 'gh auth login'."
    }

    Invoke-CheckedCommand -CommandName 'gh' -Arguments @('auth', 'status', '--hostname', $HostName) `
        -FailureMessage "GitHub CLI is not authenticated for $HostName. Run 'gh auth login' before creating a release."
}

function Assert-ReleaseTargetsAvailable {
    param(
        [object]$Target,
        [string]$Version,
        [string]$BaseTag
    )

    $local = Invoke-NativeResult -CommandName 'git' -Arguments @('show-ref', '--exists', "refs/tags/$Version")
    if ($local.ExitCode -eq 0) { throw "Local tag $Version already exists." }
    if ($local.ExitCode -ne 2) { throw "Unable to check local tag $Version.`n$($local.Output)`n$($local.Diagnostic)" }
    $remoteResult = Invoke-NativeResult -CommandName 'git' -Arguments @('ls-remote', '--exit-code', '--tags', $Target.PushUrl, "refs/tags/$Version")
    if ($remoteResult.ExitCode -eq 0) { throw "Remote tag $Version already exists on $($Target.Repository)." }
    if ($remoteResult.ExitCode -ne 2) { throw "Unable to check remote tag $Version.`n$($remoteResult.Output)`n$($remoteResult.Diagnostic)" }

    # A successful, complete listing proves absence without interpreting CLI
    # error prose or confusing repository/authentication 404s with missing tags.
    # Require push access so drafts are visible. Process one API page at a time.
    $repository = Invoke-NativeResult -CommandName 'gh' -Arguments @('repo', 'view', $Target.Repository, '--json', 'nameWithOwner,viewerPermission')
    if ($repository.ExitCode -ne 0) { throw "Unable to verify release repository.`n$($repository.Output)`n$($repository.Diagnostic)" }
    $info = $repository.Output | ConvertFrom-Json
    if ($info -isnot [pscustomobject] -or $info.nameWithOwner -isnot [string] -or $info.viewerPermission -isnot [string] -or
        $info.nameWithOwner -ine $Target.NameWithOwner -or $info.viewerPermission -notin @('ADMIN', 'MAINTAIN', 'WRITE')) {
        throw 'Release repository identity or draft visibility could not be verified.'
    }
    $page = 1
    $publishedBase = $false
    do {
        $response = Invoke-NativeResult -CommandName 'gh' -Arguments @('api', '--hostname', $Target.HostName, '--method', 'GET',
            "repos/$($Target.NameWithOwner)/releases?per_page=100&page=$page")
        if ($response.ExitCode -ne 0) { throw "Unable to check GitHub releases.`n$($response.Output)`n$($response.Diagnostic)" }
        if (-not $response.Output.Trim().StartsWith('[')) { throw 'Invalid GitHub release listing.' }
        # PS5 emits an empty JSON array as one pipeline object; PS7 enumerates
        # it away. A property preserves the array shape in both engines.
        $listing = ConvertFrom-Json -InputObject ('{"items":' + $response.Output + '}')
        if (@($listing.PSObject.Properties).Count -ne 1) { throw 'Invalid GitHub release listing.' }
        $releases = @($listing.items)
        if ($releases.Count -gt 100) { throw 'Invalid GitHub release page size.' }
        foreach ($release in $releases) {
            if ($release.tag_name -isnot [string] -or [string]::IsNullOrWhiteSpace($release.tag_name) -or $release.draft -isnot [bool]) {
                throw 'Invalid GitHub release entry.'
            }
            if ($release.tag_name -ceq $Version) { throw "GitHub Release $Version already exists." }
            if ($BaseTag -and $release.tag_name -ceq $BaseTag) {
                if ($release.prerelease -isnot [bool] -or $release.draft -or $release.prerelease) {
                    throw "Baseline $BaseTag must be a published, non-prerelease GitHub Release."
                }
                $publishedBase = $true
            }
        }
        $page++
    } while ($releases.Count -eq 100)
    if ($BaseTag -and -not $publishedBase) {
        throw "Baseline $BaseTag is not a published GitHub Release on $($Target.Repository)."
    }
}

function Resolve-PublicationTarget {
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
    return [pscustomobject]@{ PushUrl = $pushUrl; HostName = $hostName; NameWithOwner = "$owner/$repo"; Repository = "$hostName/$owner/$repo" }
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

function Publish-GitHubRelease {
    param(
        [string]$ReleaseTag,
        [string]$CommitId,
        [string]$ZipPath,
        [object]$Target,
        [string]$NotesPath
    )

    if (-not (Test-Path -LiteralPath $NotesPath -PathType Leaf)) {
        throw 'The verified release stage is missing UPGRADE.md.'
    }
    Invoke-CheckedCommand -CommandName "git" `
        -Arguments @("tag", "-a", $ReleaseTag, $CommitId, "-m", "Release $ReleaseTag") `
        -FailureMessage "Failed to create tag $ReleaseTag."
    try {
        Invoke-CheckedCommand -CommandName "git" `
            -Arguments @("push", $Target.PushUrl, "refs/tags/${ReleaseTag}:refs/tags/$ReleaseTag") `
            -FailureMessage "Failed to push tag $ReleaseTag to $($Target.Repository)."

        Invoke-CheckedCommand -CommandName "gh" `
            -Arguments @(
                "release",
                "create",
                $ReleaseTag,
                $ZipPath,
                "--repo",
                $Target.Repository,
                "--verify-tag",
                "--title",
                $ReleaseTag,
                "--notes-file",
                $NotesPath
            ) `
            -FailureMessage "Failed to create GitHub Release $ReleaseTag."
    }
    catch {
        Write-Warning "Release publishing failed after creating local tag $ReleaseTag. Inspect local/remote tag state before retrying."
        throw
    }
}

if ($AllowDirty -and -not $PackageOnly) {
    throw "-AllowDirty is only permitted with -PackageOnly."
}
if ($SkipCodeMapCheck -and -not $PackageOnly) {
    throw "-SkipCodeMapCheck is only permitted with -PackageOnly."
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
    $target = $null
    $baseCommit = $null
    $automaticBaseline = -not $PackageOnly -and -not $BaseReleaseTag
    if (-not $PackageOnly -or $BaseReleaseTag) { $target = Resolve-PublicationTarget $Remote }
    if (-not $PackageOnly) { Assert-GitHubCliReady -HostName $target.HostName }
    if ($automaticBaseline) {
        $BaseReleaseTag = Get-LatestPublishedBaseline $target
        $baseCommit = Resolve-AutomaticUpgradeBaseline $target $BaseReleaseTag $commitId
    }
    elseif ($BaseReleaseTag) {
        $baseCommit = Resolve-UpgradeBaseline -Tag $BaseReleaseTag -CommitId $commitId
    }
    if (-not $PackageOnly) {
        Assert-ReleaseTargetsAvailable -Target $target -Version $releaseTag -BaseTag $BaseReleaseTag
        Assert-RemoteUpgradeBaseline $target $BaseReleaseTag $baseCommit
    }

    # One run directory on the repository's volume permits directory promotion
    # without cross-volume moves. .tmp is an existing ignored build boundary.
    $runRoot = [IO.Path]::GetFullPath((Join-Path $repoRoot ('.tmp/release-' + [guid]::NewGuid().ToString('N'))))
    Assert-NoReparsePath $runRoot
    if (Test-Path -LiteralPath $runRoot) { throw 'Release run directory already exists.' }
    $stageRoot = Join-Path $runRoot $PackageDirectoryName
    $preparedZip = Join-Path $runRoot "$PackageName.zip"
    $zipPath = $paths.ZipPath
    $repositoryUrl = if ($baseCommit) { "https://$($target.Repository)" } else { '' }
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

    if ($PackageOnly) {
        Write-Host "Package-only mode: no tag, push, or GitHub Release was created."
    }
    else {
        Assert-OwnedReleaseOutputs $paths | Out-Null
        $generatedPaths = @($PackageDirectoryName)
        if (Test-PathWithin $zipPath $repoRoot) { $generatedPaths += $zipPath.Substring($repoRoot.Length + 1).Replace('\', '/') }
        Assert-ReleaseSourceUnchanged -RepoRoot $repoRoot -CommitId $commitId -GeneratedPaths $generatedPaths
        if ($automaticBaseline -and (Get-LatestPublishedBaseline $target) -cne $BaseReleaseTag) {
            throw 'Latest published release changed during preparation; no release was published.'
        }
        Assert-RemoteUpgradeBaseline $target $BaseReleaseTag $baseCommit
        Publish-GitHubRelease -ReleaseTag $releaseTag -CommitId $commitId -ZipPath $zipPath -Target $target `
            -NotesPath (Join-Path $paths.StageRoot 'UPGRADE.md')
        Write-Host "Published GitHub Release: $releaseTag"
    }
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
