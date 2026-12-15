# Shared, publication-free preparation. Dot-sourced from create-release.ps1
# or a clean four-target rehearsal. The caller owns the run directory.
. (Join-Path $PSScriptRoot 'release-upgrade.ps1')

function Resolve-RepoRoot {
    $result = Invoke-NativeResult -CommandName 'git' -Arguments @('-C', (Join-Path $PSScriptRoot '..'), 'rev-parse', '--show-toplevel')
    if ($result.ExitCode -ne 0 -or $result.Lines.Count -ne 1 -or [string]::IsNullOrWhiteSpace($result.Output)) {
        throw "Unable to resolve repository root with git."
    }
    return [IO.Path]::GetFullPath($result.Output.Trim())
}

function Invoke-NativeResult {
    param([string]$CommandName, [string[]]$Arguments)

    Get-Command $CommandName -ErrorAction Stop | Out-Null
    # Native stderr is diagnostic output on both supported engines. Only the
    # exit status decides success. Convert PS5 stderr ErrorRecords to message
    # text before formatting so successful progress is not printed as an error.
    $ErrorActionPreference = 'Continue'
    $PSNativeCommandUseErrorActionPreference = $false
    $lines = [Collections.Generic.List[string]]::new()
    $diagnostics = [Collections.Generic.List[string]]::new()
    & $CommandName @Arguments 2>&1 | ForEach-Object {
        if ($_ -is [Management.Automation.ErrorRecord]) {
            $diagnostics.Add($_.ToString())
        } else {
            $lines.Add($_.ToString())
        }
    }
    $exitCode = $LASTEXITCODE
    return [pscustomobject]@{ Lines = $lines.ToArray(); Output = ($lines -join "`n")
        Diagnostic = ($diagnostics -join "`n"); ExitCode = $exitCode }
}

function Invoke-CheckedCommand {
    param(
        [string]$CommandName,
        [string[]]$Arguments,
        [string]$FailureMessage
    )

    $result = Invoke-NativeResult -CommandName $CommandName -Arguments $Arguments
    if ($result.ExitCode -ne 0) {
        throw "$FailureMessage`n$($result.Output)`n$($result.Diagnostic)"
    }
    if ($result.Output) { Write-Host $result.Output }
    if ($result.Diagnostic) { Write-Host $result.Diagnostic.TrimEnd() }
}

function Assert-CleanWorktree {
    param(
        [string]$RepoRoot,
        [switch]$AllowDirty,
        [string[]]$GeneratedPaths = @()
    )

    $result = Invoke-NativeResult -CommandName 'git' -Arguments @('-C', $RepoRoot, 'status', '--porcelain=v1', '-z', '--untracked-files=all')
    if ($result.ExitCode -ne 0) {
        throw "git status --porcelain failed for $RepoRoot.`n$($result.Output)`n$($result.Diagnostic)"
    }
    $status = @($result.Output.Split([char]0) | Where-Object { $_ -ne '' })
    # The initial gate excludes nothing. After promotion, only untracked paths
    # in this invocation's verified outputs can be exempted; never source edits.
    $status = @($status | Where-Object {
        $entry = $_
        $owned = $false
        if ($entry.StartsWith('?? ')) {
            foreach ($path in $GeneratedPaths) {
                $relative = $entry.Substring(3)
                if ($relative -ceq $path -or $relative.StartsWith($path + '/', [StringComparison]::Ordinal)) { $owned = $true }
            }
        }
        -not $owned
    })

    if ($status.Count -gt 0 -and -not $AllowDirty) {
        throw @"
Refusing to create a release from a dirty worktree.
Repository: $RepoRoot
Git status:
$($status -join "`n")
Commit or stash local changes before release, or rerun with -PackageOnly -AllowDirty for a local test package.
"@
    }

    return $status
}

function Assert-GoModulesTidy {
    Invoke-GoRunHost -Arguments @("mod", "tidy", "-diff")
}

function Assert-CodeMapsFresh {
    Invoke-GoRunHost -Arguments @("run", "./cmd/codemap", "check", "-all")
}

function Copy-TrackedPayload {
    param(
        [string]$RepoRoot,
        [string]$StageRoot,
        [string[]]$AllowlistPrefixes
    )

    $result = Invoke-NativeResult -CommandName 'git' -Arguments @('-C', $RepoRoot, 'ls-files', '-z', '--', 'data')
    if ($result.ExitCode -ne 0) { throw "git ls-files data failed.`n$($result.Output)`n$($result.Diagnostic)" }
    $tracked = @($result.Output.Split([char]0) | Where-Object { $_ -ne '' })

    foreach ($relativePath in $tracked) {
        $normalized = $relativePath -replace "\\", "/"
        $allowed = $false
        foreach ($prefix in $AllowlistPrefixes) {
            if ($normalized -eq $prefix -or $normalized.StartsWith($prefix + "/")) {
                $allowed = $true
                break
            }
        }
        if (-not $allowed) {
            continue
        }

        if ($normalized -eq "data/config/openai.yaml") {
            throw "Refusing to package secret-bearing data/config/openai.yaml."
        }

        $source = Join-Path $RepoRoot ($normalized -replace "/", [IO.Path]::DirectorySeparatorChar)
        Assert-NoReparsePath $source
        $destination = Join-Path $StageRoot ($normalized -replace "/", [IO.Path]::DirectorySeparatorChar)
        $destinationDir = Split-Path -Parent $destination
        New-Item -ItemType Directory -Path $destinationDir -Force | Out-Null
        Copy-Item -LiteralPath $source -Destination $destination -Force
    }
}

function Assert-ForbiddenPayloadAbsent {
    param([string]$StageRoot)

    $forbiddenPatterns = @(
        "data/config/openai.yaml",
        "data/archive",
        "data/grids",
        "data/ipinfo",
        "data/scp",
        "data/logs",
        "logs",
        "data/users",
        "data/reputation",
        "data/secrets"
    )

    foreach ($pattern in $forbiddenPatterns) {
        $path = Join-Path $StageRoot ($pattern -replace "/", [IO.Path]::DirectorySeparatorChar)
        if (Test-Path -LiteralPath $path) {
            throw "Forbidden release payload path found: $pattern"
        }
    }
}

function Copy-ReleaseDocument {
    param(
        [string]$RepoRoot,
        [string]$StageRoot,
        [string]$SourceRelativePath,
        [string]$DestinationRelativePath
    )

    $source = Join-Path $RepoRoot ($SourceRelativePath -replace "/", [IO.Path]::DirectorySeparatorChar)
    if (-not (Test-Path -LiteralPath $source)) {
        throw "Required release document is missing: $SourceRelativePath"
    }

    $destination = Join-Path $StageRoot ($DestinationRelativePath -replace "/", [IO.Path]::DirectorySeparatorChar)
    $destinationDir = Split-Path -Parent $destination
    if (-not [string]::IsNullOrWhiteSpace($destinationDir)) {
        New-Item -ItemType Directory -Path $destinationDir -Force | Out-Null
    }
    Copy-Item -LiteralPath $source -Destination $destination -Force
}

function Invoke-GoRunHost {
    param([string[]]$Arguments)

    $oldGOOS = $env:GOOS
    $oldGOARCH = $env:GOARCH
    $oldCGO = $env:CGO_ENABLED
    try {
        Remove-Item Env:GOOS -ErrorAction SilentlyContinue
        Remove-Item Env:GOARCH -ErrorAction SilentlyContinue
        # Executed helper tools use pure Go to avoid the observed Windows CGO
        # policy denial. Tidy and packaged binaries retain caller build settings.
        if ($Arguments[0] -eq 'run') { $env:CGO_ENABLED = '0' }
        Invoke-CheckedCommand -CommandName 'go' -Arguments $Arguments -FailureMessage "go $($Arguments -join ' ') failed."
    }
    finally {
        if ($null -eq $oldCGO) {
            Remove-Item Env:CGO_ENABLED -ErrorAction SilentlyContinue
        } else {
            $env:CGO_ENABLED = $oldCGO
        }
        if ($null -eq $oldGOOS) {
            Remove-Item Env:GOOS -ErrorAction SilentlyContinue
        }
        else {
            $env:GOOS = $oldGOOS
        }
        if ($null -eq $oldGOARCH) {
            Remove-Item Env:GOARCH -ErrorAction SilentlyContinue
        }
        else {
            $env:GOARCH = $oldGOARCH
        }
    }
}

function Render-ReleaseReadme {
    param(
        [string]$Platform,
        [string]$RepoRoot,
        [string]$StageRoot
    )

    $templatePath = Join-Path $RepoRoot "docs/release/README.md.template"
    $configDir = Join-Path $StageRoot "data/config"
    $outputPath = Join-Path $StageRoot "README.md"
    Invoke-GoRunHost -Arguments @(
        "run",
        "./cmd/release_readme",
        "-target", $Platform,
        "-template",
        $templatePath,
        "-config-dir",
        $configDir,
        "-out",
        $outputPath
    )
}

function Read-StagedPayloadText {
    param(
        [string]$StageRoot,
        [string]$RelativePath
    )

    $path = Join-Path $StageRoot ($RelativePath -replace "/", [IO.Path]::DirectorySeparatorChar)
    if (-not (Test-Path -LiteralPath $path)) {
        throw "Required release payload file is missing: $RelativePath"
    }
    return Get-Content -LiteralPath $path -Raw
}

function Assert-MatchingLinesAllowed {
    param(
        [string]$Text,
        [string]$LinePattern,
        [string]$AllowedPattern,
        [string]$Description
    )

    foreach ($line in ($Text -split "\r?\n")) {
        if ($line.TrimStart().StartsWith("#")) {
            continue
        }
        if ($line -match $LinePattern -and $line -notmatch $AllowedPattern) {
            throw "$Description contains a non-public release value."
        }
    }
}

function Assert-RequiredLinePresent {
    param(
        [string]$Text,
        [string]$AllowedPattern,
        [string]$Description
    )

    if ($Text -notmatch $AllowedPattern) {
        throw "$Description is missing the required public release value."
    }
}

function Assert-PublicReleaseConfig {
    param([string]$StageRoot)

    $app = Read-StagedPayloadText -StageRoot $StageRoot -RelativePath "data/config/app.yaml"
    $ingest = Read-StagedPayloadText -StageRoot $StageRoot -RelativePath "data/config/ingest.yaml"
    $peering = Read-StagedPayloadText -StageRoot $StageRoot -RelativePath "data/config/peering.yaml"
    $reputation = Read-StagedPayloadText -StageRoot $StageRoot -RelativePath "data/config/reputation.yaml"

    Assert-RequiredLinePresent -Text $app `
        -AllowedPattern '(?m)^\s*node_id:\s*"N0CALL-\d+"\s*(#.*)?$' `
        -Description "data/config/app.yaml server.node_id"

    Assert-MatchingLinesAllowed -Text $ingest `
        -LinePattern '^\s*callsign:\s*' `
        -AllowedPattern '^\s*callsign:\s*"N0CALL-\d+"\s*(#.*)?$' `
        -Description "data/config/ingest.yaml callsign"
    Assert-MatchingLinesAllowed -Text $ingest `
        -LinePattern '^\s*host:\s*' `
        -AllowedPattern '^\s*host:\s*"(telnet\.reversebeacon\.net|upstream\d+\.example\.invalid)"\s*(#.*)?$' `
        -Description "data/config/ingest.yaml host"

    Assert-RequiredLinePresent -Text $peering `
        -AllowedPattern '(?m)^\s*local_callsign:\s*"N0CALL-\d+"\s*(#.*)?$' `
        -Description "data/config/peering.yaml local_callsign"
    Assert-MatchingLinesAllowed -Text $peering `
        -LinePattern '^\s*enabled:\s*' `
        -AllowedPattern '^\s*enabled:\s*false\s*(#.*)?$' `
        -Description "data/config/peering.yaml enabled"
    Assert-MatchingLinesAllowed -Text $peering `
        -LinePattern '^\s*host:\s*' `
        -AllowedPattern '^\s*host:\s*"peer\d+\.example\.invalid"\s*(#.*)?$' `
        -Description "data/config/peering.yaml host"
    Assert-MatchingLinesAllowed -Text $peering `
        -LinePattern '^\s*password:\s*' `
        -AllowedPattern '^\s*password:\s*""\s*(#.*)?$' `
        -Description "data/config/peering.yaml password"
    Assert-MatchingLinesAllowed -Text $peering `
        -LinePattern '^\s*login_callsign:\s*' `
        -AllowedPattern '^\s*login_callsign:\s*"N0CALL-\d+"\s*(#.*)?$' `
        -Description "data/config/peering.yaml login_callsign"
    Assert-MatchingLinesAllowed -Text $peering `
        -LinePattern '^\s*remote_callsign:\s*' `
        -AllowedPattern '^\s*remote_callsign:\s*"N0PEER-\d+"\s*(#.*)?$' `
        -Description "data/config/peering.yaml remote_callsign"

    Assert-RequiredLinePresent -Text $reputation `
        -AllowedPattern '(?m)^\s*ipinfo_download_enabled:\s*auto\s*(#.*)?$' `
        -Description "data/config/reputation.yaml ipinfo_download_enabled"
    Assert-RequiredLinePresent -Text $reputation `
        -AllowedPattern '(?m)^\s*ipinfo_download_token:\s*"file:\.\./secrets/\.env"\s*(#.*)?$' `
        -Description "data/config/reputation.yaml ipinfo_download_token"
    Assert-RequiredLinePresent -Text $reputation `
        -AllowedPattern '(?m)^\s*ipinfo_api_enabled:\s*false\s*(#.*)?$' `
        -Description "data/config/reputation.yaml ipinfo_api_enabled"
    Assert-RequiredLinePresent -Text $reputation `
        -AllowedPattern '(?m)^\s*ipinfo_api_token:\s*""\s*(#.*)?$' `
        -Description "data/config/reputation.yaml ipinfo_api_token"
}

function New-ReleaseNotes {
    param(
        [string]$Version,
        [string]$ReleaseTag,
        [string]$Commit,
        [string]$BuildTime,
        [string]$BaseTag,
        [string]$BaseCommit,
        [string]$CommitId,
        [string]$RepositoryUrl,
        [string]$YamlSummary,
        [string[]]$AssetNames = @("$PackageName.zip"),
        [string]$DirectoryName = $PackageDirectoryName
    )

    $download = if ($AssetNames.Count -eq 1) { "Download $($AssetNames[0])." } else { "Download the archive for your operating system and processor." }
    $assets = ($AssetNames | ForEach-Object { "- Asset: $_" }) -join "`n"

    return @"
# GoCluster $Version

IMPORTANT DOWNLOAD NOTE

$download

Do not use GitHub's automatic "Source code (zip)" or "Source code (tar.gz)"
downloads unless you want the developer source tree.

- Product version: $Version
- Release tag: $ReleaseTag
- Commit: $Commit
- Built: $BuildTime
$assets

Extract the asset and open the $DirectoryName directory.

## Upgrade from $BaseTag to $ReleaseTag

- Baseline commit: $BaseCommit
- Candidate commit: $CommitId
- [Full source comparison]($RepositoryUrl/compare/$BaseCommit...$CommitId)

This report is generated automatically and has not been reviewed for all
operator-facing changes. The source comparison and YAML changes may not reveal
all required upgrade actions. Review relevant changes and back up the existing
installation before upgrading.

## Shipped YAML changes

$YamlSummary

See CONFIG-DIFF.md in the release archive for the YAML comparison and
data/config-bundle.json for the public YAML inventory and checksums.
"@
}

function Assert-NoReparsePath {
    param([string]$Path)

    $current = [IO.Path]::GetFullPath($Path)
    while ($current) {
        if (Test-Path -LiteralPath $current) {
            $item = Get-Item -LiteralPath $current -Force
            if (($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) { throw "Reparse-point path is unsafe: $current" }
        }
        $current = [IO.Path]::GetDirectoryName($current)
    }
}

function Get-StageInventory {
    param([string]$StageRoot)

    Assert-NoReparsePath $StageRoot
    $pending = [Collections.Generic.Stack[string]]::new()
    $pending.Push($StageRoot)
    $entries = [Collections.Generic.List[object]]::new()
    while ($pending.Count) {
        foreach ($item in (Get-ChildItem -LiteralPath $pending.Pop() -Force)) {
            if (($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) { throw "Reparse-point payload is unsafe: $($item.FullName)" }
            $relative = $item.FullName.Substring($StageRoot.Length + 1).Replace('\', '/')
            if ($relative -ieq '.gocluster-release-owner.json') { continue }
            $kind = if ($item.PSIsContainer) { 'directory' } else { 'file' }
            $hash = if ($item.PSIsContainer) { ''; $pending.Push($item.FullName) } else { (Get-FileHash -LiteralPath $item.FullName -Algorithm SHA256).Hash }
            $entries.Add([pscustomobject]@{ Path = $relative; Kind = $kind; Sha256 = $hash })
        }
    }
    return $entries.ToArray() | Sort-Object Path
}

function Assert-StageInventory {
    param([string]$StageRoot, [object[]]$Expected)

    $actual = @(Get-StageInventory $StageRoot)
    Assert-StageInventoryEntries $actual $Expected
}

function Assert-StageInventoryEntries {
    param([object[]]$Actual, [object[]]$Expected)

    if ($actual.Count -ne $Expected.Count) { throw 'Generated staging contents changed: entry count' }
    $byPath = [Collections.Generic.Dictionary[string,object]]::new([StringComparer]::Ordinal)
    foreach ($entry in $Expected) {
        if ($entry.Path -isnot [string] -or $byPath.ContainsKey($entry.Path)) { throw 'Invalid generated ownership inventory.' }
        $byPath[$entry.Path] = $entry
    }
    foreach ($entry in $actual) {
        $expectedEntry = $byPath[$entry.Path]
        if ($null -eq $expectedEntry -or $entry.Kind -cne $expectedEntry.Kind -or $entry.Sha256 -cne $expectedEntry.Sha256) {
            throw "Generated staging contents changed: $($entry.Path)"
        }
    }
}

function Get-HeadCommit {
    $result = Invoke-NativeResult -CommandName 'git' -Arguments @('rev-parse', '--verify', 'HEAD^{commit}')
    if ($result.ExitCode -ne 0 -or $result.Output.Trim() -notmatch '^(?:[0-9a-f]{40}|[0-9a-f]{64})$') { throw 'Unable to capture a valid HEAD commit.' }
    return $result.Output.Trim()
}

function Assert-ReleaseSourceUnchanged {
    param([string]$RepoRoot, [string]$CommitId, [string[]]$GeneratedPaths = @(), [switch]$AllowDirty)

    if ((Get-HeadCommit) -cne $CommitId) { throw 'HEAD changed during release preparation. No release refs will be created.' }
    Assert-CleanWorktree -RepoRoot $RepoRoot -GeneratedPaths $GeneratedPaths -AllowDirty:$AllowDirty | Out-Null
}

function New-ReleaseIdentity {
    param([string]$CommitId, [datetime]$BuildUtc = (Get-Date).ToUniversalTime())

    $shortCommit = Invoke-NativeResult -CommandName 'git' -Arguments @('rev-parse', '--short=12', $commitId)
    if ($shortCommit.ExitCode -ne 0 -or $shortCommit.Output.Trim() -notmatch '^[0-9a-f]{12,64}$') { throw 'Unable to abbreviate captured commit.' }
    $commit = $shortCommit.Output.Trim()
    $version = $buildUtc.ToString("yyMMdd", [Globalization.CultureInfo]::InvariantCulture)
    $releaseTag = "${version}r$($commitId.Substring($commitId.Length - 4))"
    $buildTime = $buildUtc.ToString("yyyy-MM-ddTHH:mm:ssZ", [Globalization.CultureInfo]::InvariantCulture)
    $ldflags = "-X main.Version=$version -X main.ReleaseTag=$releaseTag -X main.Commit=$commit -X main.BuildTime=$buildTime"
    return [pscustomobject]@{
        CommitId = $commitId; Commit = $commit; BuildTime = $buildTime
        Version = $version; ReleaseTag = $releaseTag; Ldflags = $ldflags
    }
}

function Assert-DistributionInputs {
    param([string]$StageRoot, [string]$AssetManifest)

    # Authorize only committed files and their parent directories. Check this
    # before adding generated reports, so they cannot mask an unexpected input.
    $files = [Collections.Generic.Dictionary[string,string]]::new([StringComparer]::Ordinal)
    $dirs = [Collections.Generic.HashSet[string]]::new([StringComparer]::Ordinal)
    foreach ($asset in (Get-Content -Raw -LiteralPath $AssetManifest | ConvertFrom-Json)) {
        $files.Add($asset.path, $asset.sha256)
        $path = $asset.path
        while ($path.Contains('/')) {
            $path = $path.Substring(0, $path.LastIndexOf('/'))
            $null = $dirs.Add($path)
        }
    }
    if (-not $files.Count) { throw 'Empty release asset manifest.' }
    foreach ($entry in (Get-StageInventory $StageRoot)) {
        if ($entry.Kind -eq 'directory') {
            if ($dirs.Contains($entry.Path)) { continue }
        } elseif ($files.ContainsKey($entry.Path)) {
            if ($entry.Sha256 -ine $files[$entry.Path]) { throw "Asset changed: $($entry.Path)" }
            $null = $files.Remove($entry.Path)
            continue
        }
        throw "Unexpected restricted release asset: $($entry.Path)"
    }
    if ($files.Count) { throw 'Missing expected release assets.' }
}

function Assert-GeneratedFile {
    param([string]$StageRoot, [string]$Name)

    $path = Join-Path $StageRoot $Name
    Assert-NoReparsePath $path
    $file = Get-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
    if (-not $file -or $file.PSIsContainer -or $file.Length -eq 0) {
        throw "Missing or empty generated release file: $Name"
    }
}

function New-CommonPayload {
    param([string]$RepoRoot, [string]$RunRoot, [string]$StageRoot, [object]$Identity,
        [bool]$DirtyPreview, [string]$BaseReleaseTag, [string]$BaseCommit,
        [string]$RepositoryUrl, [string[]]$AssetNames, [string]$DirectoryName)

    New-Item -ItemType Directory -Path $StageRoot -ErrorAction Stop | Out-Null
    Copy-TrackedPayload -RepoRoot $repoRoot -StageRoot $stageRoot -AllowlistPrefixes @(
        "data/config",
        "data/cty",
        "data/h3"
    )
    # Check the working config before canonicalizing committed inputs, including
    # package-only previews, so a private config never silently becomes public.
    Assert-PublicReleaseConfig -StageRoot $stageRoot
    $assetManifest = $stageRoot + '.assets.json'
    $arguments = @('run', './cmd/release_assets', '-repo', $repoRoot, '-commit', $Identity.CommitId, '-stage', $stageRoot, '-manifest', $assetManifest)
    if (-not $DirtyPreview) { $arguments += '-distribution' }
    Invoke-GoRunHost $arguments
    if ($DirtyPreview) {
        Copy-ReleaseDocument -RepoRoot $repoRoot -StageRoot $stageRoot `
            -SourceRelativePath "docs/OPERATOR_GUIDE.md" `
            -DestinationRelativePath "docs/OPERATOR_GUIDE.md"
        Copy-ReleaseDocument -RepoRoot $repoRoot -StageRoot $stageRoot `
            -SourceRelativePath "docs/clublog.md" `
            -DestinationRelativePath "docs/clublog.md"
        Copy-ReleaseDocument -RepoRoot $repoRoot -StageRoot $stageRoot `
            -SourceRelativePath "third_party/go-sqlite3/LICENSE" `
            -DestinationRelativePath "licenses/go-sqlite3-LICENSE.txt"
        Copy-ReleaseDocument -RepoRoot $repoRoot -StageRoot $stageRoot `
            -SourceRelativePath "third_party/go-sqlite3/engine/LICENSE" `
            -DestinationRelativePath "licenses/go-sqlite3-engine-LICENSE.txt"
        Copy-ReleaseDocument -RepoRoot $repoRoot -StageRoot $stageRoot `
            -SourceRelativePath "third_party/go-sqlite3/provenance/GO-LICENSE.txt" `
            -DestinationRelativePath "licenses/go-LICENSE.txt"
    }
    Assert-PublicReleaseConfig -StageRoot $StageRoot
    Assert-ForbiddenPayloadAbsent -StageRoot $StageRoot
    if (-not $DirtyPreview) { Assert-DistributionInputs $StageRoot $assetManifest }
    $yaml = Get-StagedReleaseYaml $StageRoot
    Write-ReleaseConfigBundle $StageRoot $yaml $Identity.ReleaseTag $Identity.CommitId $DirtyPreview
    if ($BaseCommit) {
        Add-Type -AssemblyName System.IO.Compression.FileSystem
        $summary = Write-ReleaseYamlDiff $StageRoot $RunRoot $yaml $BaseCommit $Identity.CommitId
        $notes = New-ReleaseNotes -Version $Identity.Version -ReleaseTag $Identity.ReleaseTag -Commit $Identity.Commit -BuildTime $Identity.BuildTime `
            -BaseTag $BaseReleaseTag -BaseCommit $BaseCommit -CommitId $Identity.CommitId -RepositoryUrl $RepositoryUrl `
            -YamlSummary $summary -AssetNames $AssetNames -DirectoryName $DirectoryName
        [IO.File]::WriteAllText((Join-Path $StageRoot 'UPGRADE.md'), $notes + [Environment]::NewLine)
        Assert-GeneratedFile $StageRoot 'CONFIG-DIFF.md'
        Assert-GeneratedFile $StageRoot 'UPGRADE.md'
    }
    Assert-GeneratedFile $StageRoot 'data/config-bundle.json'
    return $assetManifest
}

function Test-PathWithin {
    param([string]$Path, [string]$Root)

    return $Path.Equals($Root, [StringComparison]::OrdinalIgnoreCase) -or
        $Path.StartsWith($Root.TrimEnd('\', '/') + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)
}

function Remove-RunDirectory {
    param([string]$Path, [string]$RunRoot)

    $absolute = [IO.Path]::GetFullPath($Path)
    if (-not (Test-PathWithin $absolute $RunRoot)) { throw "Cleanup escaped owned run directory: $absolute" }
    if (Test-Path -LiteralPath $absolute) {
        Assert-NoReparsePath $absolute
        Get-StageInventory $absolute | Out-Null
        Remove-Item -LiteralPath $absolute -Recurse -Force
    }
}

# Never derive target hashes from an archive supplied by the caller. Capture
# the compiler's output before writing the public binary manifest.
function New-TargetArchive {
    param([string]$RepoRoot, [string]$StageRoot, [string]$DirectoryName, [object]$Identity,
        [ValidateSet('windows-amd64','windows-arm64','linux-amd64','linux-arm64')][string]$Platform,
        [string]$Archive, [switch]$Local)

    $before = @(Get-StageInventory $StageRoot)
    Render-ReleaseReadme -RepoRoot $RepoRoot -StageRoot $StageRoot -Platform $Platform
    Assert-GeneratedFile $StageRoot "README.md"
    $system, $arch = $Platform.Split('-')
    $file = if ($system -eq 'windows') { 'gocluster.exe' } else { 'gocluster' }
    $exe = Join-Path $StageRoot $file
    $saved = @{}
    foreach ($key in 'GOOS','GOARCH','CGO_ENABLED','GOFLAGS','GOAMD64','GOARM64') {
        $saved[$key] = [Environment]::GetEnvironmentVariable($key)
    }
    try {
        $env:GOOS = $system
        $env:GOARCH = $arch
        $build = @('build','-trimpath','-ldflags',$Identity.Ldflags,'-o',$exe)
        if (-not $Local) {
            $env:CGO_ENABLED = '0'
            $env:GOFLAGS = '-mod=readonly'
            $env:GOAMD64 = 'v1'
            $env:GOARM64 = 'v8.0'
            $build += @('-buildvcs=true','-pgo=off')
        }
        Invoke-CheckedCommand -CommandName go -Arguments ($build + '.') -FailureMessage 'go build failed.'
    } finally {
        foreach ($key in $saved.Keys) {
            if ($null -eq $saved[$key]) { Remove-Item -LiteralPath "Env:$key" -ErrorAction SilentlyContinue }
            else { [Environment]::SetEnvironmentVariable($key, $saved[$key], 'Process') }
        }
    }

    $hash = (Get-FileHash -LiteralPath $exe -Algorithm SHA256).Hash
    $manifest = @([ordered]@{ file = $file; sha256 = $hash })
    [IO.File]::WriteAllText((Join-Path $StageRoot 'binaries.json'), (ConvertTo-Json -InputObject $manifest))
    $inventory = @(Get-StageInventory $StageRoot)
    $common = @($inventory | Where-Object { $_.Path -cnotin @($file,'README.md','binaries.json') })
    Assert-StageInventoryEntries $common $before
    $list = $StageRoot + '.inventory.json'
    [IO.File]::WriteAllText($list, (ConvertTo-Json -InputObject $inventory))
    $arguments = @('run','./cmd/release_package','-stage',$StageRoot,'-out',$Archive,
        '-root',$DirectoryName,'-target',$Platform,'-inventory',$list,
        '-commit',$Identity.CommitId,'-binary-sha256',$hash)
    if ($Local) { $arguments += '-local' }
    Invoke-GoRunHost $arguments
    Assert-StageInventory $StageRoot $inventory
}

# A returned set is the only acceptance point. Partial builds stay in a
# unique private workspace and never replace a previous successful set.
function New-ReleasePackageSet {
    param([string]$BaseReleaseTag, [datetime]$BuildUtc = [datetime]::UtcNow)

    $ErrorActionPreference = 'Stop'
    $repo = Resolve-RepoRoot
    Push-Location $repo
    try {
        Assert-CleanWorktree $repo | Out-Null
        Assert-GoModulesTidy
        Assert-CodeMapsFresh
        $identity = New-ReleaseIdentity (Get-HeadCommit) $BuildUtc
        $base = if ($BaseReleaseTag) { Resolve-UpgradeBaseline $BaseReleaseTag $identity.CommitId }
        $root = Join-Path $repo ('.tmp/packages-' + [guid]::NewGuid().ToString('N'))
        Assert-NoReparsePath $root
        New-Item -ItemType Directory -Path $root | Out-Null
        try {
            $assets = [ordered]@{
                'windows-amd64' = 'gocluster-windows-amd64.zip'
                'windows-arm64' = 'gocluster-windows-arm64.zip'
                'linux-amd64'   = 'gocluster-linux-amd64.tar.gz'
                'linux-arm64'   = 'gocluster-linux-arm64.tar.gz'
            }
            $common = Join-Path $root 'common'
            $null = New-CommonPayload $repo $root $common $identity $false $BaseReleaseTag $base `
                'https://github.com/N2WQ/GoCluster' @($assets.Values) 'ready_to_run'
            $inventory = @(Get-StageInventory $common)
            $digests = [ordered]@{}
            foreach ($platform in $assets.Keys) {
                $stage = Join-Path $root $platform
                $archive = Join-Path $root $assets[$platform]
                Copy-Item -LiteralPath $common -Destination $stage -Recurse
                Assert-StageInventory $stage $inventory
                New-TargetArchive $repo $stage 'ready_to_run' $identity $platform $archive
                $digests[$platform] = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash
            }
            Assert-StageInventory $common $inventory
            foreach ($platform in $assets.Keys) {
                $archive = Join-Path $root $assets[$platform]
                if ((Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash -cne $digests[$platform]) {
                    throw "Completed archive changed: $platform"
                }
            }
            Assert-ReleaseSourceUnchanged $repo $identity.CommitId
            return [pscustomobject]@{ Root=$root; Identity=$identity; BaseCommit=$base; SHA256=$digests }
        } catch {
            Remove-RunDirectory $root $root
            throw
        }
    } finally { Pop-Location }
}
