<#
.SYNOPSIS
    Exercise release safety against isolated Git repositories and native failures.
.DESCRIPTION
    Runs the actual release script and extracted production helpers. Git reads
    use disposable real repositories. Go substitutes obtain their exit status
    from a real native child. Any publication attempt fails the test.
    A separate trivial Go module checks the actual module/LF contract.
.NOTES
    Run with PowerShell 7 and Windows PowerShell 5.1. Requires Git and Go.
    Creates local commits only in temporary repositories and deletes its own
    temporary fixtures. Does not build or publish the live repository.
#>
[CmdletBinding()]
param()

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$script:RealGit = (Get-Command git.exe -ErrorAction Stop).Source
$script:RealGo = (Get-Command go.exe -ErrorAction Stop).Source
Import-Module Microsoft.PowerShell.Archive -Scope Global
$script:Source = Join-Path $PSScriptRoot 'create-release.ps1'
$script:FixtureRoot = Join-Path ([IO.Path]::GetTempPath()) ('gocluster-release-safety-' + [guid]::NewGuid().ToString('N'))
$script:FixtureCredentials = [ordered]@{
    IPINFO_DOWNLOAD_TOKEN = 'ipinfo-release-fixture-81'
    CLUBLOG_TOKEN = 'cl_release-fixture-54'
    OPENAI_API_KEY = 'sk-openai-release-fixture-29'
}
$script:Passed = 0
$script:Skipped = 0
$script:OriginalLocation = Get-Location
$script:OriginalGOOS = $env:GOOS
$script:OriginalGOARCH = $env:GOARCH
$script:OriginalCGO = $env:CGO_ENABLED
$script:OriginalGHRepo = $env:GH_REPO
$script:OriginalGHHost = $env:GH_HOST
New-Item -ItemType Directory -Path $script:FixtureRoot | Out-Null

function Assert-Fixture([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}
function Write-FixtureFile([string]$Path, [string]$Text) {
    New-Item -ItemType Directory -Path (Split-Path -Parent $Path) -Force | Out-Null
    [IO.File]::WriteAllText($Path, $Text, [Text.UTF8Encoding]::new($false))
}
function Invoke-FixtureGit([string]$Repo, [string[]]$Arguments) {
    $ErrorActionPreference = 'Continue'
    $text = @(& $script:RealGit -C $Repo @Arguments 2>&1)
    if ($LASTEXITCODE -ne 0) { throw "Fixture Git failed: $($text -join ' ')" }
    return ($text -join "`n")
}
function New-ReleaseFixture {
    $repo = Join-Path $script:FixtureRoot ([guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path (Join-Path $repo 'scripts') -Force | Out-Null
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'release-package.ps1') -Destination (Join-Path $repo 'scripts/release-package.ps1')
    New-Item -ItemType Directory -Path (Join-Path $repo 'scripts/qualification') -Force | Out-Null
    foreach ($file in @('release_notes.py','release_coverage.py','qualification/documents.py','qualification/receipt.py')) {
        Copy-Item -LiteralPath (Join-Path $PSScriptRoot $file) -Destination (Join-Path $repo "scripts/$file")
    }
    Copy-Item -LiteralPath $script:Source -Destination (Join-Path $repo 'scripts/create-release.ps1')
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'release-upgrade.ps1') -Destination (Join-Path $repo 'scripts/release-upgrade.ps1')
    Write-FixtureFile (Join-Path $repo 'scripts/test-release-smoke.ps1') @'
param($ZipPath, $PackageDirectoryName)
if (-not (Test-Path -LiteralPath $ZipPath -PathType Leaf)) { throw 'Smoke did not receive a prepared ZIP.' }
$global:ReleaseSafetyFixture.Calls.Add([pscustomobject]@{ Operation = 'smoke' })
if ($global:ReleaseSafetyFixture.Fault -eq 'smoke') { throw 'Injected smoke failure.' }
'@
    Write-FixtureFile (Join-Path $repo '.gitignore') ".tmp/`nready_to_run/`ngocluster-windows-amd64.zip`ndata/config.local/`n"
    Write-FixtureFile (Join-Path $repo 'main.go') "package main`nfunc main() {}`n"
    Write-FixtureFile (Join-Path $repo 'go.mod') "module example.test/releasefixture`n`ngo 1.26`n"
    Write-FixtureFile (Join-Path $repo 'data/config/app.yaml') 'node_id: "N0CALL-1"'
    Write-FixtureFile (Join-Path $repo 'data/config/legacy.yml') 'example: false'
    Write-FixtureFile (Join-Path $repo 'data/config/ingest.yaml') "callsign: `"N0CALL-2`"`nhost: `"telnet.reversebeacon.net`"`n"
    Write-FixtureFile (Join-Path $repo 'data/config/peering.yaml') "local_callsign: `"N0CALL-3`"`nenabled: false`nhost: `"peer1.example.invalid`"`npassword: `"`"`nlogin_callsign: `"N0CALL-4`"`nremote_callsign: `"N0PEER-1`"`n"
    Write-FixtureFile (Join-Path $repo 'data/config/reputation.yaml') "ipinfo_download_enabled: auto`nipinfo_download_token: `"file:../secrets/.env`"`nipinfo_api_enabled: false`nipinfo_api_token: `"`"`n"
    $assignments = foreach ($key in $script:FixtureCredentials.Keys) {
        "$key=$($script:FixtureCredentials[$key])"
    }
    Write-FixtureFile (Join-Path $repo 'data/secrets/.env') ($assignments -join [Environment]::NewLine)
    foreach ($relative in @('docs/release/README.md.template', 'docs/OPERATOR_GUIDE.md', 'docs/clublog.md')) {
        Write-FixtureFile (Join-Path $repo $relative) ([IO.File]::ReadAllText((Join-Path $PSScriptRoot "../$relative")))
    }
    foreach ($relative in @('third_party/go-sqlite3/LICENSE', 'third_party/go-sqlite3/engine/LICENSE', 'third_party/go-sqlite3/provenance/GO-LICENSE.txt')) {
        Write-FixtureFile (Join-Path $repo $relative) "public fixture: $relative`n"
    }
    Invoke-FixtureGit $repo @('init', '-q') | Out-Null
    Invoke-FixtureGit $repo @('config', 'user.name', 'Release safety fixture') | Out-Null
    Invoke-FixtureGit $repo @('config', 'user.email', 'release-fixture@example.invalid') | Out-Null
    Invoke-FixtureGit $repo @('config', 'core.hooksPath', (Join-Path $repo '.git/disabled-fixture-hooks')) | Out-Null
    Invoke-FixtureGit $repo @('config', 'commit.gpgsign', 'false') | Out-Null
    Invoke-FixtureGit $repo @('config', 'core.autocrlf', 'false') | Out-Null
    Invoke-FixtureGit $repo @('add', '.') | Out-Null
    Invoke-FixtureGit $repo @('commit', '-q', '-m', 'isolated fixture') | Out-Null
    Invoke-FixtureGit $repo @('tag', '261016r429e') | Out-Null
    Write-FixtureFile (Join-Path $repo 'docs/release/from-261016r429e.md') "## Required actions`n`nFixture upgrade. [Operator guide](docs/OPERATOR_GUIDE.md)`n"
    Invoke-FixtureGit $repo @('add', '.') | Out-Null
    Invoke-FixtureGit $repo @('commit', '-q', '-m', 'review fixture notes') | Out-Null
    Invoke-FixtureGit $repo @('remote', 'add', 'origin', 'https://github.com/fixture/target.git') | Out-Null
    return $repo
}
function Reset-ReleaseNative([string]$Repo, [string]$Fault = '') {
    $global:ReleaseSafetyFixture = [pscustomobject]@{
        Repo = $Repo; RealGit = $script:RealGit; Fault = $Fault; FaultCode = 19
        Calls = [Collections.Generic.List[object]]::new(); SuccessStderr = $false
        Drift = ''; BuildSerial = [guid]::NewGuid().ToString('N')
        ForbiddenOperation = ''
    }
}
function New-LegacyReleaseOutputs([string]$Repo, [string]$Shape) {
    $stage = Join-Path $Repo 'ready_to_run'
    $zip = Join-Path $Repo 'gocluster-windows-amd64.zip'
    if ($Shape -in @('pair', 'stage-only')) {
        Write-FixtureFile (Join-Path $stage 'operator-state/private.txt') 'legacy private operator bytes'
        New-Item -ItemType Directory -Path (Join-Path $stage 'empty-runtime-directory') | Out-Null
    }
    if ($Shape -in @('pair', 'zip-only')) {
        $seed = Join-Path $Repo '.tmp/legacy-archive-input.txt'
        Write-FixtureFile $seed 'legacy archive private bytes'
        Microsoft.PowerShell.Archive\Compress-Archive -LiteralPath $seed -DestinationPath $zip
        Remove-Item -LiteralPath $seed
    }
    return [pscustomobject]@{
        StageRoot = $stage; ZipPath = $zip
        StageBytes = if (Test-Path -LiteralPath $stage) { Get-FixtureBytes $stage } else { $null }
        ZipHash = if (Test-Path -LiteralPath $zip) { (Get-FileHash -LiteralPath $zip -Algorithm SHA256).Hash } else { '' }
    }
}
function Invoke-ReleaseNativeStatus([string]$Operation, [string[]]$Arguments, [int]$Code = 0, [string]$Output = '') {
    $state = $global:ReleaseSafetyFixture
    $state.Calls.Add([pscustomobject]@{ Operation = $Operation; Arguments = @($Arguments); GOOS = $env:GOOS; GOARCH = $env:GOARCH; CGO = $env:CGO_ENABLED })
    if ($state.Fault -ceq $Operation) { $Code = $state.FaultCode; $Output = '' }
    if ($Output) { Write-Output $Output }
    if ($state.SuccessStderr -and $Operation.StartsWith('go-') -and $Code -eq 0) {
        & $env:ComSpec /d /c "echo successful native diagnostic 1>&2 & exit /b $Code"
    } else { & $env:ComSpec /d /c "exit /b $Code" }
}
function global:git {
    $nativeArgs = @($args | ForEach-Object { [string]$_ })
    $state = $global:ReleaseSafetyFixture
    $operationArgs = $nativeArgs
    if ($operationArgs.Count -ge 2 -and $operationArgs[0] -eq '-C') { $operationArgs = @($operationArgs | Select-Object -Skip 2) }
    $op = switch ($operationArgs[0]) {
        'status' { 'git-status' }
        'ls-files' { 'git-files' }
        'remote' { 'git-target' }
        'merge-base' { 'git-ancestor' }
        'archive' { 'git-archive' }
        'rev-parse' {
            if ($operationArgs -contains '--show-toplevel') { 'git-root' }
            elseif ($operationArgs -contains '--short=12') { 'git-abbrev' }
            elseif ($operationArgs[-1] -like 'refs/tags/*') { 'git-baseline-local' }
            else { 'git-head' }
        }
        default {
            $state.ForbiddenOperation = "git $($operationArgs[0])"
            throw "Unplanned Git operation: $($nativeArgs -join ' ')"
        }
    }
    if ($op -eq 'git-target' -and ($operationArgs.Count -ne 5 -or ($operationArgs[1..3] -join ' ') -cne 'get-url --push --all')) {
        $state.ForbiddenOperation = 'git remote mutation'
        throw 'Unexpected Git remote operation.'
    }
    if ($state.Fault -ceq $op) { Invoke-ReleaseNativeStatus $op $nativeArgs; return }
    $state.Calls.Add([pscustomobject]@{ Operation = $op; Arguments = $nativeArgs; GOOS = $env:GOOS; GOARCH = $env:GOARCH; CGO = $env:CGO_ENABLED })
    & $state.RealGit @nativeArgs
}
function global:dyff {
    $nativeArgs = @($args | ForEach-Object { [string]$_ })
    if ($nativeArgs[0] -eq 'version') {
        Invoke-ReleaseNativeStatus 'dyff-version' $nativeArgs 0 'dyff.exe version 1.12.0'
    } else {
        Invoke-ReleaseNativeStatus 'dyff-between' $nativeArgs 1 'fixture structural change'
    }
}
function global:go {
    $nativeArgs = @($args | ForEach-Object { [string]$_ })
    $state = $global:ReleaseSafetyFixture
    $op = if ($nativeArgs[0] -eq 'mod') { 'go-tidy' }
        elseif ($nativeArgs -contains './cmd/codemap') { 'go-map' }
        elseif ($nativeArgs -contains './cmd/release_readme') { 'go-readme' }
        elseif ($nativeArgs -contains './cmd/release_assets') { 'go-assets' }
        elseif ($nativeArgs -contains './cmd/release_package') { 'go-package' }
        elseif ($nativeArgs[0] -eq 'build') { 'go-build-main' }
        else { throw "Unplanned Go operation: $($nativeArgs -join ' ')" }
    if ($state.Fault -cne $op) {
        if ($op -eq 'go-readme') {
            $template = $nativeArgs[[Array]::IndexOf($nativeArgs, '-template') + 1]
            $out = $nativeArgs[[Array]::IndexOf($nativeArgs, '-out') + 1]
            $readme = [IO.File]::ReadAllText($template).Replace('{{ .TelnetPort }}', '7300')
            if ($state.Fault -ne 'missing-readme') { [IO.File]::WriteAllText($out, $readme) }
        } elseif ($op -eq 'go-package') {
            $stage = $nativeArgs[[Array]::IndexOf($nativeArgs, '-stage') + 1]
            $archive = $nativeArgs[[Array]::IndexOf($nativeArgs, '-out') + 1]
            Compress-Archive -LiteralPath $stage -DestinationPath $archive
        } elseif ($op -eq 'go-assets') {
            $stage = $nativeArgs[[Array]::IndexOf($nativeArgs, '-stage') + 1]
            $manifest = $nativeArgs[[Array]::IndexOf($nativeArgs, '-manifest') + 1]
            if ($nativeArgs -contains '-distribution') {
                foreach ($doc in 'OPERATOR_GUIDE.md','clublog.md') {
                    Write-FixtureFile (Join-Path $stage "docs/$doc") ([IO.File]::ReadAllText((Join-Path $state.Repo "docs/$doc")))
                }
            }
            $items = foreach ($path in @('data/rbn/priors/table.txt', 'data/fcc/allowlist.txt')) {
                $file = Join-Path $stage $path
                Write-FixtureFile $file 'fixture release bytes'
                @{ path = $path; sha256 = (Get-FileHash -LiteralPath $file).Hash }
            }
            if ($nativeArgs -contains '-distribution') {
                $items = foreach ($file in (Get-ChildItem -LiteralPath $stage -Recurse -File -Force)) {
                    @{ path = $file.FullName.Substring($stage.Length + 1).Replace('\','/'); sha256 = (Get-FileHash -LiteralPath $file.FullName).Hash }
                }
            }
            [IO.File]::WriteAllText($manifest, (ConvertTo-Json -InputObject @($items)))
            if ($state.Fault -eq 'extra-fcc') { Write-FixtureFile (Join-Path $stage 'data/fcc/private.db') 'private fixture' }
            if ($state.Fault -eq 'extra-rbn') { Write-FixtureFile (Join-Path $stage 'data/rbn/backup/table.txt') 'private fixture' }
        } elseif ($op.StartsWith('go-build-')) {
            $out = [Array]::IndexOf($nativeArgs, '-o')
            [IO.File]::WriteAllText($nativeArgs[$out + 1], "$op-$($state.BuildSerial)")
            if ($op -eq 'go-build-main') {
                if ($state.Fault -eq 'marker') {
                    New-Item -ItemType Directory -Path (Join-Path (Split-Path -Parent $nativeArgs[$out + 1]) '.gocluster-release-owner.json') | Out-Null
                }
                switch ($state.Drift) {
                    'tracked' { [IO.File]::AppendAllText((Join-Path $state.Repo 'main.go'), "`n// unrelated drift") }
                    'untracked' { [IO.File]::WriteAllText((Join-Path $state.Repo 'unrelated.txt'), 'unrelated drift') }
                    'head' {
                        & $state.RealGit -C $state.Repo commit --allow-empty -q -m 'fixture HEAD drift'
                        if ($LASTEXITCODE -ne 0) { throw 'Unable to stimulate HEAD drift.' }
                    }
                }
            }
        }
    }
    Invoke-ReleaseNativeStatus $op $nativeArgs
}
function global:gh {
    $global:ReleaseSafetyFixture.ForbiddenOperation = 'gh'
    throw 'Local packages must never use GitHub CLI.'
}
function global:Compress-Archive {
    param([string]$LiteralPath, [string]$DestinationPath)
    $state = $global:ReleaseSafetyFixture
    $state.Calls.Add([pscustomobject]@{ Operation = 'archive'; Arguments = @($LiteralPath, $DestinationPath); GOOS = $env:GOOS; GOARCH = $env:GOARCH; CGO = $env:CGO_ENABLED })
    if ($state.Fault -eq 'archive') { throw 'Injected archive preparation failed.' }
    Microsoft.PowerShell.Archive\Compress-Archive -LiteralPath $LiteralPath -DestinationPath $DestinationPath
    if ($state.Fault -in @('zip-missing', 'zip-altered', 'zip-pointer')) {
        Add-Type -AssemblyName System.IO.Compression.FileSystem
        $z = [IO.Compression.ZipFile]::Open($DestinationPath, [IO.Compression.ZipArchiveMode]::Update)
        try {
            $entry = @($z.Entries | Where-Object { $_.FullName.Replace('\','/').EndsWith('/data/rbn/priors/table.txt') })[0]
            $name = $entry.FullName
            $entry.Delete()
            if ($state.Fault -ne 'zip-missing') {
                $writer = [IO.StreamWriter]::new($z.CreateEntry($name).Open())
                try {
                    if ($state.Fault -eq 'zip-pointer') { $writer.WriteLine('version https://git-lfs.github.com/spec/v1') }
                    else { $writer.WriteLine('altered fixture') }
                } finally { $writer.Dispose() }
            }
        } finally { $z.Dispose() }
    }
}
function Invoke-ActualRelease([string]$Repo, [hashtable]$Parameters, [string]$ExpectedFailure = '') {
    $Parameters = $Parameters.Clone()
    $beforeLocation = (Get-Location).Path
    $beforeOS = $env:GOOS; $beforeArch = $env:GOARCH; $beforeCGO = $env:CGO_ENABLED
    $beforeOSExists = Test-Path Env:GOOS; $beforeArchExists = Test-Path Env:GOARCH
    $beforeCGOExists = Test-Path Env:CGO_ENABLED
    $errorSeen = $null
    try { & (Join-Path $Repo 'scripts/create-release.ps1') @Parameters 6>$null | Out-Null }
    catch { $errorSeen = $_ }
    Assert-Fixture (-not $global:ReleaseSafetyFixture.ForbiddenOperation) "Unexpected native call: $($global:ReleaseSafetyFixture.ForbiddenOperation)"
    Assert-Fixture ((Get-Location).Path -ceq $beforeLocation) 'Caller location was not restored.'
    Assert-Fixture ((Test-Path Env:GOOS) -eq $beforeOSExists -and (Test-Path Env:GOARCH) -eq $beforeArchExists) 'Caller environment existence was not restored.'
    Assert-Fixture ($env:GOOS -ceq $beforeOS -and $env:GOARCH -ceq $beforeArch) 'Caller environment values were not restored.'
    Assert-Fixture ((Test-Path Env:CGO_ENABLED) -eq $beforeCGOExists -and $env:CGO_ENABLED -ceq $beforeCGO) 'Caller CGO setting was not restored.'
    if ($ExpectedFailure) {
        Assert-Fixture ($null -ne $errorSeen) "Expected refusal: $ExpectedFailure"
        Assert-Fixture ($errorSeen.Exception.Message -match $ExpectedFailure) "Wrong refusal; expected $ExpectedFailure; got $($errorSeen.Exception.Message)"
    } elseif ($null -ne $errorSeen) { throw $errorSeen }
}
function Import-ReleaseHelpers {
    $tokens = $null; $errors = $null
    foreach ($file in @($script:Source,(Join-Path $PSScriptRoot 'release-package.ps1'))) {
    $ast = [Management.Automation.Language.Parser]::ParseFile($file, [ref]$tokens, [ref]$errors)
    if ($errors.Count) { throw ($errors | Out-String) }
    foreach ($definition in $ast.FindAll({ param($node) $node -is [Management.Automation.Language.FunctionDefinitionAst] }, $true)) {
        . ([scriptblock]::Create($definition.Extent.Text.Replace(('function ' + $definition.Name), ('function global:' + $definition.Name))))
    }
    }
}
function Expect-ReleaseRefusal([scriptblock]$Action, [string]$Pattern) {
    $caught = $null
    try { & $Action | Out-Null } catch { $caught = $_ }
    Assert-Fixture ($null -ne $caught) "Expected refusal matching $Pattern"
    Assert-Fixture ($caught.Exception.Message -match $Pattern) "Wrong refusal: $($caught.Exception.Message); expected $Pattern"
}
function Get-FixtureBytes([string]$Root) {
    $inventory = @{}
    foreach ($item in Get-ChildItem -LiteralPath $Root -Recurse -Force) {
        if ($item.FullName -match '[\\/]\.git(?:[\\/]|$)') { continue }
        $value = if ($item.PSIsContainer) { 'directory' } else { (Get-FileHash -LiteralPath $item.FullName -Algorithm SHA256).Hash }
        $inventory[$item.FullName.Substring($Root.Length)] = $value
    }
    return $inventory
}
function Assert-FixtureBytes([string]$Root, [hashtable]$Before) {
    $after = Get-FixtureBytes $Root
    Assert-Fixture ($after.Count -eq $Before.Count) 'Unexpected files added or removed.'
    foreach ($key in $Before.Keys) { Assert-Fixture ($after[$key] -ceq $Before[$key]) "Fixture bytes changed: $key" }
}
function Run-ReleaseCase([string]$Name, [scriptblock]$Body) {
    $script:CurrentCaseSkipped = $false
    try {
        & $Body
        if (-not $script:CurrentCaseSkipped) { $script:Passed++; Write-Host "PASS $Name" }
    }
    catch { throw "Release safety fixture '$Name' failed: $($_.Exception.Message)" }
}
function Assert-NoReleaseAfter([string]$Operation) {
    $ops = @($global:ReleaseSafetyFixture.Calls | ForEach-Object { $_.Operation })
    $index = [Array]::LastIndexOf($ops, $Operation)
    Assert-Fixture ($index -ge 0) "Fault operation was never reached: $Operation"
    Assert-Fixture ($index -eq $ops.Count - 1) "Native operations continued after $Operation`: $($ops -join ', ')"
}

try {
    Import-ReleaseHelpers
    # Prove native refusal remains exit-code based even when PS7 callers opt in
    # to automatic native error handling. On PS5 this is an ordinary variable.
    $PSNativeCommandUseErrorActionPreference = $true
    Set-Location $script:FixtureRoot
    $env:GH_REPO = 'wrong.invalid/unrelated/repository'; $env:GH_HOST = 'wrong.invalid'
    $env:GOOS = 'linux'; $env:GOARCH = 'arm64'

    Run-ReleaseCase 'native diagnostics stay plain and separate from stdout' {
        foreach ($code in @(0, 19)) {
            $result = Invoke-NativeResult -CommandName $env:ComSpec -Arguments @('/d', '/c', "echo native output & echo native diagnostic 1>&2 & exit /b $code")
            Assert-Fixture ($result.ExitCode -eq $code) 'Native exit code changed.'
            Assert-Fixture ($result.Lines.Count -eq 1 -and $result.Output.Trim() -ceq 'native output') 'Native stdout was lost or mixed with stderr.'
            Assert-Fixture ($result.Diagnostic.Trim() -ceq 'native diagnostic') 'Native stderr contains PowerShell formatting or lost its text.'
        }
        $display = (Invoke-CheckedCommand -CommandName $env:ComSpec -Arguments @('/d', '/c', 'echo native diagnostic 1>&2 & exit /b 0') -FailureMessage 'native fixture failed' 6>&1 | Out-String).Trim()
        Assert-Fixture ($display -ceq 'native diagnostic') 'Successful stderr was not displayed as plain text.'
        Expect-ReleaseRefusal {
            Invoke-CheckedCommand -CommandName $env:ComSpec -Arguments @('/d', '/c', 'echo failed diagnostic 1>&2 & exit /b 19') -FailureMessage 'native fixture failed'
        } 'native fixture failed[\s\S]*failed diagnostic'
    }
    Run-ReleaseCase 'actual native exit and successful stderr' {
        $repo = New-ReleaseFixture
        Reset-ReleaseNative $repo
        $global:ReleaseSafetyFixture.SuccessStderr = $true
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        Assert-Fixture (@($global:ReleaseSafetyFixture.Calls | Where-Object Operation -eq 'go-build-main').Count -eq 1) 'Success with stderr did not reach the build.'
        $global:ReleaseSafetyFixture.Fault = 'go-tidy'
        Expect-ReleaseRefusal { Invoke-GoRunHost @('mod', 'tidy', '-diff') } 'failed'
    }
    Run-ReleaseCase 'repeat owned package and private marker exclusion' {
        $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        Reset-ReleaseNative $repo
        Remove-Item Env:GOOS, Env:GOARCH -ErrorAction SilentlyContinue
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        Add-Type -AssemblyName System.IO.Compression.FileSystem
        $zip = [IO.Compression.ZipFile]::OpenRead((Join-Path $repo 'gocluster-windows-amd64.zip'))
        try {
            $names = @($zip.Entries | ForEach-Object { $_.FullName.Replace('\', '/') })
            foreach ($required in @('ready_to_run/gocluster.exe', 'ready_to_run/binaries.json', 'ready_to_run/data/config-bundle.json', 'ready_to_run/README.md', 'ready_to_run/docs/OPERATOR_GUIDE.md', 'ready_to_run/docs/clublog.md')) {
                Assert-Fixture ($names -contains $required) "Missing archive payload: $required"
            }
            $executables = @($names | Where-Object { $_ -like '*.exe' })
            Assert-Fixture ($executables.Count -eq 1 -and $executables[0] -ceq 'ready_to_run/gocluster.exe') 'A companion executable entered the ZIP.'
            Assert-Fixture (@($names | Where-Object { $_ -match 'owner|rollback|\.git|main\.go|data/(users|secrets)' }).Count -eq 0) 'Private bookkeeping, credential files, or source entered the ZIP.'
            $encoding = [Text.Encoding]::GetEncoding(28591)
            foreach ($entry in $zip.Entries) {
                $stream = $entry.Open()
                $payload = [IO.MemoryStream]::new()
                try {
                    $stream.CopyTo($payload)
                    $text = $encoding.GetString($payload.ToArray())
                    $name = $entry.FullName.Replace('\', '/')
                    if ($name -ceq 'ready_to_run/README.md') {
                        Assert-Fixture ($text.Contains('](docs/clublog.md)')) 'Release README does not link to the packaged Club Log guide.'
                    }
                    if ($name -ceq 'ready_to_run/docs/OPERATOR_GUIDE.md') {
                        Assert-Fixture ($text.Contains('](clublog.md)')) 'Operator guide does not link to the packaged Club Log guide.'
                    }
                    foreach ($secret in $script:FixtureCredentials.Values) {
                        Assert-Fixture (-not $text.Contains($secret)) 'A fixture credential entered the ZIP contents.'
                    }
                } finally {
                    $payload.Dispose()
                    $stream.Dispose()
                }
            }
        } finally { $zip.Dispose() }
        $hashes = [IO.File]::ReadAllText((Join-Path $repo 'ready_to_run/binaries.json')) | ConvertFrom-Json
        Assert-Fixture (@($hashes).Count -eq 1 -and $hashes[0].file -ceq 'gocluster.exe') 'Binary manifest must describe only the cluster executable.'
        foreach ($hash in $hashes) { Assert-Fixture ($hash.sha256 -ceq (Get-FileHash -LiteralPath (Join-Path $repo ('ready_to_run/' + $hash.file)) -Algorithm SHA256).Hash) 'Binary manifest checksum mismatch.' }
        $env:GOOS = 'linux'; $env:GOARCH = 'arm64'
    }
    Run-ReleaseCase 'bad packaged assets and failed smoke preserve previous release' {
        $repo = New-ReleaseFixture
        Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        $oldStage = Get-FixtureBytes (Join-Path $repo 'ready_to_run')
        $zip = Join-Path $repo 'gocluster-windows-amd64.zip'
        $oldHash = (Get-FileHash -LiteralPath $zip).Hash
        foreach ($fault in @('zip-missing','zip-altered','zip-pointer','extra-rbn','extra-fcc','missing-readme','smoke')) {
            Reset-ReleaseNative $repo $fault
            $pattern = switch -Wildcard ($fault) {
                'zip-*' { 'data/rbn/priors/table.txt' }
                'extra-*' { 'Unexpected restricted release (directory|asset)' }
                'missing-readme' { 'Missing or empty generated release file: README.md' }
                'smoke' { 'Injected smoke failure' }
            }
            Invoke-ActualRelease $repo @{ PackageOnly = $true } $pattern
            Assert-FixtureBytes (Join-Path $repo 'ready_to_run') $oldStage
            Assert-Fixture ((Get-FileHash -LiteralPath $zip).Hash -ceq $oldHash) "Prior ZIP changed after $fault."
            $operations = $global:ReleaseSafetyFixture.Calls.Operation
            Assert-Fixture (($operations -contains 'smoke') -eq ($fault -eq 'smoke')) "Invalid smoke order for $fault."
        }
    }
    Run-ReleaseCase 'custom bracket paths and explicit baseline report' {
        $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true; BaseReleaseTag = '261016r429e'; PackageDirectoryName = 'package[one]'; PackageName = 'asset[two]'; OutputDir = 'custom-out' }
        $calls = $global:ReleaseSafetyFixture.Calls
        $head = Invoke-FixtureGit $repo @('rev-parse', 'HEAD')
        $baseCommit = Invoke-FixtureGit $repo @('rev-parse', '261016r429e')
        $build = @($calls | Where-Object Operation -eq 'go-build-main')[0]
        Assert-Fixture (($build.Arguments -join '|') -match ('main.Commit=' + $head.Substring(0,12))) 'Displayed commit stamp changed.'
        Assert-Fixture (Test-Path -LiteralPath (Join-Path $repo 'custom-out/asset[two].zip')) 'Custom literal ZIP was not created.'
        $zip = [IO.Compression.ZipFile]::OpenRead((Join-Path $repo 'custom-out/asset[two].zip'))
        try {
            Assert-Fixture ($null -ne $zip.GetEntry('package[one]/CHANGELOG.md')) 'Missing changelog.'
            $entry = @($zip.Entries | Where-Object { $_.FullName.Replace('\', '/') -ceq 'package[one]/UPGRADE.md' })[0]
            $stream = [IO.MemoryStream]::new()
            try {
                $entryStream = $entry.Open()
                try { $entryStream.CopyTo($stream) } finally { $entryStream.Dispose() }
                $bytes = $stream.ToArray()
                $staged = [IO.File]::ReadAllBytes((Join-Path $repo 'package[one]/UPGRADE.md'))
                Assert-Fixture ([Convert]::ToBase64String($bytes) -ceq [Convert]::ToBase64String($staged)) 'Staged and ZIP reports differ.'
                $report = [Text.Encoding]::UTF8.GetString($bytes)
                Assert-Fixture ($report.Contains('generated automatically') -and $report.Contains('may not reveal')) 'Report does not disclose automatic limitations.'
                Assert-Fixture ($report.Contains("https://github.com/fixture/target/compare/$baseCommit...$head")) 'Report range is wrong.'
            } finally { $stream.Dispose() }
        } finally { $zip.Dispose() }
    }
    Run-ReleaseCase 'baseline refusal and dirty preview labeling' {
        $repo = New-ReleaseFixture
        Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true; BaseReleaseTag = 'does-not-exist' } 'Cannot resolve baseline'
        Invoke-FixtureGit $repo @('tag', 'candidate-itself') | Out-Null
        Invoke-ActualRelease $repo @{ PackageOnly = $true; BaseReleaseTag = 'candidate-itself' } 'strict ancestor'
        [IO.File]::AppendAllText((Join-Path $repo 'main.go'), "`r`n// private preview edit`r`n")
        Invoke-ActualRelease $repo @{ PackageOnly = $true; AllowDirty = $true; BaseReleaseTag = '261016r429e' } 'clean worktree'
        Invoke-ActualRelease $repo @{ PackageOnly = $true; AllowDirty = $true }
        $zip = [IO.Compression.ZipFile]::OpenRead((Join-Path $repo 'gocluster-windows-amd64.zip'))
        try {
            $entries = @{}
            foreach ($entry in $zip.Entries) { $entries[$entry.FullName.Replace('\', '/')] = $entry }
            $reader = [IO.StreamReader]::new($entries['ready_to_run/data/config-bundle.json'].Open())
            try { $bundle = $reader.ReadToEnd() | ConvertFrom-Json } finally { $reader.Dispose() }
            Assert-Fixture ($bundle.dirty_preview -and $bundle.format_version -eq 1 -and $bundle.source_commit -ceq (Invoke-FixtureGit $repo @('rev-parse', 'HEAD'))) 'Wrong dirty preview identity.'
            $yamlNames = @($entries.Keys | Where-Object { $_ -like 'ready_to_run/data/config/*' -and $_ -match '\.ya?ml$' } | Sort-Object)
            Assert-Fixture ((($bundle.files | ForEach-Object { 'ready_to_run/' + $_.path }) -join '|') -ceq ($yamlNames -join '|')) 'Manifest YAML inventory differs from the ZIP.'
            $sha = [Security.Cryptography.SHA256]::Create()
            try {
                foreach ($file in $bundle.files) {
                    $stream = $entries['ready_to_run/' + $file.path].Open()
                    try { $computed = [BitConverter]::ToString($sha.ComputeHash($stream)).Replace('-', '').ToLowerInvariant() }
                    finally { $stream.Dispose() }
                    Assert-Fixture ($computed -ceq $file.sha256) "Wrong staged-byte hash for $($file.path)."
                }
            } finally { $sha.Dispose() }
            Assert-Fixture (-not $entries.ContainsKey('ready_to_run/CHANGELOG.md')) 'Dirty preview shipped a changelog.'
            Assert-Fixture (-not $entries.ContainsKey('ready_to_run/UPGRADE.md')) 'Dirty preview shipped a release report.'
        } finally { $zip.Dispose() }
    }
    Run-ReleaseCase 'automatic report does not require manual notes' {
        $repo = New-ReleaseFixture
        Reset-ReleaseNative $repo
        $notes = 'docs/release/from-261016r429e.md'
        Invoke-FixtureGit $repo @('rm', '--', $notes) | Out-Null
        Invoke-FixtureGit $repo @('commit', '-q', '-m', 'remove notes from release source') | Out-Null
        Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true; BaseReleaseTag = '261016r429e' }
        $report = [IO.File]::ReadAllText((Join-Path $repo 'ready_to_run/UPGRADE.md'))
        Assert-Fixture ($report.Contains('generated automatically') -and $report.Contains('source comparison')) 'Automatic report is missing its evidence or limitation.'
    }
    Run-ReleaseCase 'YAML additions removals and failed comparison preserve previous ZIP' {
        $repo = New-ReleaseFixture
        Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        $zipPath = Join-Path $repo 'gocluster-windows-amd64.zip'
        $priorHash = (Get-FileHash -LiteralPath $zipPath).Hash
        # The staged Go loader is mocked here so additions/removals can exercise
        # report wiring independently of the runtime filename registry.
        Write-FixtureFile (Join-Path $repo 'data/config/new.yml') 'example: true'
        Remove-Item -LiteralPath (Join-Path $repo 'data/config/legacy.yml')
        [IO.File]::AppendAllText((Join-Path $repo 'data/config/app.yaml'), "`nfixture: changed`n")
        Invoke-FixtureGit $repo @('add', '.') | Out-Null
        Invoke-FixtureGit $repo @('commit', '-q', '-m', 'change public YAML') | Out-Null
        Reset-ReleaseNative $repo 'dyff-between'
        Invoke-ActualRelease $repo @{ PackageOnly = $true; BaseReleaseTag = '261016r429e' } 'dyff could not compare'
        Assert-Fixture ((Get-FileHash -LiteralPath $zipPath).Hash -ceq $priorHash) 'Failed diff replaced the previous ZIP.'
        Assert-Fixture (@($global:ReleaseSafetyFixture.Calls | Where-Object Operation -eq 'archive').Count -eq 0) 'Failed diff reached archive.'
        Reset-ReleaseNative $repo
        Write-FixtureFile (Join-Path $repo 'data/config.local/peering.yaml') 'fixture_password: private-test-value'
        Invoke-ActualRelease $repo @{ PackageOnly = $true; BaseReleaseTag = '261016r429e' }
        $diff = [IO.File]::ReadAllText((Join-Path $repo 'ready_to_run/CONFIG-DIFF.md'))
        Assert-Fixture ($diff.Contains('data/config/new.yml') -and $diff.Contains('Added') -and $diff.Contains('fixture structural change')) 'YAML appendix omitted addition or structural change.'
        Assert-Fixture ($diff -match '(?s)## data/config/legacy\.yml\s+Removed') 'YAML appendix omitted removal.'
        Assert-Fixture (-not $diff.Contains('private-test-value') -and -not (Test-Path -LiteralPath (Join-Path $repo 'ready_to_run/data/config.local'))) 'Private config reached the release.'
    }
    Run-ReleaseCase 'custom package rebuild with explicit dirty bypass and absolute output' {
        $repo = New-ReleaseFixture
        $output = Join-Path $script:FixtureRoot ('absolute-output-' + [guid]::NewGuid().ToString('N'))
        Reset-ReleaseNative $repo
        $parameters = @{ PackageOnly = $true; AllowDirty = $true; PackageDirectoryName = 'custom-stage'; PackageName = 'custom-asset'; OutputDir = $output }
        Invoke-ActualRelease $repo $parameters
        Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo $parameters
        Assert-Fixture (Test-Path -LiteralPath (Join-Path $output 'custom-asset.zip')) 'Absolute ZIP output was not promoted.'
    }
    foreach ($cgo in @('unset', '0', '1')) {
        foreach ($fault in @('', 'go-map', 'go-assets', 'go-readme', 'go-package', 'go-build-main')) {
            Run-ReleaseCase "helper CGO isolation: $cgo / $fault" {
                if ($cgo -eq 'unset') { Remove-Item Env:CGO_ENABLED -ErrorAction SilentlyContinue }
                else { $env:CGO_ENABLED = $cgo }
                $expectedCGO = $env:CGO_ENABLED
                $repo = New-ReleaseFixture; Reset-ReleaseNative $repo $fault
                $expectedFailure = if ($fault) { 'failed' } else { '' }
                Invoke-ActualRelease $repo @{ PackageOnly = $true } $expectedFailure
                $calls = $global:ReleaseSafetyFixture.Calls
                $helpers = @($calls | Where-Object { $_.Operation -in @('go-map', 'go-assets', 'go-readme', 'go-package') })
                Assert-Fixture ($helpers.Count -gt 0) 'No executed helper was reached.'
                foreach ($call in $helpers) {
                    Assert-Fixture ($call.CGO -ceq '0') "Helper inherited CGO: $($call.Operation)"
                }
                foreach ($call in @($calls | Where-Object { $_.Operation -in @('go-tidy', 'go-build-main') })) {
                    Assert-Fixture ($call.CGO -ceq $expectedCGO) "Caller CGO changed for $($call.Operation)"
                }
                if (-not $fault) {
                    Assert-Fixture ($helpers.Count -eq 4) 'Successful release did not execute every preparation helper.'
                    Assert-Fixture (@($calls | Where-Object Operation -like 'go-build-*').Count -eq 1) 'Cluster binary build was not checked exactly once.'
                } else { Assert-NoReleaseAfter $fault }
            }
        }
    }
    if ($null -eq $script:OriginalCGO) { Remove-Item Env:CGO_ENABLED -ErrorAction SilentlyContinue }
    else { $env:CGO_ENABLED = $script:OriginalCGO }
    foreach ($combination in @('os-only', 'arch-only', 'neither', 'both')) {
        Run-ReleaseCase "environment restoration after failure: $combination" {
            if ($combination -in @('os-only', 'both')) { $env:GOOS = 'linux' } else { Remove-Item Env:GOOS -ErrorAction SilentlyContinue }
            if ($combination -in @('arch-only', 'both')) { $env:GOARCH = 'arm64' } else { Remove-Item Env:GOARCH -ErrorAction SilentlyContinue }
            $repo = New-ReleaseFixture; Reset-ReleaseNative $repo 'go-build-main'
            Invoke-ActualRelease $repo @{ PackageOnly = $true } 'failed'
        }
    }
    $env:GOOS = 'linux'; $env:GOARCH = 'arm64'
    Run-ReleaseCase 'manual publication refused before any side effects' {
        $repo = New-ReleaseFixture
        $before = Get-FixtureBytes $repo
        foreach ($parameters in @(@{}, @{ PackageOnly = $false }, @{ AllowDirty = $true }, @{ SkipCodeMapCheck = $true }, @{ BaseReleaseTag = '261016r429e' })) {
            Reset-ReleaseNative $repo
            Invoke-ActualRelease $repo $parameters 'Manual publication is disabled.*-PackageOnly'
            Assert-Fixture ($global:ReleaseSafetyFixture.Calls.Count -eq 0) 'Missing package switch reached native operations.'
            Assert-FixtureBytes $repo $before
        }
    }
    foreach ($fault in @('git-root', 'git-status', 'go-tidy', 'go-map', 'git-head', 'git-abbrev', 'git-files', 'git-target', 'git-ancestor', 'git-baseline-local', 'git-archive', 'go-readme', 'go-build-main', 'archive')) {
        Run-ReleaseCase "native stop: $fault" {
            $repo = New-ReleaseFixture; Reset-ReleaseNative $repo $fault
            Invoke-ActualRelease $repo @{ PackageOnly = $true; BaseReleaseTag = '261016r429e' } '.'
            Assert-NoReleaseAfter $fault
        }
    }
    Run-ReleaseCase 'dirty diagnostics before staging' {
        $repo = New-ReleaseFixture
        Write-FixtureFile (Join-Path $repo 'unrelated.txt') 'untouched user content'
        $before = Get-FixtureBytes $repo
        Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true } 'unrelated.txt'
        Assert-FixtureBytes $repo $before
        Assert-NoReleaseAfter 'git-status'
    }
    foreach ($drift in @('tracked', 'untracked', 'head')) {
        Run-ReleaseCase "final source guard: $drift" {
            $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
            $global:ReleaseSafetyFixture.Drift = $drift
            Invoke-ActualRelease $repo @{ PackageOnly = $true } 'dirty worktree|HEAD changed'
            Assert-Fixture (-not (Test-Path -LiteralPath (Join-Path $repo 'ready_to_run'))) 'Source drift promoted outputs.'
        }
    }
    Run-ReleaseCase 'ambiguous push remotes and different fetch URL' {
        $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
        Invoke-FixtureGit $repo @('remote', 'set-url', '--push', 'origin', 'git@github.com:fixture/compare.git') | Out-Null
        Push-Location $repo
        try {
            $target = Resolve-ComparisonUrl 'origin'
            Assert-Fixture ($target -ceq 'https://github.com/fixture/compare') 'Fetch URL substituted for selected push URL.'
            Invoke-FixtureGit $repo @('remote', 'set-url', '--add', '--push', 'origin', 'https://github.com/other/target.git') | Out-Null
            Expect-ReleaseRefusal { Resolve-ComparisonUrl 'origin' } 'unambiguous'
        } finally { Pop-Location }
    }
    $pathRepo = New-ReleaseFixture; Reset-ReleaseNative $pathRepo
    foreach ($name in @('', '.', '..', '../outside', 'C:\outside', 'CON', 'nul.txt', 'COM1.log', 'LPT9', ('COM' + [char]0xB9), 'trailing.', 'trailing ', 'bad*name', 'bad?name', 'a:b', '.git', '.tmp')) {
        Run-ReleaseCase "unsafe stage name: '$name'" {
            Expect-ReleaseRefusal { Get-ReleasePaths $pathRepo '.' 'asset' $name } 'safe|overlap|metadata'
        }
    }
    foreach ($output in @('ready_to_run', 'READY_TO_RUN/inside', '..', '..\sibling', 'inside\..\sibling', 'trailing.\nested', 'trailing \nested', '.git/outputs', 'C:', 'C:folder', '\folder')) {
        Run-ReleaseCase "unsafe output overlap: $output" {
            Expect-ReleaseRefusal { Get-ReleasePaths $pathRepo $output 'asset' 'ready_to_run' } 'overlap|metadata|safe|traversal|fully qualified'
        }
    }
    Run-ReleaseCase 'stage directory and ZIP alias collision' {
        Expect-ReleaseRefusal { Get-ReleasePaths $pathRepo '.' 'bundle' 'bundle.zip' } 'overlap|collid'
        Expect-ReleaseRefusal { Get-ReleasePaths $pathRepo '.' 'BUNDLE' 'bundle.zip' } 'overlap|collid'
    }
    Run-ReleaseCase 'absolute external drive root stays absolute' {
        $repoDrive = [IO.Path]::GetPathRoot($pathRepo)
        $external = @(Get-PSDrive -PSProvider FileSystem | Where-Object { $_.Root -match '^[A-Za-z]:\\$' -and $_.Root -ine $repoDrive })
        if ($external.Count -eq 0) {
            $script:CurrentCaseSkipped = $true
            $script:Skipped++
            Write-Host 'SKIP absolute external drive root stays absolute: no second filesystem drive is available.'
            return
        }
        $paths = Get-ReleasePaths $pathRepo $external[0].Root 'fixture-resolve-only' 'ready_to_run'
        Assert-Fixture ($paths.OutputRoot -ceq $external[0].Root) 'Canonicalization removed the absolute drive-root delimiter.'
        Assert-Fixture ($paths.ZipPath -ceq (Join-Path $external[0].Root 'fixture-resolve-only.zip')) 'ZIP path became relative to another drive current directory.'
    }
    Run-ReleaseCase 'tracked source and missing tracked target collisions' {
        Expect-ReleaseRefusal { Get-ReleasePaths $pathRepo '.' 'asset' 'data' } 'tracked source'
        Write-FixtureFile (Join-Path $pathRepo 'protected.zip') 'tracked archive'
        Invoke-FixtureGit $pathRepo @('add', 'protected.zip') | Out-Null
        Invoke-FixtureGit $pathRepo @('commit', '-q', '-m', 'tracked collision') | Out-Null
        Remove-Item -LiteralPath (Join-Path $pathRepo 'protected.zip')
        Expect-ReleaseRefusal { Get-ReleasePaths $pathRepo '.' 'protected' 'ready_to_run' } 'tracked source'
    }
    foreach ($shape in @('pair', 'stage-only', 'zip-only')) {
        Run-ReleaseCase "markerless legacy migration preserves $shape" {
            $repo = New-ReleaseFixture
            $legacy = New-LegacyReleaseOutputs $repo $shape
            Reset-ReleaseNative $repo
            Invoke-ActualRelease $repo @{ PackageOnly = $true }
            Assert-Fixture (Test-Path -LiteralPath (Join-Path $legacy.StageRoot '.gocluster-release-owner.json')) 'Replacement did not acquire an ownership marker.'
            Assert-Fixture (-not (Test-Path -LiteralPath (Join-Path $legacy.StageRoot 'operator-state'))) 'Private legacy state entered the replacement stage.'
            $runs = @(Get-ChildItem -LiteralPath (Join-Path $repo '.tmp') -Filter 'release-*' -Directory)
            Assert-Fixture ($runs.Count -eq 1) 'Legacy backup run directory was not retained exactly once.'
            $run = $runs[0].FullName
            $stageBackup = Join-Path $run 'previous-stage'; $zipBackup = Join-Path $run 'previous-package.zip'
            if ($null -ne $legacy.StageBytes) { Assert-FixtureBytes $stageBackup $legacy.StageBytes }
            else { Assert-Fixture (-not (Test-Path -LiteralPath $stageBackup)) 'ZIP-only migration invented a previous-stage backup.' }
            if ($legacy.ZipHash) { Assert-Fixture ((Get-FileHash -LiteralPath $zipBackup -Algorithm SHA256).Hash -ceq $legacy.ZipHash) 'Legacy archive bytes were not preserved.' }
            else { Assert-Fixture (-not (Test-Path -LiteralPath $zipBackup)) 'Stage-only migration invented a previous-package backup.' }
            Assert-Fixture (@(Get-ChildItem -LiteralPath $repo -Filter '*.rollback-*' -File).Count -eq 0) 'Successful legacy migration left a sibling rollback ZIP.'
            $zip = [IO.Compression.ZipFile]::OpenRead($legacy.ZipPath)
            try { Assert-Fixture (@($zip.Entries | Where-Object { $_.FullName -match 'operator-state|private|previous-|owner' }).Count -eq 0) 'Legacy bytes or ownership bookkeeping entered the public ZIP.' }
            finally { $zip.Dispose() }
            Reset-ReleaseNative $repo
            Invoke-ActualRelease $repo @{ PackageOnly = $true }
            if ($null -ne $legacy.StageBytes) { Assert-FixtureBytes $stageBackup $legacy.StageBytes }
            if ($legacy.ZipHash) { Assert-Fixture ((Get-FileHash -LiteralPath $zipBackup -Algorithm SHA256).Hash -ceq $legacy.ZipHash) 'Owned rebuild discarded the retained legacy ZIP.' }
        }
        foreach ($fault in @('go-build-main')) {
            Run-ReleaseCase "legacy $shape survives $fault" {
                $repo = New-ReleaseFixture
                $legacy = New-LegacyReleaseOutputs $repo $shape
                Reset-ReleaseNative $repo $fault
                Invoke-ActualRelease $repo @{ PackageOnly = $true } 'failed'
                if ($null -ne $legacy.StageBytes) { Assert-FixtureBytes $legacy.StageRoot $legacy.StageBytes }
                else { Assert-Fixture (-not (Test-Path -LiteralPath $legacy.StageRoot)) 'Failed build promoted a new stage over ZIP-only legacy output.' }
                if ($legacy.ZipHash) { Assert-Fixture ((Get-FileHash -LiteralPath $legacy.ZipPath -Algorithm SHA256).Hash -ceq $legacy.ZipHash) 'Build failure changed a legacy ZIP.' }
                else { Assert-Fixture (-not (Test-Path -LiteralPath $legacy.ZipPath)) 'Failed build created a ZIP over stage-only legacy output.' }
                Assert-Fixture (-not (Test-Path -LiteralPath (Join-Path $legacy.StageRoot '.gocluster-release-owner.json'))) 'Failed build wrote ownership into legacy data.'
                Assert-Fixture (@(Get-ChildItem -LiteralPath (Join-Path $repo '.tmp') -Filter 'release-*' -Directory -ErrorAction SilentlyContinue).Count -eq 0) 'Failed build moved legacy data into a retained run.'
            }
        }
    }
    foreach ($mutation in @('edited-file', 'missing-file', 'extra-file', 'extra-dir', 'zip-edited', 'zip-directory', 'stage-file', 'marker-malformed', 'marker-directory', 'marker-identity', 'inventory-duplicate')) {
        Run-ReleaseCase "owned output refusal: $mutation" {
            $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
            Invoke-ActualRelease $repo @{ PackageOnly = $true }
            $stage = Join-Path $repo 'ready_to_run'; $zip = Join-Path $repo 'gocluster-windows-amd64.zip'; $marker = Join-Path $stage '.gocluster-release-owner.json'
            switch ($mutation) {
                'edited-file' { [IO.File]::AppendAllText((Join-Path $stage 'data/config/app.yaml'), 'operator private edit') }
                'missing-file' { Remove-Item -LiteralPath (Join-Path $stage 'README.md') }
                'extra-file' { Write-FixtureFile (Join-Path $stage 'data/users/private.txt') 'private state' }
                'extra-dir' { New-Item -ItemType Directory -Path (Join-Path $stage 'empty-runtime-state') | Out-Null }
                'zip-edited' { [IO.File]::AppendAllText($zip, 'unrelated ZIP edit') }
                'zip-directory' { Remove-Item -LiteralPath $zip; New-Item -ItemType Directory -Path $zip | Out-Null }
                'stage-file' { Remove-Item -LiteralPath $stage -Recurse -Force; Write-FixtureFile $stage 'unrelated file' }
                'marker-malformed' { Write-FixtureFile $marker '{broken JSON' }
                'marker-directory' { Remove-Item -LiteralPath $marker; New-Item -ItemType Directory -Path $marker | Out-Null }
                'marker-identity' { $owner = [IO.File]::ReadAllText($marker) | ConvertFrom-Json; $owner.RepoRoot = 'C:\unrelated'; $owner | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $marker }
                'inventory-duplicate' { $owner = [IO.File]::ReadAllText($marker) | ConvertFrom-Json; $owner.Entries[1] = $owner.Entries[0]; $owner | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $marker }
            }
            $before = Get-FixtureBytes $repo
            Reset-ReleaseNative $repo
            Invoke-ActualRelease $repo @{ PackageOnly = $true } '.'
            Assert-FixtureBytes $repo $before
            Assert-Fixture (@($global:ReleaseSafetyFixture.Calls | Where-Object Operation -eq 'go-readme').Count -eq 0) 'Unowned existing output began preparation.'
        }
    }
    Run-ReleaseCase 'junction ancestor and nested payload preserve target' {
        $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
        $outside = Join-Path $script:FixtureRoot ('outside-' + [guid]::NewGuid().ToString('N'))
        Write-FixtureFile (Join-Path $outside 'sentinel.txt') 'unrelated target content'
        $before = Get-FixtureBytes $outside
        $link = Join-Path $repo 'linked-output'
        New-Item -ItemType Junction -Path $link -Target $outside | Out-Null
        try { Expect-ReleaseRefusal { Get-ReleasePaths $repo 'linked-output/subdir' 'asset' 'ready_to_run' } 'Reparse' }
        finally { [IO.Directory]::Delete($link) }
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        $nested = Join-Path $repo 'ready_to_run/linked-state'
        New-Item -ItemType Junction -Path $nested -Target $outside | Out-Null
        try { Invoke-ActualRelease $repo @{ PackageOnly = $true } 'Reparse'; Assert-FixtureBytes $outside $before }
        finally { [IO.Directory]::Delete($nested) }
    }
    Run-ReleaseCase 'markerless legacy junction refuses before replacement' {
        $repo = New-ReleaseFixture
        $legacy = New-LegacyReleaseOutputs $repo 'pair'
        $outside = Join-Path $script:FixtureRoot ('legacy-junction-target-' + [guid]::NewGuid().ToString('N'))
        Write-FixtureFile (Join-Path $outside 'sentinel.txt') 'untouched external legacy state'
        $before = Get-FixtureBytes $outside
        $link = Join-Path $legacy.StageRoot 'linked-state'
        New-Item -ItemType Junction -Path $link -Target $outside | Out-Null
        try {
            Reset-ReleaseNative $repo
            Invoke-ActualRelease $repo @{ PackageOnly = $true } 'Reparse'
            Assert-FixtureBytes $outside $before
            Assert-Fixture ((Get-FileHash -LiteralPath $legacy.ZipPath -Algorithm SHA256).Hash -ceq $legacy.ZipHash) 'Legacy reparse refusal changed the ZIP.'
            Assert-Fixture (@($global:ReleaseSafetyFixture.Calls | Where-Object Operation -eq 'go-readme').Count -eq 0) 'Unsafe legacy staging began preparation.'
        } finally { [IO.Directory]::Delete($link) }
        Assert-FixtureBytes $legacy.StageRoot $legacy.StageBytes
    }
    Run-ReleaseCase 'markerless legacy rollback restores original pair' {
        $repo = New-ReleaseFixture
        $legacy = New-LegacyReleaseOutputs $repo 'pair'
        Reset-ReleaseNative $repo
        $PackageName = 'gocluster-windows-amd64'; $PackageDirectoryName = 'ready_to_run'
        $paths = Get-ReleasePaths $repo '.' $PackageName $PackageDirectoryName
        $runRoot = Join-Path $repo '.tmp/legacy-rollback-fixture'
        $preparedStage = Join-Path $runRoot $PackageDirectoryName; $preparedZip = Join-Path $runRoot 'prepared.zip'
        Write-FixtureFile (Join-Path $preparedStage 'new.txt') 'new generated bytes'
        Write-FixtureFile $preparedZip 'new archive bytes'
        $owner = Write-ReleaseOwnership $paths $preparedStage $preparedZip
        Remove-Item -LiteralPath $preparedZip
        $script:retainRunRoot = $false
        Expect-ReleaseRefusal { Complete-ReleaseOutputs $paths $preparedStage $preparedZip $runRoot $owner } '.'
        Assert-FixtureBytes $legacy.StageRoot $legacy.StageBytes
        Assert-Fixture ((Get-FileHash -LiteralPath $legacy.ZipPath -Algorithm SHA256).Hash -ceq $legacy.ZipHash) 'Legacy rollback lost the original ZIP.'
        Assert-Fixture (-not (Test-Path -LiteralPath (Join-Path $legacy.StageRoot '.gocluster-release-owner.json'))) 'Rollback rewrote ownership into unknown legacy contents.'
        Remove-RunDirectory $runRoot $runRoot
    }
    foreach ($fault in @('go-tidy', 'go-readme', 'go-build-main', 'archive', 'marker')) {
        Run-ReleaseCase "prior outputs survive: $fault" {
            $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
            Invoke-ActualRelease $repo @{ PackageOnly = $true }
            $before = Get-FixtureBytes $repo
            Reset-ReleaseNative $repo $fault
            Invoke-ActualRelease $repo @{ PackageOnly = $true } '.'
            Assert-FixtureBytes $repo $before
        }
    }
    Run-ReleaseCase 'second promotion failure restores prior bytes' {
        $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        $PackageName = 'gocluster-windows-amd64'; $PackageDirectoryName = 'ready_to_run'
        $paths = Get-ReleasePaths $repo '.' $PackageName $PackageDirectoryName
        $beforeStage = Get-FixtureBytes $paths.StageRoot
        $beforeZip = (Get-FileHash -LiteralPath $paths.ZipPath -Algorithm SHA256).Hash
        $runRoot = Join-Path $repo '.tmp/promotion-fixture'
        $preparedStage = Join-Path $runRoot $PackageDirectoryName; $preparedZip = Join-Path $runRoot 'prepared.zip'
        Write-FixtureFile (Join-Path $preparedStage 'new.txt') 'new generated bytes'
        Write-FixtureFile $preparedZip 'new archive bytes'
        $newOwner = Write-ReleaseOwnership $paths $preparedStage $preparedZip
        Remove-Item -LiteralPath $preparedZip
        Expect-ReleaseRefusal { Complete-ReleaseOutputs $paths $preparedStage $preparedZip $runRoot $newOwner } '.'
        Assert-FixtureBytes $paths.StageRoot $beforeStage
        Assert-Fixture ((Get-FileHash -LiteralPath $paths.ZipPath -Algorithm SHA256).Hash -ceq $beforeZip) 'Prior ZIP was lost during recovery.'
        Remove-RunDirectory $runRoot $runRoot
    }
    Run-ReleaseCase 'rollback failure retains named recovery backups' {
        $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        $PackageName = 'gocluster-windows-amd64'; $PackageDirectoryName = 'ready_to_run'
        $paths = Get-ReleasePaths $repo '.' $PackageName $PackageDirectoryName
        $priorStage = Get-FixtureBytes $paths.StageRoot
        $priorZip = (Get-FileHash -LiteralPath $paths.ZipPath -Algorithm SHA256).Hash
        $runRoot = Join-Path $repo '.tmp/rollback-fixture'
        $preparedStage = Join-Path $runRoot $PackageDirectoryName; $preparedZip = Join-Path $runRoot 'prepared.zip'
        Write-FixtureFile (Join-Path $preparedStage 'new.txt') 'new generated bytes'
        Write-FixtureFile $preparedZip 'new archive bytes'
        $owner = Write-ReleaseOwnership $paths $preparedStage $preparedZip
        Remove-Item -LiteralPath $preparedZip
        $expectedEntries = $owner.Entries
        $faultOwner = [pscustomobject]@{ ZipSha256 = $owner.ZipSha256 }
        # Recovery reads Entries only after stage promotion. An accessor inserts
        # a real filesystem obstruction at that point: the production move must
        # fail, rather than a mock merely claiming that rollback failed.
        $obstruction = {
            [IO.Directory]::CreateDirectory($preparedStage) | Out-Null
            [IO.File]::WriteAllText((Join-Path $preparedStage 'obstruction.txt'), 'filesystem recovery obstruction')
            return $expectedEntries
        }.GetNewClosure()
        Add-Member -InputObject $faultOwner -MemberType ScriptProperty -Name Entries -Value $obstruction
        $script:retainRunRoot = $false
        $script:recoveryFailure = $null
        $messages = @(& {
            try { Complete-ReleaseOutputs $paths $preparedStage $preparedZip $runRoot $faultOwner }
            catch { $script:recoveryFailure = $_ }
        } 3>&1)
        Assert-Fixture ($null -ne $script:recoveryFailure) 'Missing ZIP did not fail promotion.'
        Assert-Fixture $script:retainRunRoot 'Failed rollback did not retain its run directory.'
        Assert-FixtureBytes (Join-Path $runRoot 'previous-stage') $priorStage
        $zipBackups = @(Get-ChildItem -LiteralPath $repo -Filter 'gocluster-windows-amd64.zip.rollback-*' -File)
        Assert-Fixture ($zipBackups.Count -eq 1) 'Prior ZIP recovery backup missing or ambiguous.'
        Assert-Fixture ((Get-FileHash -LiteralPath $zipBackups[0].FullName -Algorithm SHA256).Hash -ceq $priorZip) 'Prior ZIP bytes lost after failed recovery.'
        $warningText = (@($messages | ForEach-Object { $_.ToString() }) -join "`n")
        Assert-Fixture ($warningText.Contains($runRoot) -and $warningText.Contains($zipBackups[0].FullName)) 'Recovery diagnostic did not name both retained backup locations.'
        Assert-Fixture (Test-Path -LiteralPath (Join-Path $paths.StageRoot 'new.txt')) 'New promoted stage disappeared after failed recovery.'
        $script:retainRunRoot = $false
    }
    Run-ReleaseCase 'failed old-backup verification survives actual outer cleanup guard' {
        $repo = New-ReleaseFixture; Reset-ReleaseNative $repo
        Invoke-ActualRelease $repo @{ PackageOnly = $true }
        $PackageName = 'gocluster-windows-amd64'; $PackageDirectoryName = 'ready_to_run'
        $paths = Get-ReleasePaths $repo '.' $PackageName $PackageDirectoryName
        $priorStage = Get-FixtureBytes $paths.StageRoot
        $priorZip = (Get-FileHash -LiteralPath $paths.ZipPath -Algorithm SHA256).Hash
        $runRoot = Join-Path $repo '.tmp/disposal-fixture'
        $preparedStage = Join-Path $runRoot $PackageDirectoryName; $preparedZip = Join-Path $runRoot 'prepared.zip'
        Write-FixtureFile (Join-Path $preparedStage 'new.txt') 'new generated bytes'
        Write-FixtureFile $preparedZip 'new archive bytes'
        $owner = Write-ReleaseOwnership $paths $preparedStage $preparedZip
        $original = (Get-Command Assert-OwnedReleaseOutputs).ScriptBlock
        $global:ReleaseDisposalFault = [pscustomobject]@{ Original = $original; Calls = 0; RunRoot = $runRoot }
        function global:Assert-OwnedReleaseOutputs {
            param([object]$Paths, [switch]$AllowLegacy)
            $fault = $global:ReleaseDisposalFault
            $result = & $fault.Original $Paths -AllowLegacy:$AllowLegacy
            $fault.Calls++
            if ($fault.Calls -eq 2) {
                # Inject an actual unexpected file after new outputs verify.
                [IO.File]::WriteAllText((Join-Path $fault.RunRoot 'previous-stage/unverified.txt'), 'must preserve unexpected backup bytes')
            }
            return $result
        }
        $script:retainRunRoot = $false
        $script:disposalFailure = $null
        $tokens = $null; $errors = $null
        $releaseAst = [Management.Automation.Language.Parser]::ParseFile($script:Source, [ref]$tokens, [ref]$errors)
        $cleanup = $releaseAst.Find({ param($node)
            $node -is [Management.Automation.Language.IfStatementAst] -and $node.Extent.Text -match 'if \(\$null -ne \$runRoot -and -not \$script:retainRunRoot\)'
        }, $true)
        Assert-Fixture ($null -ne $cleanup) 'Actual release outer-cleanup guard not found.'
        $messages = @()
        try {
            $messages = @(& {
                try { Complete-ReleaseOutputs $paths $preparedStage $preparedZip $runRoot $owner }
                catch { $script:disposalFailure = $_ }
                finally { . ([scriptblock]::Create($cleanup.Extent.Text)) }
            } 3>&1)
        } finally {
            Set-Item Function:global:Assert-OwnedReleaseOutputs -Value $original
            Remove-Variable ReleaseDisposalFault -Scope Global
        }
        Assert-Fixture ($null -ne $script:disposalFailure -and $script:retainRunRoot) 'Backup verification failure did not stop and retain the run.'
        $backup = Join-Path $runRoot 'previous-stage'
        $retained = Get-FixtureBytes $backup
        foreach ($key in $priorStage.Keys) { Assert-Fixture ($retained[$key] -ceq $priorStage[$key]) "Prior backup lost original content: $key" }
        Assert-Fixture ([IO.File]::ReadAllText((Join-Path $backup 'unverified.txt')) -ceq 'must preserve unexpected backup bytes') 'Outer cleanup deleted unverified bytes.'
        $zipBackups = @(Get-ChildItem -LiteralPath $repo -Filter 'gocluster-windows-amd64.zip.rollback-*' -File)
        Assert-Fixture ($zipBackups.Count -eq 1 -and (Get-FileHash -LiteralPath $zipBackups[0].FullName -Algorithm SHA256).Hash -ceq $priorZip) 'Disposal failure lost the previous ZIP.'
        $warningText = (@($messages | ForEach-Object { $_.ToString() }) -join "`n")
        Assert-Fixture ($warningText.Contains($backup) -and $warningText.Contains($zipBackups[0].FullName)) 'Disposal warning omitted retained paths.'
        $script:retainRunRoot = $false
    }
    Run-ReleaseCase 'real Git autocrlf LF checkout and substantive tidy no-write' {
        $repo = Join-Path $script:FixtureRoot 'real-module'
        Write-FixtureFile (Join-Path $repo 'main.go') "package main`nfunc main() {}`n"
        Write-FixtureFile (Join-Path $repo 'go.mod') "module example.test/lfcheck`n`ngo 1.26`n"
        # Nonempty content makes the go.sum checkout oracle sensitive to a
        # missing LF attribute; an empty file would pass either EOL policy.
        Write-FixtureFile (Join-Path $repo 'go.sum') "example.invalid/unused v1.0.0 h1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=`n"
        Copy-Item -LiteralPath (Join-Path $PSScriptRoot '../.gitattributes') -Destination (Join-Path $repo '.gitattributes')
        Invoke-FixtureGit $repo @('init', '-q') | Out-Null
        Invoke-FixtureGit $repo @('config', 'user.name', 'Release LF fixture') | Out-Null
        Invoke-FixtureGit $repo @('config', 'user.email', 'release-lf@example.invalid') | Out-Null
        Invoke-FixtureGit $repo @('config', 'core.hooksPath', (Join-Path $repo '.git/disabled-fixture-hooks')) | Out-Null
        Invoke-FixtureGit $repo @('config', 'commit.gpgsign', 'false') | Out-Null
        Invoke-FixtureGit $repo @('config', 'core.autocrlf', 'true') | Out-Null
        Invoke-FixtureGit $repo @('add', '.') | Out-Null
        Invoke-FixtureGit $repo @('commit', '-q', '-m', 'LF fixture') | Out-Null
        Remove-Item -LiteralPath (Join-Path $repo 'go.mod'), (Join-Path $repo 'go.sum')
        Invoke-FixtureGit $repo @('checkout', '--', 'go.mod', 'go.sum') | Out-Null
        foreach ($relative in @('go.mod', 'go.sum')) { Assert-Fixture (-not ([IO.File]::ReadAllBytes((Join-Path $repo $relative)) -contains [byte]13)) "$relative was checked out with CRLF." }
        Assert-Fixture ((Invoke-FixtureGit $repo @('status', '--porcelain')) -ceq '') 'LF checkout became dirty.'
        # The synthetic checksum exists only to exercise checkout EOL handling.
        # Clear its unused entry before the separate real tidy oracle, avoiding
        # network/dependency lookup and keeping a trivial clean module.
        Write-FixtureFile (Join-Path $repo 'go.sum') ''
        Push-Location $repo
        $priorOS = $env:GOOS; $priorArch = $env:GOARCH
        try {
            Remove-Item Env:GOOS, Env:GOARCH -ErrorAction SilentlyContinue
            & $script:RealGo mod tidy -diff
            Assert-Fixture ($LASTEXITCODE -eq 0) 'Actual tidy rejected clean LF module.'
            [IO.File]::AppendAllText((Join-Path $repo 'go.mod'), "`nrequire example.invalid/unused v1.0.0`n")
            $before = Get-FixtureBytes $repo
            $ErrorActionPreference = 'Continue'
            $tidyOutput = @(& $script:RealGo mod tidy -diff 2>&1)
            $tidyCode = $LASTEXITCODE
            $ErrorActionPreference = 'Stop'
            Assert-Fixture ($tidyCode -ne 0) 'Substantive module change escaped actual tidy.'
            Assert-Fixture (($tidyOutput | Out-String) -match '(?m)^-require example\.invalid/unused v1\.0\.0') 'Tidy failure did not demonstrate the expected substantive module diff.'
            Assert-FixtureBytes $repo $before
        } finally {
            $env:GOOS = $priorOS; $env:GOARCH = $priorArch
            Pop-Location
        }
    }
    Write-Output "Release safety fixtures passed: $script:Passed; skipped: $script:Skipped ($($PSVersionTable.PSVersion))."
    $global:LASTEXITCODE = 0
} finally {
    Set-Location $script:OriginalLocation
    foreach ($entry in @(@('GOOS', $script:OriginalGOOS), @('GOARCH', $script:OriginalGOARCH), @('CGO_ENABLED', $script:OriginalCGO), @('GH_REPO', $script:OriginalGHRepo), @('GH_HOST', $script:OriginalGHHost))) {
        if ($null -eq $entry[1]) { Remove-Item ('Env:' + $entry[0]) -ErrorAction SilentlyContinue }
        else { Set-Item ('Env:' + $entry[0]) $entry[1] }
    }
    Remove-Item Function:git, Function:go, Function:gh, Function:dyff, Function:Compress-Archive -ErrorAction SilentlyContinue
    Remove-Variable ReleaseSafetyFixture -Scope Global -ErrorAction SilentlyContinue
    # The root is a fresh absolute path created by this harness, never a caller
    # parameter. Junction fixtures are detached before recursive fixture cleanup.
    $absoluteFixture = [IO.Path]::GetFullPath($script:FixtureRoot)
    $absoluteTemp = [IO.Path]::GetFullPath([IO.Path]::GetTempPath()).TrimEnd('\') + '\'
    if (-not $absoluteFixture.StartsWith($absoluteTemp, [StringComparison]::OrdinalIgnoreCase) -or
        [IO.Path]::GetFileName($absoluteFixture) -notlike 'gocluster-release-safety-*') { throw 'Unsafe fixture cleanup path.' }
    Remove-Item -LiteralPath $absoluteFixture -Recurse -Force
}
