<#
.SYNOPSIS
  Verify the stable Windows test runner with disposable native Go packages.
.DESCRIPTION
  Exercises actual executable paths, child processes, working directories,
  repeated builds, race mode, preparation, failure handling, and lock exclusion.
.NOTES
  Prerequisites: PowerShell 7 and native Windows Go including race prerequisites.
  Side effects: builds/runs network-free fixture binaries under ignored .tmp.
  Safety: no firewall changes or production cluster processes; removes only the
  unique fixture directory created by this invocation and restores caller state.
#>
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$PSNativeCommandUseErrorActionPreference = $false
$repoRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$fixtureRoot = Join-Path $repoRoot ('.tmp/windows-test-fixture-' + [guid]::NewGuid().ToString('N'))
$originalPath = $env:PATH
$originalLocation = (Get-Location).Path
$savedEnvironment = @{}
foreach ($name in @('WINDOWS_TEST_FIXTURE_LOG', 'WINDOWS_TEST_FIXTURE_FAIL', 'GOCLUSTER_TEST_POWERSHELL')) {
    $savedEnvironment[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
}
$passed = 0

function Assert([bool]$Condition, [string]$Message) {
    if (-not $Condition) { throw $Message }
}
function Invoke-FixtureFailure([string]$Expected, [hashtable]$Parameters = @{}) {
    try { & $runner @Parameters } catch {
        Assert ($_.Exception.Message.Contains($Expected)) "Expected '$Expected', got: $_"
        return
    }
    throw "Expected failure: $Expected"
}
function Invoke-BrokenBuild([string]$ScriptPath, [hashtable]$Parameters, [string]$Package, [int]$MainLine = 0) {
    $expected = "Test build failed: $Package"
    $exact = $expected
    $header = "# runnerfixture [runnerfixture.test]"
    $diagnostic = '.\broken.go:2:14: undefined: missingIdentifier'
    if ($Package -eq 'runnerfixture/empty') {
        $header = '# runnerfixture/empty'
        $diagnostic = 'empty\broken.go:2:14: undefined: missingIdentifier'
    } elseif ($Package -eq 'dxcluster') {
        $expected = 'Main test build failed'
        $exact = 'Main test build failed (exit 1).'
        $header = '# dxcluster'
        $diagnostic = ".\main.go:$($MainLine):1: syntax error: non-declaration statement outside function body"
    }

    # Only these intentional failures need special rendering on GitHub. Go test
    # writes to stderr, while the main builder forwards a multiline host record.
    $failure = $null
    $capture = $env:GITHUB_ACTIONS -ceq 'true'
    $buffer = [Text.StringBuilder]::new()
    $rendering = $false
    try {
        if (!$capture) {
            & $ScriptPath @Parameters
        } else {
            & $ScriptPath @Parameters 2>&1 6>&1 | ForEach-Object {
                $rendering = $true
                $text = [string]$_
                if ($_ -isnot [System.Management.Automation.InformationRecord] -or
                    $_.MessageData -isnot [System.Management.Automation.HostInformationMessage] -or
                    !$_.MessageData.NoNewLine) {
                    $text += [Environment]::NewLine
                }
                # On overflow flush once, then stream the rest without filtering.
                if ($capture -and $buffer.Length + $text.Length -gt 16384) {
                    $capture = $false
                    Write-Host -NoNewline $buffer.ToString()
                }
                if ($capture) { [void]$buffer.Append($text) }
                else { Write-Host -NoNewline $text }
                $rendering = $false
            }
        }
    } catch {
        if ($rendering) {
            if ($capture) { Write-Host -NoNewline $buffer.ToString() }
            throw
        }
        $failure = $_
    }

    if ($capture) {
        $output = $buffer.ToString()
        $lines = @($output -split '\r?\n' | Where-Object { $_ })
        if ($Package -eq 'runnerfixture/empty') {
            $lines = @($lines | Where-Object { $_ -cne "FAIL`trunnerfixture/empty [build failed]" -and $_ -cne 'FAIL' })
        }
        # Require the complete known transcript, including the runner failure.
        # Leave the original verdict independent of the compiler wording.
        if ($failure -and $failure.Exception.Message.Equals($exact) -and $lines.Count -eq 4 -and
            $lines[0].StartsWith('RUNNER PowerShell=') -and $lines[1].StartsWith('BUILD ') -and
            $lines[2].Equals($header) -and $lines[3].Equals($diagnostic)) {
            $index = $output.LastIndexOf($diagnostic, [StringComparison]::Ordinal)
            if ($index -ge 0) {
                $summary = "PASS: $Package rejected intentionally invalid Go source."
                $output = $output.Remove($index, $diagnostic.Length).Insert($index, $summary)
            }
        }
        Write-Host -NoNewline $output
    }
    if (!$failure) { throw "Expected failure: $expected" }
    Assert ($failure.Exception.Message.Contains($expected)) "Expected '$expected', got: $failure"
}
function Read-Observations {
    @(Get-Content -LiteralPath $env:WINDOWS_TEST_FIXTURE_LOG | ForEach-Object { $_ | ConvertFrom-Json })
}

# Deterministic receipt and exact boundary controls use the same parser and
# monotonic checks as the native monitor. Milliseconds here stand for minutes.
function Test-ClusterReceipts {
    $prefix = '{"Package":"dxcluster/internal/cluster",'
    $start = $prefix + '"Action":"start"}'
    $run = $prefix + '"Action":"run","Test":"TestA"}'
    $pass = $prefix + '"Action":"pass","Test":"TestA"}'
    $frame = $prefix + '"Action":"output","OutputType":"frame","Output":"PASS\n"}'
    $terminal = $prefix + '"Action":"pass"}'
    function Expect-Rejection([string]$Reason, [scriptblock]$Action) {
        $errorText = ''
        try { & $Action } catch { $errorText = $_.Exception.Message }
        Assert ($errorText.Contains($Reason)) "Expected $Reason, received '$errorText'."
    }
    function New-ReceiptStream {
        $stream = [GoCluster.WindowsTests.ClusterEvents]::new(10, 20)
        $stream.Line($start, 0)
        return $stream
    }
    $events = New-ReceiptStream
    $events.Line($run, 1)
    $events.Line($pass, 9)
    $events.Line($run.Replace('TestA','TestB'), 11)
    $events.Line($pass.Replace('TestA','TestB'), 17)
    $events.Line($frame, 18)
    $events.Line($terminal, 19)
    $events.Finish(19)
    Assert ($events.Passed.Count -eq 2) 'Verified progress across the original cutoff was lost.'
    foreach ($row in @($start, $pass, $run.Replace('TestA',''), $run.Replace('dxcluster','other'),
            $run.Replace('"run"','"unknown"'), $run.Replace('"Test":','"Test":"B","Test":'))) {
        $events = New-ReceiptStream
        Expect-Rejection 'Invalid cluster test event' { $events.Line($row, 1) }
    }
    $events = New-ReceiptStream
    Expect-Rejection 'JSON' { $events.Line('{', 1) }
    foreach ($row in $run, $pass) {
        $events = New-ReceiptStream
        $events.Line($run, 1)
        $events.Line($pass, 2)
        Expect-Rejection 'Invalid cluster test event' { $events.Line($row, 3) }
    }
    foreach ($action in 'skip','fail') {
        $events = New-ReceiptStream
        $events.Line($run, 1)
        $events.Line($pass.Replace('pass',$action), 9)
        Expect-Rejection 'Cluster progress expired' { $events.Check(10) }
    }
    $events = New-ReceiptStream
    $events.Line($run, 1)
    Expect-Rejection 'Cluster progress expired' { $events.Line($pass, 10) }
    $events = New-ReceiptStream
    foreach ($i in 1..19) {
        $events.Line($run.Replace('TestA',"Test$i"), $i)
        $events.Line($pass.Replace('TestA',"Test$i"), $i)
    }
    Expect-Rejection 'Cluster safety ceiling' { $events.Line($run, 20) }
    foreach ($fault in 'empty','unmatched','no-package-end','no-frame','output-spoof','sticky-failure','only-skip') {
        $events = New-ReceiptStream
        if ($fault -ne 'empty') {
            $events.Line($run, 1)
            if ($fault -ne 'unmatched') {
                $events.Line($(if ($fault -eq 'only-skip') { $pass.Replace('pass','skip') } else { $pass }), 2)
            }
        }
        if ($fault -eq 'sticky-failure') {
            $events.Line($run.Replace('TestA','TestB'), 3)
            $events.Line($pass.Replace('TestA','TestB').Replace('pass','fail'), 4)
        }
        if ($fault -eq 'output-spoof') { $events.Line($frame.Replace('"OutputType":"frame",',''), 5) }
        if ($fault -notin 'output-spoof','no-frame','unmatched') { $events.Line($frame, 6) }
        if ($fault -ne 'no-package-end') { $events.Line($terminal, 7) }
        Expect-Rejection 'Incomplete cluster test run' { $events.Finish(8) }
    }
    Write-Host 'PASS: exact progress and ceiling boundaries, malformed, duplicate, incomplete and spoofed receipts.'
}

# Only the synthetic compiler calls this hook. Keep the real owner and its
# readers intact. Charge the short cancellation interval to the proven fault.
function Start-CompilerFault($Process, $Deadline, $OutputTask, $ErrorTask, $Image, $Fault) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    function Wait-CompilerSignal([string]$Suffix, $Owner) {
        while (-not [IO.File]::Exists("$Image.$Suffix")) {
            Assert (-not $Owner.HasExited) "Compiler fixture exited before $Suffix."
            Assert ($clock.Elapsed.TotalSeconds -lt 30) "Compiler fixture did not reach $Suffix."
            Start-Sleep -Milliseconds 10
        }
    }
    Wait-CompilerSignal 'ready' $Process
    $rows = @(Get-Content -LiteralPath $mainLog | Select-Object -Skip $Fault.Before | ForEach-Object { $_ | ConvertFrom-Json })
    $hold = $Fault.Mode -eq 'hold-output'
    Assert ($rows.Count -eq (1 + [int]$hold)) 'Missing or extra compiler launch.'
    foreach ($row in $rows) {
        Assert ($row.Role -ceq 'child' -and $row.Executable -eq $mainImage -and $row.Directory -eq $mainRoot -and $row.Gate -ceq $Image) 'Wrong compiler fixture identity.'
        # Retain an independent handle across the owner's process disposal.
        $live = [Diagnostics.Process]::GetProcessById($row.PID)
        try {
            $null = $live.Handle
            Assert (-not $live.HasExited -and $live.Path -eq $mainImage) 'Compiler fixture was not live at readiness.'
            if ($row.Mode -ceq $Fault.Mode) {
                Assert ($row.PID -eq $Process.Id -and $row.Parent -eq $PID -and $null -eq $Fault.Root) 'Wrong compiler root.'
                $Fault.Root = $live
            } else {
                Assert ($hold -and $row.Mode -ceq 'holder' -and $row.Parent -eq $Process.Id -and $null -eq $Fault.Holder) 'Wrong output holder.'
                $Fault.Holder = $live
            }
        } catch { $live.Dispose(); throw }
    }
    Assert ($null -ne $Fault.Root -and ($hold -eq ($null -ne $Fault.Holder))) 'Incomplete compiler readiness.'
    [IO.File]::WriteAllText("$Image.release", '')
    if ($hold) {
        Assert ($Fault.Root.WaitForExit(30000) -and $Fault.Root.ExitCode -eq 0) 'Output-holding root did not exit cleanly.'
        [IO.File]::WriteAllText("$Image.orphan", '')
        Wait-CompilerSignal 'held' $Fault.Holder
        Assert (-not $OutputTask.IsCompleted -and -not $ErrorTask.IsCompleted) 'Inherited streams were already closed.'
    }
    if ($hold -or $Fault.Mode -eq 'sleep') {
        Assert (-not $Deadline.IsCancellationRequested) 'Compiler owner expired before fault readiness.'
        $Deadline.CancelAfter(1500)
        $Fault.Armed = $true
    }
}

# This is a separately built main image, not a relaunch of package.test.exe.
# It never listens; its own os.Executable report distinguishes child placement
# from the parent's desired command line and keeps preparation network-free.
function Invoke-MainExecutableFixtures([string]$Root, [string]$RunnerSource) {
    $mainRoot = Join-Path $Root 'main-child'
    $null = [IO.Directory]::CreateDirectory((Join-Path $mainRoot 'scripts'))
    $null = [IO.Directory]::CreateDirectory((Join-Path $mainRoot 'internal/cluster'))
    $mainRunner = Join-Path $mainRoot 'scripts/test-windows.ps1'
    Copy-Item -LiteralPath $RunnerSource -Destination $mainRunner
    Copy-Item -LiteralPath "$PSScriptRoot/ClusterJob.cs","$PSScriptRoot/ClusterEvents.cs" -Destination "$mainRoot/scripts"
    Set-Content -LiteralPath (Join-Path $mainRoot 'go.mod') "module dxcluster`n`ngo 1.27.1"
    $mainSource = @'
package main
import (
    "encoding/json"
    "os"
    "os/exec"
    "runtime/debug"
    "time"
)
func main() {
    image, err := os.Executable(); if err != nil { panic(err) }
    directory, err := os.Getwd(); if err != nil { panic(err) }
    mode, gate := os.Getenv("WINDOWS_MAIN_FIXTURE_MODE"), ""
    if mode != "" { gate = os.Args[3] } // synthetic build -o <unique gate> .
    race := "false"
    if info, ok := debug.ReadBuildInfo(); ok { for _, setting := range info.Settings { if setting.Key == "-race" { race = setting.Value } } }
    file, err := os.OpenFile(os.Getenv("WINDOWS_MAIN_FIXTURE_LOG"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600); if err != nil { panic(err) }
    err = json.NewEncoder(file).Encode(map[string]any{"Role":"child", "Executable":image, "Directory":directory, "Race":race, "PID":os.Getpid(), "Parent":os.Getppid(), "Mode":mode, "Gate":gate})
    closeErr := file.Close(); if err != nil { panic(err) }; if closeErr != nil { panic(closeErr) }
    if mode == "" { return }
    signal := func(name string) { if err := os.WriteFile(gate+"."+name, nil, 0600); err != nil { panic(err) } }
    wait := func(name string) {
        until := time.Now().Add(time.Minute)
        for time.Now().Before(until) {
            if _, err := os.Stat(gate+"."+name); err == nil { return } else if !os.IsNotExist(err) { panic(err) }
            time.Sleep(10*time.Millisecond)
        }
        os.Exit(70)
    }
    if mode == "hold-output" {
        child := exec.Command(image, os.Args[1:]...)
        for _, item := range os.Environ() { if len(item) < len("WINDOWS_MAIN_FIXTURE_MODE=") || item[:len("WINDOWS_MAIN_FIXTURE_MODE=")] != "WINDOWS_MAIN_FIXTURE_MODE=" { child.Env = append(child.Env, item) } }
        child.Env = append(child.Env, "WINDOWS_MAIN_FIXTURE_MODE=holder")
        child.Stdout, child.Stderr = os.Stdout, os.Stderr
        if err := child.Start(); err != nil { panic(err) }
    } else {
        signal("ready") // both log records are closed before the holder signals
    }
    wait("release")
    if mode == "holder" {
        wait("orphan")
        if _, err := os.Stdout.WriteString("held stdout"); err != nil { panic(err) }
        if _, err := os.Stderr.WriteString("held stderr"); err != nil { panic(err) }
        signal("held")
    }
    switch mode {
    case "fail": os.Exit(17)
    case "sleep", "holder": time.Sleep(30*time.Second); os.Exit(71)
    }
}
'@
    $mainSourcePath = Join-Path $mainRoot 'main.go'
    $invalidLine = ($mainSource -split '\n').Count + 1
    Set-Content -LiteralPath $mainSourcePath $mainSource
    $mainTest = @'
package cluster
import (
    "encoding/json"
    "os"
    "os/exec"
    "path/filepath"
    "testing"
)
func TestPreparedMain(t *testing.T) {
    image := os.Getenv("GOCLUSTER_TEST_MAIN_EXECUTABLE")
    if !filepath.IsAbs(image) { t.Fatalf("missing prepared main image: %q", image) }
    file, err := os.OpenFile(os.Getenv("WINDOWS_MAIN_FIXTURE_LOG"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600); if err != nil { t.Fatal(err) }
    err = json.NewEncoder(file).Encode(map[string]any{"Role":"parent", "Race":fixtureRace})
    closeErr := file.Close(); if err != nil { t.Fatal(err) }; if closeErr != nil { t.Fatal(closeErr) }
    if os.Getenv("WINDOWS_MAIN_FIXTURE_FAIL") == "1" { t.Fatal("requested main fixture test failure") }
    child := exec.CommandContext(t.Context(), image)
    child.Dir = t.TempDir()
    if output, err := child.CombinedOutput(); err != nil { t.Fatalf("main child: %v %s", err, output) }
}
'@
    Set-Content -LiteralPath (Join-Path $mainRoot 'internal/cluster/main_test.go') $mainTest
    Set-Content -LiteralPath (Join-Path $mainRoot 'internal/cluster/race_enabled.go') "//go:build race`n`npackage cluster`nconst fixtureRace = `"true`""
    Set-Content -LiteralPath (Join-Path $mainRoot 'internal/cluster/race_disabled.go') "//go:build !race`n`npackage cluster`nconst fixtureRace = `"false`""
    $mainKeys = @('GOCLUSTER_TEST_MAIN_EXECUTABLE', 'WINDOWS_MAIN_FIXTURE_LOG', 'WINDOWS_MAIN_FIXTURE_MODE', 'WINDOWS_MAIN_FIXTURE_FAIL')
    $mainSaved = @{}
    foreach ($key in $mainKeys) { $mainSaved[$key] = [pscustomobject]@{ Present=([Environment]::GetEnvironmentVariables('Process').Keys -icontains $key); Value=[Environment]::GetEnvironmentVariable($key, 'Process') } }
    $mainLog = Join-Path $mainRoot 'observations.jsonl'
    $mainImage = Join-Path $mainRoot '.tmp/windows-tests/dxcluster/internal/cluster/main/gocluster.exe'
    try {
        $env:WINDOWS_MAIN_FIXTURE_LOG = $mainLog
        [Environment]::SetEnvironmentVariable('WINDOWS_MAIN_FIXTURE_MODE', [NullString]::Value, 'Process')
        $env:WINDOWS_MAIN_FIXTURE_FAIL = '0'
        $preparation = (& $mainRunner -Packages ./internal/cluster -PrepareOnly 6>&1 | Out-String)
        Assert (Test-Path -LiteralPath $mainImage -PathType Leaf) 'Preparation omitted separately compiled main image.'
        Assert ($preparation.Contains($mainImage)) 'Preparation did not print the full main image path.'
        Assert (-not (Test-Path -LiteralPath $mainLog)) 'Preparation launched a test or main image.'
        foreach ($race in @($false, $false, $true)) {
            & $mainRunner -Packages ./internal/cluster -Run '^TestPreparedMain$' -RequireCases 'dxcluster/internal/cluster::TestPreparedMain' -Race:$race
        }
        $mainRows = @(Get-Content -LiteralPath $mainLog | ForEach-Object { $_ | ConvertFrom-Json })
        $children = @($mainRows | Where-Object Role -EQ 'child')
        Assert ($children.Count -eq 3) 'Separate main child did not execute in every ordinary/race-parent run.'
        foreach ($row in $children) {
            Assert ($row.Executable -eq $mainImage) "Separate main child changed image path: $($row.Executable)"
            Assert ($row.Directory -ne (Split-Path -Parent $mainImage)) 'Runtime working directory is not isolated from the stable image.'
            Assert ($row.Race -ceq 'false') 'Path repair changed plain main build mode.'
        }
        Assert (@($mainRows | Where-Object Role -EQ 'parent')[-1].Race -ceq 'true') 'Race-parent fixture did not actually run a race build.'
        $before = $mainRows.Count
        Add-Content -LiteralPath $mainSourcePath 'this is not valid Go source'
        try {
            Invoke-BrokenBuild $mainRunner @{ Packages = @('./internal/cluster') } 'dxcluster' $invalidLine
        } finally { Set-Content -LiteralPath $mainSourcePath $mainSource }
        Assert (@(Get-Content -LiteralPath $mainLog).Count -eq $before) 'Failed main build launched stale main or package image.'
        foreach ($prior in @(
            [pscustomobject]@{ Name='absent'; Present=$false; Value=$null },
            [pscustomobject]@{ Name='empty'; Present=$true; Value='' },
            [pscustomobject]@{ Name='poisoned'; Present=$true; Value='C:\unrelated\gocluster.exe' }
        )) {
            foreach ($outcome in @('prepare', 'success', 'build-failure', 'test-failure')) {
                [Environment]::SetEnvironmentVariable('GOCLUSTER_TEST_MAIN_EXECUTABLE', $(if ($prior.Present) { $prior.Value } else { [NullString]::Value }), 'Process')
                $env:WINDOWS_MAIN_FIXTURE_FAIL = if ($outcome -eq 'test-failure') { '1' } else { '0' }
                if ($outcome -eq 'build-failure') { Add-Content -LiteralPath $mainSourcePath 'invalid Go source' }
                try {
                    switch ($outcome) {
                        'prepare' { & $mainRunner -Packages ./internal/cluster -PrepareOnly }
                        'success' { & $mainRunner -Packages ./internal/cluster -Run '^TestPreparedMain$' }
                        'build-failure' {
                            Invoke-BrokenBuild $mainRunner @{ Packages = @('./internal/cluster'); Run = '^TestPreparedMain$' } 'dxcluster' $invalidLine
                        }
                        default {
                            $expected = 'Tests failed'
                            try { & $mainRunner -Packages ./internal/cluster -Run '^TestPreparedMain$'; throw 'Expected failure was not raised.' } catch {
                                Assert ($_.Exception.Message.Contains($expected)) "Wrong $outcome failure: $_"
                            }
                        }
                    }
                } finally { if ($outcome -eq 'build-failure') { Set-Content -LiteralPath $mainSourcePath $mainSource } }
                $present = [Environment]::GetEnvironmentVariables('Process').Keys -icontains 'GOCLUSTER_TEST_MAIN_EXECUTABLE'
                $value = [Environment]::GetEnvironmentVariable('GOCLUSTER_TEST_MAIN_EXECUTABLE', 'Process')
                Assert ($present -eq $prior.Present -and $value -ceq $prior.Value) "Main handoff leaked after $($prior.Name)/$outcome."
            }
        }
        $env:WINDOWS_MAIN_FIXTURE_FAIL = '0'
        $before = @(Get-Content -LiteralPath $mainLog).Count
        $mainLock = [IO.File]::Open((Join-Path $mainRoot '.tmp/windows-tests/runner.lock'), [IO.FileMode]::Open, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
        try {
            try { & $mainRunner -Packages ./internal/cluster -PrepareOnly; throw 'Held main runner lock was ignored.' } catch {
                Assert ($_.Exception.Message.Contains('Cannot acquire Windows test runner lock')) "Wrong shared-lock failure: $_"
            }
        } finally { $mainLock.Dispose() }
        Assert (@(Get-Content -LiteralPath $mainLog).Count -eq $before) 'Locked preparation launched a child.'
        foreach ($leaf in @($false, $true)) {
            & $mainRunner -Packages ./internal/cluster -PrepareOnly
            $outside = Join-Path $mainRoot "external-$leaf"
            $null = [IO.Directory]::CreateDirectory($outside)
            $sentinel = Join-Path $outside 'gocluster.exe'
            Set-Content -LiteralPath $sentinel 'KEEP' -NoNewline
            Remove-Item -LiteralPath $mainImage
            $link = if ($leaf) { $mainImage } else { Split-Path -Parent $mainImage }
            if (-not $leaf) { [IO.Directory]::Delete($link) }
            & cmd /c mklink /J $link $outside | Out-Null
            Assert ($LASTEXITCODE -eq 0) 'Could not create controlled main output junction.'
            try {
                try { & $mainRunner -Packages ./internal/cluster -PrepareOnly; throw 'Main output junction was accepted.' } catch {
                    Assert ($_.Exception.Message.Contains('junction or symlink')) "Wrong output-junction failure: $_"
                }
                Assert ((Get-Content -LiteralPath $sentinel -Raw) -ceq 'KEEP') 'Main build changed the external sentinel.'
                Assert (@(Get-Content -LiteralPath $mainLog).Count -eq $before) 'Redirected preparation launched a child.'
            } finally { [IO.Directory]::Delete($link) }
        }
        & $mainRunner -Packages ./internal/cluster -PrepareOnly
        # Invoke the actual private build function with a short deadline and a
        # real network-free native image standing in for a stalled compiler.
        $buildAst = [Management.Automation.Language.Parser]::ParseFile($mainRunner, [ref]$null, [ref]$null)
        $buildDefinition = $buildAst.Find({ param($node) $node -is [Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -eq 'Invoke-MainTestBuild' }, $true)
        Assert ($null -ne $buildDefinition) 'Missing bounded main-build owner.'
        Assert ($buildDefinition.Parameters[-1].DefaultValue.Value -eq 120000) 'Main build no longer defaults to two minutes.'
        # The readiness hook reschedules the live timer. Check its original
        # wiring independently so an unarmed production source cannot pass.
        $timers = @($buildDefinition.FindAll({
            param($node)
            $node -is [Management.Automation.Language.AssignmentStatementAst] -and
                $node.Left.Extent.Text -eq '$deadline'
        }, $true))
        Assert ($timers.Count -eq 1 -and
            $timers[0].Right.Extent.Text -eq '[Threading.CancellationTokenSource]::new($TimeoutMilliseconds)') 'Main build must arm the selected timeout at creation.'
        # Insert a single test-only readiness hook after both pipe readers
        # start. The original wait, cancellation, exception and cleanup paths
        # must themselves detect the fault and retire the compiler.
        $body = $buildDefinition.Extent.Text
        $anchor = '$stderr = $process.StandardError.ReadToEndAsync($deadline.Token)'
        Assert ($body.Contains($anchor) -and $body.IndexOf($anchor) -eq $body.LastIndexOf($anchor)) 'Build reader instrumentation point changed.'
        $hook = 'Start-CompilerFault $process $deadline $stdout $stderr $Image $fault'
        . ([scriptblock]::Create($body.Replace($anchor, $anchor + "`n" + $hook)))
        foreach ($mode in @('sleep', 'fail', 'success', 'hold-output')) {
            $env:WINDOWS_MAIN_FIXTURE_MODE = $mode
            $fault = [pscustomobject]@{
                Mode=$mode; Before=@(Get-Content -LiteralPath $mainLog).Count
                Root=$null; Holder=$null; Armed=$false
            }
            try {
                $failure = $null
                try { Invoke-MainTestBuild $mainImage $mainRoot (Join-Path $mainRoot "gate-$mode") }
                catch { $failure = $_.Exception.Message }
                if ($mode -eq 'success') {
                    Assert ($null -eq $failure) "Successful compiler failed: $failure"
                } elseif ($mode -eq 'fail') {
                    Assert ($failure -like '*Main test build failed (exit 17)*') "Wrong compiler failure: $failure"
                } else {
                    Assert ($fault.Armed -and $failure -like '*Main test build timed out*') "Wrong $mode build-owner failure: $failure"
                }
                Assert ($null -ne $fault.Root -and $fault.Root.HasExited) 'Owned compiler image remained live after build return.'
                if ($mode -eq 'sleep') {
                    Assert ($fault.Root.ExitCode -notin @(0, 70, 71)) 'Stall ended without compiler cancellation.'
                }
                if ($mode -eq 'hold-output') {
                    Assert (-not $fault.Holder.HasExited) 'Output-holding descendant was not live across cancellation.'
                }
            } finally {
                # Never reacquire a PID after exit. These handles were pinned
                # while both unique images were still waiting for release.
                foreach ($owned in @($fault.Holder, $fault.Root)) {
                    if ($null -eq $owned) { continue }
                    try {
                        if (-not $owned.HasExited) { $owned.Kill() }
                        Assert ($owned.WaitForExit(10000)) "Compiler fixture process $($owned.Id) failed to retire."
                    } finally { $owned.Dispose() }
                }
            }
        }
        Write-Host 'PASS: separately compiled main preparation, repeated images, plain child/race parent, stale build refusal, handoff restoration, lock/reparse refusal and build-owner retirement.'
        $env:WINDOWS_MAIN_FIXTURE_MODE = ''
        . "$PSScriptRoot/test-cluster-progress.ps1"
        Invoke-ClusterProgressFixtures $mainRoot
        Test-ClusterReceipts
    } finally {
        foreach ($key in $mainKeys) {
            $prior = $mainSaved[$key]
            [Environment]::SetEnvironmentVariable($key, $(if ($prior.Present) { $prior.Value } else { [NullString]::Value }), 'Process')
        }
    }
}

try {
    $null = [IO.Directory]::CreateDirectory((Join-Path $fixtureRoot 'scripts'))
    $runner = Join-Path $fixtureRoot 'scripts/test-windows.ps1'
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'test-windows.ps1') -Destination $runner
    Copy-Item -LiteralPath "$PSScriptRoot/ClusterJob.cs","$PSScriptRoot/ClusterEvents.cs" -Destination "$fixtureRoot/scripts"
    Set-Content -LiteralPath (Join-Path $fixtureRoot 'go.mod') "module runnerfixture`n`ngo 1.27.1"
    $source = @'
package fixture

import (
    "encoding/json"
    "flag"
    "fmt"
    "os"
    "os/exec"
    "testing"
)

func observe(t *testing.T, role string) {
    t.Helper()
    executable, err := os.Executable()
    if err != nil { t.Fatal(err) }
    directory, err := os.Getwd()
    if err != nil { t.Fatal(err) }
    file, err := os.OpenFile(os.Getenv("WINDOWS_TEST_FIXTURE_LOG"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
    if err != nil { t.Fatal(err) }
    err = json.NewEncoder(file).Encode(map[string]string{
        "Executable": executable, "Directory": directory, "Role": role, "Path": os.Getenv("PATH"),
        "PowerShell": os.Getenv("GOCLUSTER_TEST_POWERSHELL"),
        "Race": fixtureRace, "Timeout": flag.Lookup("test.timeout").Value.String(), "Count": flag.Lookup("test.count").Value.String(),
    })
    closeErr := file.Close()
    if err != nil { t.Fatal(err) }
    if closeErr != nil { t.Fatal(closeErr) }
}

func TestRunner(t *testing.T) {
    observe(t, "parent")
    if os.Getenv("WINDOWS_TEST_FIXTURE_FAIL") == "1" { t.Fatal("requested fixture failure") }
    child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRunnerChild$", "-test.timeout=10s")
    child.Env = append(os.Environ(), "WINDOWS_TEST_FIXTURE_CHILD=1")
    if output, err := child.CombinedOutput(); err != nil { t.Fatalf("child: %v %s", err, output) }
}

func TestRunnerChild(t *testing.T) {
    if os.Getenv("WINDOWS_TEST_FIXTURE_CHILD") != "1" { t.Skip("subprocess only") }
    observe(t, "child")
}

func TestExcludedByFilter(t *testing.T) { t.Fatal("test name filter was not applied") }
func TestExitZero(t *testing.T) { os.Exit(0) }
func TestNested(t *testing.T) { t.Run("leaf", func(t *testing.T) {}) }
func TestSkip(t *testing.T) { t.Skip("fixture prerequisite absent") }
func TestSpoof(t *testing.T) {
    child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSpoofChild$", "-test.timeout=10s")
    child.Env = append(os.Environ(), "WINDOWS_TEST_FIXTURE_CHILD=1")
    output, err := child.CombinedOutput(); if err != nil { t.Fatal(err) }; fmt.Print(string(output))
}
func TestSpoofChild(t *testing.T) {
    if os.Getenv("WINDOWS_TEST_FIXTURE_CHILD") != "1" { t.Skip("subprocess only") }
    fmt.Print("=== RUN   TestSpoof/missing\n--- PASS: TestSpoof/missing (0.00s)\n")
}
'@
    foreach ($relative in @('', 'a/same', 'b/same')) {
        $directory = if ($relative) { Join-Path $fixtureRoot $relative } else { $fixtureRoot }
        $null = [IO.Directory]::CreateDirectory($directory)
        Set-Content -LiteralPath (Join-Path $directory 'runner_test.go') $source
        Set-Content -LiteralPath (Join-Path $directory 'race_enabled.go') "//go:build race`n`npackage fixture`nconst fixtureRace = `"true`""
        Set-Content -LiteralPath (Join-Path $directory 'race_disabled.go') "//go:build !race`n`npackage fixture`nconst fixtureRace = `"false`""
    }
    $null = [IO.Directory]::CreateDirectory((Join-Path $fixtureRoot 'empty'))
    Set-Content -LiteralPath (Join-Path $fixtureRoot 'empty/empty.go') 'package empty'
    Add-Content -LiteralPath (Join-Path $fixtureRoot 'runner_test.go') 'func TestRootOnly(t *testing.T) {}'
    $env:WINDOWS_TEST_FIXTURE_LOG = Join-Path $fixtureRoot 'observations.jsonl'
    $env:WINDOWS_TEST_FIXTURE_FAIL = '0'

    & $runner -PrepareOnly
    Assert (-not (Test-Path -LiteralPath $env:WINDOWS_TEST_FIXTURE_LOG)) 'Prepare-only ran tests.'
    $binaryRoot = Join-Path $fixtureRoot '.tmp/windows-tests/runnerfixture'
    Assert (Test-Path -LiteralPath (Join-Path $binaryRoot 'package.test.exe')) 'Root binary missing.'
    Assert (-not (Test-Path -LiteralPath (Join-Path $binaryRoot 'empty/package.test.exe'))) 'Empty package produced a binary.'
    $passed++

    & $runner -Run '^TestRunner$' -Timeout 30s
    & $runner -Run '^TestRunner$' -Timeout 30s
    $observations = Read-Observations
    Assert ($observations.Count -eq 12) 'Repeated runs did not execute all parents and children.'
    $goroot = & go env GOROOT
    if ($LASTEXITCODE -ne 0) { throw 'Fixture go env failed.' }
    foreach ($relative in @('', 'a/same', 'b/same')) {
        $directory = if ($relative) { Join-Path $fixtureRoot $relative } else { $fixtureRoot }
        $binaryDirectory = if ($relative) { Join-Path $binaryRoot $relative } else { $binaryRoot }
        $expectedBinary = Join-Path $binaryDirectory 'package.test.exe'
        $matching = @($observations | Where-Object Directory -EQ $directory)
        Assert ($matching.Count -eq 4) "Working directory mismatch: $directory"
        foreach ($observation in $matching) {
            Assert ($observation.Executable -eq $expectedBinary) "Wrong executable path: $($observation.Executable)"
            Assert ($observation.Path.StartsWith((Join-Path $goroot 'bin') + ';', [StringComparison]::OrdinalIgnoreCase)) 'Toolchain PATH mismatch.'
            Assert ($observation.PowerShell -eq [Environment]::ProcessPath) 'Runner PowerShell identity was not forwarded to the actual parent/child.'
            Assert ($observation.Race -eq 'false' -and $observation.Count -eq '1') 'Ordinary build or test count mismatch.'
            if ($observation.Role -eq 'parent') { Assert ($observation.Timeout -eq '30s') 'Timeout was not forwarded.' }
        }
        Assert (@($matching | Where-Object Role -EQ 'child').Count -eq 2) 'Child path was not observed twice.'
    }
    Assert ($env:PATH -ceq $originalPath -and (Get-Location).Path -eq $originalLocation) 'Caller state changed after success.'
    $passed++

    & $runner -Packages '.' -Race -Run '^TestRunner$' -Timeout 30s
    $observations = Read-Observations
    Assert ($observations.Count -eq 14 -and $observations[-1].Executable -eq (Join-Path $binaryRoot 'package.test.exe')) 'Race mode changed executable path.'
    Assert ($observations[-1].Race -eq 'true' -and $observations[-2].Race -eq 'true') 'Race mode did not enable the detector.'
    $passed++

    & $runner -Run '^TestRootOnly$' -RequireCases 'runnerfixture::TestRootOnly'
    # Exact leaf evidence comes from the same compiled binary, not -list.
    & $runner -Packages '.' -Run '^TestNested$/^leaf$' -RequireCases 'runnerfixture::TestNested/leaf'
    Invoke-FixtureFailure 'Slash-qualified filters require' @{ Packages = @('.'); Run = '^TestNested$/missing' }
    Invoke-FixtureFailure 'Required case did not RUN then PASS' @{ Packages = @('.'); Run = '^TestNested$/missing'; RequireCases = @('runnerfixture::TestNested/missing') }
    Invoke-FixtureFailure 'Required case did not RUN then PASS' @{ Packages = @('.'); Run = '^TestNested$/^leaf$'; RequireCases = @('runnerfixture::TestNested/LEAF') }
    Invoke-FixtureFailure 'Filtered execution passed no cases' @{ Packages = @('.'); Run = '^TestDoesNotExist$' }
    Invoke-FixtureFailure 'Filtered execution passed no cases' @{ Packages = @('.'); Run = '^TestSkip$' }
    Invoke-FixtureFailure 'Required case did not RUN then PASS' @{ Packages = @('.'); Run = '^(TestNested|TestSkip)$'; RequireCases = @('runnerfixture::TestSkip') }
    Invoke-FixtureFailure 'Required case did not RUN then PASS' @{ Packages = @('.'); Run = '^TestSpoof$'; RequireCases = @('runnerfixture::TestSpoof/missing') }
    $passed++
    foreach ($relative in @('third_party/go-sqlite3', 'third_party/go-sqlite3/qualification', 'third_party/paho.mqtt.golang')) {
        $directory = Join-Path $fixtureRoot $relative
        $null = [IO.Directory]::CreateDirectory($directory)
        Set-Content -LiteralPath (Join-Path $directory 'go.mod') "module nestedfixture/$($relative.Split('/')[-1])`n`ngo 1.27.1"
        Set-Content -LiteralPath (Join-Path $directory 'tag_test.go') "//go:build runner_tag`n`npackage fixture`nimport `"testing`"`nfunc TestTagged(t *testing.T) {}"
        & $runner -ModuleRoot $relative -Tags runner_tag -Packages '.' -Run '^TestTagged$' -RequireCases "nestedfixture/$($relative.Split('/')[-1])::TestTagged"
    }
    $passed++

    $env:WINDOWS_TEST_FIXTURE_FAIL = '1'
    Invoke-FixtureFailure 'Tests failed: runnerfixture' @{ Packages = @('.'); Run = '^TestRunner$' }
    $env:WINDOWS_TEST_FIXTURE_FAIL = '0'
    Assert ((Read-Observations).Count -eq 15) 'Expected failing test was not executed.'
    Assert ($env:PATH -ceq $originalPath -and (Get-Location).Path -eq $originalLocation) 'Caller state changed after test failure.'
    $passed++

    Invoke-FixtureFailure 'Tests failed: runnerfixture' @{ Packages = @('.'); Run = '^TestExitZero$' }
    Assert ((Read-Observations).Count -eq 15) 'Exit-zero fixture ran unrelated tests.'
    $passed++

    $invalidSource = Join-Path $fixtureRoot 'broken.go'
    Set-Content -LiteralPath $invalidSource "package fixture`nvar broken = missingIdentifier"
    Invoke-BrokenBuild $runner @{ Packages = @('.'); Run = '^TestRunner$' } 'runnerfixture'
    Assert ((Read-Observations).Count -eq 15) 'Build failure executed a stale binary.'
    Remove-Item -LiteralPath $invalidSource
    & $runner -Packages '.' -PrepareOnly
    $passed++

    $invalidEmptySource = Join-Path $fixtureRoot 'empty/broken.go'
    Set-Content -LiteralPath $invalidEmptySource "package empty`nvar broken = missingIdentifier"
    Invoke-BrokenBuild $runner @{ Packages = @('./empty') } 'runnerfixture/empty'
    Remove-Item -LiteralPath $invalidEmptySource
    $passed++

    $heldLock = [IO.File]::Open((Join-Path $fixtureRoot '.tmp/windows-tests/runner.lock'), [IO.FileMode]::Open, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
    try { Invoke-FixtureFailure 'Cannot acquire Windows test runner lock' } finally { $heldLock.Dispose() }
    Assert ((Read-Observations).Count -eq 15) 'Concurrent invocation ran tests.'
    $passed++

    Invoke-FixtureFailure 'External package is not supported' @{ Packages = @('fmt') }
    Invoke-FixtureFailure 'go list failed' @{ Packages = @('./missing') }
    $passed++

    # Tool faults must not be hidden by a succeeding process or output pipeline.
    $nativeGoCommand = Get-Command go.exe -CommandType Application -All -ErrorAction Stop |
        Select-Object -First 1
    $nativeGo = $nativeGoCommand.Source
    if ([string]::IsNullOrWhiteSpace($nativeGo) -or -not (Test-Path -LiteralPath $nativeGo -PathType Leaf)) {
        throw 'Could not resolve one Go executable for fault-injection fixtures.'
    }
    try {
        function go {
            if ($args[0] -eq 'tool') {
                $global:LASTEXITCODE = 0
                'not-json'
            } else { & $nativeGo @args }
        }
        Invoke-FixtureFailure 'Malformed test event stream' @{ Packages = @('.'); Run = '^TestNested$' }
        function go {
            if ($args[0] -eq 'tool') {
                $global:LASTEXITCODE = 0
                '{"Action":"start","Package":["runnerfixture"]}'
                '{"Action":"run","Package":["runnerfixture"],"Test":"TestNested"}'
                '{"Action":"pass","Package":["runnerfixture"],"Test":"TestNested"}'
                '{"Action":"pass","Package":["runnerfixture"]}'
            } else { & $nativeGo @args }
        }
        Invoke-FixtureFailure 'Malformed test event identity or action' @{ Packages = @('.'); Run = '^TestNested$'; RequireCases = @('runnerfixture::TestNested') }
        function go {
            if ($args[0] -eq 'tool') {
                $global:LASTEXITCODE = 9
            } else { & $nativeGo @args }
        }
        Invoke-FixtureFailure 'Tests failed: runnerfixture (exit 9)' @{ Packages = @('.'); Run = '^TestNested$' }
    } finally { Remove-Item Function:go }
    Invoke-FixtureFailure 'Filtered execution passed no cases' @{ Packages = @('./empty'); Run = '^TestMissing$' }
    $passed++

    # Refuse output redirection through a junction before replacing anything.
    $packageDirectory = Join-Path $binaryRoot 'a/same'
    $sentinel = Join-Path $fixtureRoot 'sentinel'
    $null = [IO.Directory]::CreateDirectory($sentinel)
    Set-Content -LiteralPath (Join-Path $sentinel 'package.test.exe') 'KEEP'
    Remove-Item -LiteralPath (Join-Path $packageDirectory 'package.test.exe')
    Remove-Item -LiteralPath $packageDirectory
    $null = New-Item -ItemType Junction -Path $packageDirectory -Target $sentinel
    try {
        Invoke-FixtureFailure 'junction or symlink' @{ Packages = @('./a/same'); PrepareOnly = $true }
        Assert ((Get-Content -LiteralPath (Join-Path $sentinel 'package.test.exe')) -eq 'KEEP') 'Junction target was replaced.'
    } finally {
        # Remove the junction itself, never recurse through its target.
        [IO.Directory]::Delete($packageDirectory)
    }
    $passed++
    $modulePath = Join-Path $fixtureRoot 'third_party/paho.mqtt.golang'
    Remove-Item -LiteralPath (Join-Path $modulePath 'go.mod'), (Join-Path $modulePath 'tag_test.go')
    [IO.Directory]::Delete($modulePath)
    $null = New-Item -ItemType Junction -Path $modulePath -Target $sentinel
    try { Invoke-FixtureFailure 'junction or symlink' @{ ModuleRoot = 'third_party/paho.mqtt.golang'; PrepareOnly = $true } }
    finally { [IO.Directory]::Delete($modulePath) }
    $passed++

    $identityKey = 'GOCLUSTER_TEST_POWERSHELL'
    foreach ($prior in @(
        @{ Present = $false; Value = $null; Name = 'absent'; Key = $identityKey },
        @{ Present = $true; Value = ''; Name = 'empty'; Key = $identityKey },
        @{ Present = $true; Value = 'parent identity must not select the test image'; Name = 'nonempty'; Key = $identityKey },
        @{ Present = $true; Value = ''; Name = 'lowercase-empty'; Key = 'gocluster_test_powershell' },
        @{ Present = $true; Value = 'lowercase parent identity must not select the test image'; Name = 'lowercase-nonempty'; Key = 'gocluster_test_powershell' },
        @{ Present = $true; Value = ''; Name = 'mixed-case-empty'; Key = 'GoCluster_Test_PowerShell' },
        @{ Present = $true; Value = 'mixed-case parent identity must not select the test image'; Name = 'mixed-case-nonempty'; Key = 'GoCluster_Test_PowerShell' }
    )) {
        foreach ($outcome in @('success', 'prepare', 'early-failure', 'build-failure', 'test-failure')) {
            # Establish each spelling afresh without requiring the runner to preserve casing.
            [Environment]::SetEnvironmentVariable($identityKey, [NullString]::Value, 'Process')
            if ($prior.Present) {
                [Environment]::SetEnvironmentVariable($prior.Key, $prior.Value, 'Process')
            }
            $environmentKeys = [Environment]::GetEnvironmentVariables('Process').Keys
            Assert (($environmentKeys -icontains $identityKey) -eq $prior.Present) "Could not establish $($prior.Name) identity state."
            if ($prior.Present) {
                Assert ($environmentKeys -ccontains $prior.Key) "Could not establish exact '$($prior.Key)' identity spelling."
            }
            Assert ([Environment]::GetEnvironmentVariable($identityKey, 'Process') -ceq $prior.Value) "Could not establish $($prior.Name) identity value."
            $beforeCount = (Read-Observations).Count
            switch ($outcome) {
                'success' { & $runner -Packages '.' -Run '^TestRunner$' -Timeout 30s }
                'prepare' { & $runner -Packages '.' -PrepareOnly }
                'early-failure' { Invoke-FixtureFailure 'go list failed' @{ Packages = @('./missing') } }
                'build-failure' {
                    Set-Content -LiteralPath $invalidSource "package fixture`nvar broken = missingIdentifier"
                    try { Invoke-BrokenBuild $runner @{ Packages = @('.'); Run = '^TestRunner$' } 'runnerfixture' }
                    finally { Remove-Item -LiteralPath $invalidSource }
                }
                'test-failure' {
                    $env:WINDOWS_TEST_FIXTURE_FAIL = '1'
                    try { Invoke-FixtureFailure 'Tests failed: runnerfixture' @{ Packages = @('.'); Run = '^TestRunner$' } }
                    finally { $env:WINDOWS_TEST_FIXTURE_FAIL = '0' }
                }
            }
            $present = [Environment]::GetEnvironmentVariables('Process').Keys -icontains $identityKey
            $value = [Environment]::GetEnvironmentVariable($identityKey, 'Process')
            Assert ($present -eq $prior.Present -and $value -ceq $prior.Value) "Identity state leaked after $($prior.Name)/$outcome."
            Assert ($env:PATH -ceq $originalPath -and (Get-Location).Path -eq $originalLocation) "Caller state leaked after $($prior.Name)/$outcome."
            if ($outcome -in @('success', 'test-failure')) {
                $newRows = @(Read-Observations | Select-Object -Skip $beforeCount)
                $expectedCount = if ($outcome -eq 'success') { 2 } else { 1 }
                Assert ($newRows.Count -eq $expectedCount) "Identity case did not execute its actual fixture: $($prior.Name)/$outcome."
                foreach ($row in $newRows) {
                    Assert ($row.PowerShell -ceq [Environment]::ProcessPath) 'Poisoned prior identity selected the child PowerShell.'
                }
            } else {
                Assert ((Read-Observations).Count -eq $beforeCount) 'Preparation/failure ran an unexpected test executable.'
            }
            Write-Host "PASS: PowerShell identity $($prior.Name)/$outcome in the same caller process."
            $passed++
        }
    }
    Invoke-MainExecutableFixtures $fixtureRoot (Join-Path $PSScriptRoot 'test-windows.ps1')
    $passed++
} finally {
    foreach ($name in $savedEnvironment.Keys) {
        [Environment]::SetEnvironmentVariable($name, $(if ($null -eq $savedEnvironment[$name]) { [NullString]::Value } else { $savedEnvironment[$name] }), 'Process')
    }
    $env:PATH = $originalPath
    Set-Location -LiteralPath $originalLocation
    $resolvedFixture = [IO.Path]::GetFullPath($fixtureRoot)
    $allowedRoot = [IO.Path]::GetFullPath((Join-Path $repoRoot '.tmp')) + [IO.Path]::DirectorySeparatorChar
    if (-not $resolvedFixture.StartsWith($allowedRoot, [StringComparison]::OrdinalIgnoreCase)) {
        throw "Refusing fixture cleanup outside .tmp: $resolvedFixture"
    }
    if (Test-Path -LiteralPath $resolvedFixture) {
        # Retry brief Windows executable locks, but still fail on persistent cleanup errors.
        for ($attempt = 0; $attempt -lt 20; $attempt++) {
            try {
                Remove-Item -LiteralPath $resolvedFixture -Recurse -Force
                break
            } catch [IO.IOException], [UnauthorizedAccessException] {
                if ($attempt -eq 19) { throw }
                Start-Sleep -Milliseconds 100
            }
        }
    }
}
Write-Host "PASS: $passed Windows test runner fixture groups."
