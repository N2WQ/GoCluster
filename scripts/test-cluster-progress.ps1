# Called last inside the disposable dxcluster project. No sockets or external
# services. Owner-loss deliberately leaves only this project's lease dirty.
function Invoke-ClusterProgressFixtures([string]$Root) {
    $saved = @{}
    try {
        foreach ($key in 'GOFLAGS', 'CCV2_PACED_QUAL', 'GOCLUSTER_CUSTOMSCP_FIXTURE', 'GOCLUSTER_FCC_RUNTIME_PROFILE',
            'GOCLUSTER_PATH_SHARDING_CAMPAIGN', 'GOCLUSTER_PATH_SHARDING_PROFILE', 'GOCLUSTER_PATH_SHARDING_SOAK',
            'GOCLUSTER_PC92_Q4_PROFILE', 'GOCLUSTER_PC92_RUNTIME_PROFILE', 'GOCLUSTER_PSKR_ZERO_EXPORT') {
            $saved[$key] = [Environment]::GetEnvironmentVariable($key, 'Process')
            [Environment]::SetEnvironmentVariable($key, [NullString]::Value, 'Process')
        }
        # A nonempty value overrides any tags persisted by go env -w.
        $env:GOFLAGS = '-buildvcs=false'
        Test-ClusterProgressProject $Root
    } finally {
        foreach ($key in $saved.Keys) {
            $prior = $saved[$key]
            if ($null -eq $prior) { $prior = [NullString]::Value }
            [Environment]::SetEnvironmentVariable($key, $prior, 'Process')
        }
    }
}

function Test-ClusterProgressProject([string]$Root) {
    $runner = Join-Path $Root 'scripts/test-windows.ps1'
    $directory = Join-Path $Root 'internal/cluster'
    $binary = Join-Path $Root '.tmp/windows-tests/dxcluster/internal/cluster/package.test.exe'
    $lockPath = Join-Path $Root '.tmp/windows-tests/runner.lock'
    $modePath = Join-Path $directory 'mode'
    $report = Join-Path $directory 'timeout'
    $testSource = @'
package cluster

import (
    "flag"
    "fmt"
    "os"
    "os/exec"
    "syscall"
    "testing"
    "time"
)

func signal(name, data string) {
    if err := os.WriteFile(name+".new", []byte(data), 0600); err != nil { panic(err) }
    if err := os.Rename(name+".new", name); err != nil { panic(err) }
}

func TestMain(m *testing.M) {
    if len(os.Args) != 3 || os.Args[1] != "holder" { os.Exit(m.Run()) }
    // Pin the real parent before authorizing its exit. Prove that this exact
    // child can still write to both inherited streams after that exit.
    parent, err := syscall.OpenProcess(syscall.SYNCHRONIZE, false, uint32(os.Getppid()))
    if err != nil { panic(err) }
    key := os.Args[2]
    signal(key+".live", fmt.Sprintf("%d %d", os.Getppid(), os.Getpid()))
    status, err := syscall.WaitForSingleObject(parent, 60000)
    if status != syscall.WAIT_OBJECT_0 || err != nil { panic("parent did not exit") }
    if err := syscall.CloseHandle(parent); err != nil { panic(err) }
    if _, err := fmt.Println("held stdout"); err != nil { panic(err) }
    if _, err := fmt.Fprintln(os.Stderr, "held stderr"); err != nil { panic(err) }
    signal(key+".held", "held")
    time.Sleep(time.Minute)
    os.Exit(72)
}

func TestReady(t *testing.T) {
    signal("timeout", flag.Lookup("test.timeout").Value.String())
    input, err := os.ReadFile("mode")
    if err != nil { t.Fatal(err) }
    mode := string(input)
    if mode == "hold" || mode == "loss" {
        child := exec.Command(os.Args[0], "holder", mode)
        child.Stdout, child.Stderr = os.Stdout, os.Stderr
        if err := child.Start(); err != nil { t.Fatal(err) }
        if mode == "loss" { time.Sleep(time.Minute); t.Fatal("owner never interrupted") }
        until := time.Now().Add(time.Minute)
        for {
            if _, err := os.Stat(mode+".live"); err == nil { return }
            if time.Now().After(until) { t.Fatal("holder failed to start") }
            time.Sleep(10 * time.Millisecond)
        }
    }
}

func TestFault(t *testing.T) {
    input, err := os.ReadFile("mode")
    if err != nil { t.Fatal(err) }
    mode := string(input)
    switch mode {
    case "success":
    case "failure":
        t.Fatal("real progress fixture test failed")
    case "skip":
        t.Skip("required leaf")
    case "early":
        // os.Exit(0) would panic under -test.paniconexit0. This is a real
        // clean process exit after TestReady but before the harness PASS.
        syscall.Exit(0)
    case "silent":
        fmt.Println("entering silence")
        time.Sleep(time.Minute)
    case "chatter":
        for i := 0; i < 3000; i++ {
            fmt.Println("chatter", i)
            time.Sleep(20 * time.Millisecond)
        }
    case "hold": // The root exits after both cases, leaving its inherited pipes open.
    default:
        t.Fatalf("unknown progress fixture %q", mode)
    }
}
'@
    Set-Content -LiteralPath (Join-Path $directory 'main_test.go') -Value $testSource
    $package = 'dxcluster/internal/cluster'
    function Invoke-ProgressSelection($Mode, $Options, $ExpectedTimeout, $ExpectedError) {
        [IO.File]::WriteAllText($modePath, $Mode)
        [IO.File]::Delete($report)
        $failure = $null
        $transcript = [Text.StringBuilder]::new()
        try {
            & $runner -Packages ./internal/cluster @Options 6>&1 | ForEach-Object {
                $null = $transcript.AppendLine($_.ToString())
            }
        }
        catch { $failure = $_.Exception.Message }
        Write-Host $transcript.ToString() -NoNewline
        if ($Mode -eq 'failure') {
            Assert ($transcript.ToString().Contains('real progress fixture test failed')) 'Lost genuine failure diagnostics.'
        }
        if ($ExpectedError) {
            Assert ($failure -and $failure.Contains($ExpectedError)) "Wrong $Mode failure: $failure"
        } else {
            Assert ($null -eq $failure) "Unexpected $Mode failure: $failure"
        }
        Assert ([IO.File]::ReadAllText($report) -ceq $ExpectedTimeout) "Wrong timeout for $Mode $($Options.Keys)."
    }

    Invoke-ProgressSelection 'success' @{ Timeout='10m' } '10m0s' ''
    Invoke-ProgressSelection 'success' @{ Timeout='0' } '0s' ''
    Invoke-ProgressSelection 'success' @{ Run='^TestReady$' } '10m0s' ''
    Invoke-ProgressSelection 'success' @{ Tags='progressfixture' } '10m0s' ''
    $env:GOFLAGS = '-tags=progressfixture'
    Invoke-ProgressSelection 'success' @{} '10m0s' ''
    $env:GOFLAGS = '-buildvcs=false'
    $env:GOCLUSTER_FCC_RUNTIME_PROFILE = '1'
    Invoke-ProgressSelection 'success' @{} '10m0s' ''
    [Environment]::SetEnvironmentVariable('GOCLUSTER_FCC_RUNTIME_PROFILE', [NullString]::Value, 'Process')
    Invoke-ProgressSelection 'success' @{ Race=$true } '20m0s' ''
    $missing = 'Required case did not RUN then PASS'
    Invoke-ProgressSelection 'skip' @{ RequireCases="${package}::TestFault" } '20m0s' $missing
    Invoke-ProgressSelection 'success' @{ RequireCases="${package}::TestAbsent" } '20m0s' $missing
    Invoke-ProgressSelection 'early' @{} '20m0s' 'Incomplete cluster test run'
    Invoke-ProgressSelection 'failure' @{} '20m0s' 'Cluster tool exited with status'
    Invoke-ProgressSelection 'success' @{ RequireCases="${package}::TestFault" } '20m0s' ''

    # Use the same prepared image and converter. The first completed case
    # starts a fresh idle interval. Startup failure or a different cancellation
    # cannot qualify as an idle timeout during the fault.
    $go = (Get-Command go -CommandType Application).Source
    $arguments = @('tool', 'test2json', '-t', '-p', $package, $binary,
        '-test.v=test2json', '-test.paniconexit0', '-test.count=1', '-test.timeout=1m')
    foreach ($mode in 'silent', 'chatter', 'hold') {
        [IO.File]::WriteAllText($modePath, $mode)
        $lease = [IO.File]::Open($lockPath, 'Open', 'ReadWrite', 'None')
        try {
            Assert ($lease.Length -eq 0) 'Previous controlled failure left an unconfirmed lease.'
            $events = [GoCluster.WindowsTests.ClusterEvents]::new(30000, 5000, 50000)
            $failure = $null
            try { [GoCluster.WindowsTests.ClusterJob]::Run($go, $arguments, $directory, $events, $lease) }
            catch { $failure = $_.Exception.Message }
            Assert ($failure -and $failure.Contains('Cluster progress expired')) "Wrong $mode expiry: $failure"
            Assert ($lease.Length -eq 0) "Missing retirement proof after $mode."
            Assert ($events.Passed -ccontains 'TestReady') "Missing ready case before $mode."
            switch ($mode) {
                'silent' { Assert ($events.Output.Contains('entering silence')) 'Silent case did not enter.' }
                'chatter' { Assert ($events.Output.Contains('chatter 2')) 'Repeated output was never observed.' }
                'hold' {
                    Assert ($events.Passed -ccontains 'TestFault') 'Root did not finish its final case.'
                    Assert ([IO.File]::Exists((Join-Path $directory 'hold.held'))) 'No post-exit holder witness.'
                    Assert ($events.Output.Contains('held stdout') -and $events.Output.Contains('held stderr')) 'Inherited streams did not reach the monitor.'
                }
            }
        } finally { $lease.Dispose() }
    }
    Invoke-ProgressSelection 'success' @{} '20m0s' ''

    # Exercise an unconfirmed retirement with the supervisor still alive.
    # Inject the error only after real retirement in this disposable project.
    # Both the original test failure and the refusal to reuse must survive.
    $source = [IO.File]::ReadAllText((Join-Path $Root 'scripts/ClusterJob.cs')) + "`n" +
        [IO.File]::ReadAllText((Join-Path $Root 'scripts/ClusterEvents.cs'))
    $source = $source.Replace('namespace GoCluster.WindowsTests', 'namespace GoCluster.RetirementFault')
    $signature = 'static void Retire(IntPtr job, IntPtr process) {'
    Assert ($source.Split($signature, [StringSplitOptions]::None).Length -eq 2) 'Missing unique retirement method.'
    $fault = @'
static void Retire(IntPtr job, IntPtr process) {
    RealRetire(job, process);
    throw new IOException("injected retirement uncertainty");
}
static void RealRetire(IntPtr job, IntPtr process) {
'@
    Add-Type -TypeDefinition ($source.Replace($signature, $fault))
    [IO.File]::WriteAllText($modePath, 'failure')
    $lease = [IO.File]::Open($lockPath, 'Open', 'ReadWrite', 'None')
    try {
        $events = [GoCluster.RetirementFault.ClusterEvents]::new(30000, 50000)
        $failure = $null
        try { [GoCluster.RetirementFault.ClusterJob]::Run($go, $arguments, $directory, $events, $lease) }
        catch { $failure = $_.Exception.Message }
        Assert ($failure -like '*Cluster tool exited with status*injected retirement uncertainty*' -and
            $events.Output.Contains('real progress fixture test failed')) "Lost primary or retirement error: $failure"
        Assert ($lease.Length -gt 0) 'Retirement error left a reusable lease.'
    } finally { $lease.Dispose() }
    $failure = $null
    try { & $runner -Packages ./internal/cluster -PrepareOnly }
    catch { $failure = $_.Exception.Message }
    Assert ($failure -like '*Unconfirmed Windows test retirement*') "Retirement error allowed reuse: $failure"
    # Only the synthetic marker above can be reset. RealRetire succeeded.
    [IO.File]::WriteAllBytes($lockPath, [byte[]]@())

    # Kill only the supervising PowerShell while the package and its child
    # are alive. A tree kill here would mask a leaked job handle.
    [IO.File]::WriteAllText($modePath, 'loss')
    $start = [Diagnostics.ProcessStartInfo]::new([Environment]::ProcessPath)
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    foreach ($argument in '-NoProfile', '-NonInteractive', '-File', $runner, '-Packages', './internal/cluster') {
        $start.ArgumentList.Add($argument)
    }
    $start.WorkingDirectory = $Root
    $owner = [Diagnostics.Process]::Start($start)
    $members = @()
    try {
        $ready = Join-Path $directory 'loss.live'
        $clock = [Diagnostics.Stopwatch]::StartNew()
        while (-not [IO.File]::Exists($ready)) {
            Assert (-not $owner.HasExited -and $clock.Elapsed.TotalSeconds -lt 120) 'Owner-loss fixture failed before live handoff.'
            Start-Sleep -Milliseconds 20
        }
        $ids = [IO.File]::ReadAllText($ready).Split(' ')
        Assert ($ids.Count -eq 2 -and $ids[0] -ne $ids[1]) 'Invalid owner-loss identities.'
        foreach ($id in $ids) {
            $member = [Diagnostics.Process]::GetProcessById([int]$id)
            try {
                $null = $member.Handle
                Assert (-not $member.HasExited -and $member.Path -eq $binary) 'Wrong live package or holder.'
                $members += $member
            } catch { $member.Dispose(); throw }
        }
        $owner.Kill()
        Assert ($owner.WaitForExit(10000)) 'Supervisor did not exit.'
        Assert ((Get-Item -LiteralPath $lockPath).Length -gt 0) 'Lost supervisor left a reusable lease.'
        foreach ($member in $members) {
            Assert ($member.WaitForExit(10000)) "Owner death left process $($member.Id) running."
        }
        foreach ($options in @(@{}, @{ PrepareOnly=$true }, @{ Run='^TestReady$' }, @{ Timeout='0' })) {
            $failure = $null
            try { & $runner -Packages ./internal/cluster @options }
            catch { $failure = $_.Exception.Message }
            Assert ($failure -and $failure.Contains('Unconfirmed Windows test retirement')) "Dirty lease did not fence $($options.Keys): $failure"
        }
    } finally {
        foreach ($process in @($owner) + $members) {
            try {
                if (-not $process.HasExited) { $process.Kill($true) }
                Assert ($process.WaitForExit(10000)) 'Fixture process did not retire during cleanup.'
            } finally { $process.Dispose() }
        }
    }
    Write-Host 'PASS: cluster progress selection, required cases, premature exit, idle, inherited output, retirement and owner loss.'
}
