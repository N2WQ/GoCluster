# Narrow behavioral checks of the actual finalizer. These JSON files are mock
# observations, not evidence that any qualification workload ran.
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'pc92-qualification-plan.ps1')
$base = Join-Path ([IO.Path]::GetTempPath()) ('pc92-observation-fixtures-' + [guid]::NewGuid().ToString('N'))
$null = New-Item -ItemType Directory -Path $base
$passed = 0

function New-DeliveryFixture([string]$Profile) {
    return (Get-PC92QualificationPlan runtime $Profile).delivery + @{ Flood = @{ Blocked = 0 }; Failure = '' }
}

function Test-ObservationFixture([string]$Family, [string]$Field, $Value, [string]$Reason = '') {
    $observation = @{ RunID = 'fixture'; Diagnostic = $true; MeasurementPassed = $true }
    $profile = 'preflight'
    if ($Family -eq 'runtime') {
        $observation.Profile = $profile; $observation.Failures = 0
        $observation.LoadSeconds = 1; $observation.DrainSeconds = 1; $observation.Delivery = New-DeliveryFixture $profile
        $log = '--- PASS: TestPC92RuntimeQualification (2.00s)'
    } else {
        $profile = 'preflight-a'; $observation.Phase = 'a'; $observation.Failures = $null
        $observation.OpenEvidence = $null; $observation.DurationSeconds = 2
        $log = '--- PASS: TestPC92Q4RuntimeQualification (2.00s)'
    }
    $observation[$Field] = $Value
    $path = Join-Path $base ("$Family-$Field-$script:passed.json")
    $observation | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $path
    $failure = ''
    try { Test-PC92QualificationEvidence (Get-PC92QualificationPlan $Family $profile) fixture $log $path 2 }
    catch { $failure = $_.Exception.Message }
    if ($Reason) {
        if (-not $failure.StartsWith($Reason)) { throw "Expected $Reason for $Family/$Field, got '$failure'" }
    } elseif ($failure) { throw "Positive $Family/$Field failed: $failure" }
    $script:passed++
}

Test-ObservationFixture runtime Profile 'preflight'
Test-ObservationFixture runtime Failures 0
Test-ObservationFixture q4 Phase 'a'
foreach ($field in @('Failures', 'OpenEvidence')) {
    Test-ObservationFixture q4 $field $null
    Test-ObservationFixture q4 $field @()
    foreach ($bad in @('0', 0, $false, @{ Message = 'wrong shape' }, @($false))) {
        Test-ObservationFixture q4 $field $bad 'malformed_observations'
    }
}
Test-ObservationFixture q4 OpenEvidence @('documented open proof')
Test-ObservationFixture q4 Failures @('failure') 'measurement_failed'
foreach ($pair in @(@('runtime', 'Profile', 'preflight'), @('q4', 'Phase', 'a'))) {
    Test-ObservationFixture $pair[0] $pair[1] @($pair[2]) 'malformed_observations'
    Test-ObservationFixture $pair[0] $pair[1] $null 'malformed_observations'
    Test-ObservationFixture $pair[0] $pair[1] $false 'malformed_observations'
}
foreach ($bad in @('0', $false, -1, 0.5, 0.0, $null, @(0), @{ Value = 0 })) {
    Test-ObservationFixture runtime Failures $bad 'malformed_observations'
}
# The totals are written out here so that a changed plan number is noticed.
$totals = [ordered]@{
    'preflight' = 3334, 33340, 333400, 50010; 'peer-license' = 3334, 33340, 333400, 50010; 'peer-copies' = 2500, 25000, 250000, 12500
    'diagnostic-full' = 1667, 16670, 166700, 105021; 'warm-diagnostic' = 150000, 1500000, 15000000, 2250000
    'q1' = 450000, 4500000, 45000000, 6750000; 'shipped-q1' = 450000, 4500000, 45000000, 6750000
    'q2' = 300000, 3000000, 30000000, 18900000; 'q3' = 300000, 3000000, 30000000, 18420000
}
foreach ($profile in $totals.Keys) {
    $planned = (Get-PC92QualificationPlan runtime $profile).delivery
    $expected = @($totals[$profile][0, 1, 2, 2, 3, 3]) -join ','
    if ((@($planned.Values) -join ',') -cne $expected) { throw "$profile plan totals are $(@($planned.Values) -join ','), want $expected" }
    $passed++
}
foreach ($field in @('OfferedNewSpots', 'OfferedRepeats', 'UserRequired', 'UserReceived', 'PartnerRequired', 'PartnerReceived')) {
    foreach ($change in @('removed', 0, 1, -1, 'text', $null, $true, @(0))) {
        $delivery = New-DeliveryFixture preflight
        if ($change -is [string] -and $change -eq 'removed') { $delivery.Remove($field) }
        elseif ($change -is [array]) { $delivery[$field] = @($delivery[$field]) }
        elseif ($change -is [int] -and $change -ne 0) { $delivery[$field] += $change }
        else { $delivery[$field] = $change }
        Test-ObservationFixture runtime Delivery $delivery "delivery_mismatch: $field"
    }
}
foreach ($blocked in @(1, '0', $null, $false, @(0))) {
    $delivery = New-DeliveryFixture preflight; $delivery.Flood.Blocked = $blocked
    Test-ObservationFixture runtime Delivery $delivery 'delivery_mismatch: Flood.Blocked'
}
$delivery = New-DeliveryFixture preflight; $delivery.Flood = @($delivery.Flood)
Test-ObservationFixture runtime Delivery $delivery 'delivery_mismatch: Flood.Blocked'
Test-ObservationFixture runtime Delivery @(New-DeliveryFixture preflight) 'delivery_missing'
$delivery = New-DeliveryFixture preflight; $delivery.Remove('Flood')
Test-ObservationFixture runtime Delivery $delivery 'delivery_mismatch: Flood.Blocked'
foreach ($failure in @('DELIVERY FAILED: fixture', $null, 0, @(''))) {
    $delivery = New-DeliveryFixture preflight; $delivery.Failure = $failure
    Test-ObservationFixture runtime Delivery $delivery 'delivery_mismatch: Failure'
}
$delivery = New-DeliveryFixture preflight; $delivery.Remove('Failure')
Test-ObservationFixture runtime Delivery $delivery 'delivery_mismatch: Failure'
foreach ($missing in @($null, 'text', 0, @())) { Test-ObservationFixture runtime Delivery $missing 'delivery_missing' }

# A failed test keeps its exit code; this line only explains it.
function Test-SummaryFixture([string]$Name, $Report, [string]$Want) {
    $path = Join-Path $base "summary-$Name.json"
    if ($null -ne $Report) { $Report | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath $path }
    $got = Get-PC92DeliverySummary (Get-PC92QualificationPlan runtime preflight) fixture $path
    if ($got -cne $Want) { throw "summary ${Name}: got '$got', want '$Want'" }
    $script:passed++
}
Test-SummaryFixture complete @{ RunID = 'fixture'; Delivery = (New-DeliveryFixture preflight) } 'delivery complete; another check failed'
$delivery = New-DeliveryFixture preflight; $delivery.UserReceived = 200; $delivery.Failure = 'DELIVERY FAILED: users received 200'
Test-SummaryFixture named @{ RunID = 'fixture'; Delivery = $delivery } 'DELIVERY FAILED: users received 200'
$delivery.Failure = ''
Test-SummaryFixture unnamed @{ RunID = 'fixture'; Delivery = $delivery } "delivery_mismatch: UserReceived is '200', the plan has 333400"
Test-SummaryFixture old-report @{ RunID = 'fixture' } 'delivery_missing'
Test-SummaryFixture stale-run @{ RunID = 'another'; Delivery = (New-DeliveryFixture preflight) } ''
Test-SummaryFixture no-report $null ''
Write-Output "PASS $passed observation type fixtures; mock-only artifacts: $base"
