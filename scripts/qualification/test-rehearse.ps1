# Exercise the real release checks with controlled read-only Git/GitHub replies.
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot '../release-package.ps1')
$source = Join-Path $PSScriptRoot 'rehearse.ps1'
$ast = [Management.Automation.Language.Parser]::ParseFile($source, [ref]$null, [ref]$null)
foreach ($name in 'Assert-PublicTargetFree','Test-PublicBaseline') {
    $fn = $ast.Find({ param($node)
        $node -is [Management.Automation.Language.FunctionDefinitionAst] -and $node.Name -ceq $name
    }, $true)
    . ([scriptblock]::Create($fn.Extent.Text))
}

function Invoke-NativeResult([string]$CommandName, [string[]]$Arguments) {
    $code = 0
    $text = ''
    if ($CommandName -eq 'gh' -and $Arguments -contains 'repos/N2WQ/GoCluster/releases/latest') {
        $latest = if ($fault -eq 'new-stable') { 'new' } else { 'stable' }
        $text = @{ tag_name=$latest; published_at='2026-12-01T00:00:00Z'; draft=$false; prerelease=$false } | ConvertTo-Json
    } elseif ($CommandName -eq 'gh' -and $Arguments -contains '--paginate') {
        $text = if ($fault -eq 'release') { 'candidate' } else { 'stable' }
        if ($fault -eq 'api') { $code = 1 }
    } elseif ($CommandName -eq 'git') {
        switch ($Arguments[0]) {
            'rev-parse' { $text = $base }
            'merge-base' { if ($fault -eq 'ancestry') { $code = 1 } }
            'ls-remote' {
                if ($Arguments -contains 'refs/tags/candidate') {
                    $code = switch ($fault) { 'tag' { 0 } 'transport' { 128 } default { 2 } }
                } else {
                    $tag = $Arguments[-2]
                    $peeled = if ($fault -eq 'moved') { 'c' * 40 } else { $base }
                    $text = "$('d'*40)`t$tag`n$peeled`t$tag^{}"
                }
            }
            default { throw 'Unexpected Git operation' }
        }
    } else { throw 'Unexpected native operation' }
    return @{ExitCode=$code; Output=$text; Lines=@($text.Split("`n"))}
}

$base = 'b' * 40
$original = $env:GITHUB_SHA
try {
    $env:GITHUB_SHA = 'a' * 40
    foreach ($fault in 'none','tag','release','api','transport','new-stable','moved','ancestry') {
        $errorText = ''
        try {
            Assert-PublicTargetFree 'candidate'
            $null = Test-PublicBaseline 'stable' $base
        } catch { $errorText = $_.Exception.Message }
        $pattern = switch ($fault) {
            'none' { '^$' }
            'new-stable' { '^Latest stable release changed' }
            'moved' { '^Remote baseline tag' }
            'ancestry' { 'must be a strict ancestor' }
            { $_ -in 'tag','transport' } { '^Tag candidate' }
            default { '^Release candidate' }
        }
        if ($errorText -notmatch $pattern) { throw "Unexpected result for $fault ($errorText)" }
    }
} finally { $env:GITHUB_SHA = $original }
Write-Host 'Baseline, moved tag, ancestry, public collision and lookup failure checks passed.'
