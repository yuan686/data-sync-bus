<#
.SYNOPSIS
  Structure validation for verification-artifact (S5/S7).

.DESCRIPTION
  Checks verification.md Pass conclusion + verification-integration.md
  interface result table. Exit 0 = PASS, 1 = MISSING, 2 = usage error.
#>
param([string]$ChangeDir)

$ErrorActionPreference = 'Stop'
if (-not $ChangeDir -or -not (Test-Path $ChangeDir)) {
  Write-Host "ERROR: -ChangeDir is required and must exist"; exit 2
}

$results = New-Object System.Collections.ArrayList
function Add($item, $ok, $detail='') {
  [void]$results.Add([pscustomobject]@{ Item=$item; Status=($(if($ok){'PASS'}else{'MISSING'})); Detail=$detail })
}
function Contains($rel, $marker, $label) {
  $full = Join-Path $ChangeDir $rel
  if (-not (Test-Path $full -PathType Leaf)) { return }  # skip absent, existence is check.ps1's job
  $t = [System.IO.File]::ReadAllText($full)
  Add $label ($t.Contains($marker)) "marker: $marker"
}

function Test-ExplicitNA([string]$Path, [string]$Marker) {
  if (-not (Test-Path $Path -PathType Leaf)) { return $false }
  $t = [System.IO.File]::ReadAllText($Path)
  $markerRx = '(?m)^\s*' + [regex]::Escape($Marker) + '\s*[:：]\s*N/A\s*$'
  return ($t -match $markerRx) -and ($t -match '(?m)^\s*(?:依据|理由)\s*[:：]\s*\S+')
}

# verification.md：只认结论标题下的 Pass；正文提及 Pass 不能冒充测试通过
$verificationPath = Join-Path $ChangeDir 'verification.md'
if (Test-Path $verificationPath -PathType Leaf) {
  $verificationText = [System.IO.File]::ReadAllText($verificationPath)
  Add 'verification.md: Pass conclusion' ($verificationText -match '(?ms)##\s*结论\s*\r?\n\s*Pass(?=\s|$|[:：—–])') 'expected Pass directly under ## 结论'
  if (Test-ExplicitNA (Join-Path $ChangeDir 'api-contract/README.md') 'API-CONTRACT') {
    Add 'verification.md: contract compare' $true 'API contract is explicitly N/A'
  } else {
    Add 'verification.md: contract compare' ($verificationText.Contains('契约')) 'marker: 契约'
  }
}

# verification-integration.md：逐接口结果；无适用接口时接受有依据的 N/A
$integrationPath = Join-Path $ChangeDir 'verification-integration.md'
if (Test-Path $integrationPath -PathType Leaf) {
  $integrationText = [System.IO.File]::ReadAllText($integrationPath)
  if (Test-ExplicitNA $integrationPath 'INTEGRATION') {
    Add 'verification-integration.md: N/A' $true 'N/A with rationale'
  } else {
    Add 'verification-integration.md: per-interface result' ($integrationText.Contains('逐接口')) 'marker: 逐接口'
  }
}

$results | Format-Table -AutoSize Item, Status, Detail
$fail = @($results | Where-Object { $_.Status -ne 'PASS' })
if ($fail.Count) {
  Write-Host "BLOCKED - structure missing:"
  $fail | ForEach-Object { Write-Host "  - $($_.Item)" }
  exit 1
}
Write-Host 'OK - verification-artifact structure valid.'
exit 0
