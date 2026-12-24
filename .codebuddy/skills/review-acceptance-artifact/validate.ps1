<#
.SYNOPSIS
  Structure validation for review-acceptance-artifact (S6 reviews + G1/G2 gate reports).

.DESCRIPTION
  Checks gate report human-reply markers. Exit 0 = PASS, 1 = MISSING, 2 = usage error.
  Also checks S11 acceptance markers when those files exist. Project register
  artifacts stay with the profile extension skill.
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
function Test-UiAcceptanceRecord {
  $full = Join-Path $ChangeDir 'acceptance-ui.md'
  if (-not (Test-Path $full -PathType Leaf)) { return }
  $t = [System.IO.File]::ReadAllText($full)
  if ($t -match '(?ms)##\s*结论\s*\r?\n\s*UI验收：N/A(?=\s|$)') {
    $hasReason = $t -match '(?m)^\s*依据\s*[:：]\s*(?:用户|人工)确认\s*\S+'
    Add 'acceptance-ui.md: N/A rationale' $hasReason 'N/A requires a recorded human-confirmed no-UI scope'
    return
  }
  $hasVerdict = $t -match '(?ms)##\s*结论\s*\r?\n\s*UI验收：(?:Pass|Reject)(?=\s|$|[:：—–])'
  Add 'acceptance-ui.md: verdict' $hasVerdict 'expected Pass, Reject, or human-confirmed N/A conclusion'
  if ($hasVerdict) { Add 'acceptance-ui.md: 操作记录' ($t -match '(岗位操作|操作步骤|调用方操作)') 'expected an operation/evidence heading; do not invent an actor' }
}

function Test-ProductAcceptanceRecord {
  $full = Join-Path $ChangeDir 'acceptance-product.md'
  if (-not (Test-Path $full -PathType Leaf)) { return }
  $t = [System.IO.File]::ReadAllText($full)
  if ($t -match '(?ms)##\s*结论\s*\r?\n\s*产品验收：N/A(?=\s|$|[:：—–])') {
    $hasReason = $t -match '(?m)^\s*依据\s*[:：]\s*(?:用户|人工)(?:明确)?确认\s*\S+'
    Add 'acceptance-product.md: N/A rationale' $hasReason 'N/A requires human-confirmed no product-facing scope'
    return
  }
  $hasVerdict = $t -match '(?ms)##\s*结论\s*\r?\n\s*产品验收：(?:Pass|Reject)(?=\s|$|[:：—–])'
  Add 'acceptance-product.md: verdict' $hasVerdict 'expected Pass, Reject, or human-confirmed N/A conclusion'
  if ($hasVerdict) { Add 'acceptance-product.md: 操作记录' ($t -match '(岗位操作|操作步骤|调用方操作)') 'expected an operation/evidence heading; do not invent an actor' }
}

# 门禁①② 报告（人工答复原文为数据层核心，可校验人工结论已落盘）
Contains 'requirement-baseline-freeze.md' '人工答复原文' 'requirement-baseline-freeze.md: human reply'
Contains 'contract-tech-freeze.md' '人工答复原文' 'contract-tech-freeze.md: human reply'
Test-ProductAcceptanceRecord
Test-UiAcceptanceRecord

$results | Format-Table -AutoSize Item, Status, Detail
$fail = @($results | Where-Object { $_.Status -ne 'PASS' })
if ($fail.Count) {
  Write-Host "BLOCKED - structure missing:"
  $fail | ForEach-Object { Write-Host "  - $($_.Item)" }
  exit 1
}
Write-Host 'OK - review-acceptance-artifact structure valid.'
exit 0
