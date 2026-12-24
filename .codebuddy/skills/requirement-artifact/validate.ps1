<#
.SYNOPSIS
  Structure validation for requirement-artifact (S0/S1).

.DESCRIPTION
  Checks P0/P1 structure markers for requirement-parent/be/fe, assets/index,
  clarification. Exit 0 = PASS, 1 = MISSING, 2 = usage error.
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

# AC 章节（父需求 + 双端子项，三层 AC 必填）
Contains 'requirement-parent.md' '## 验收标准' 'requirement-parent.md: AC section'
Contains 'requirement-be.md' '验收标准' 'requirement-be.md: AC section'
Contains 'requirement-fe.md' '验收标准' 'requirement-fe.md: AC section'
# 截图索引 IMAGES 标记（脚本断言）
Contains 'requirement-assets/index.md' 'IMAGES:' 'requirement-assets/index.md: IMAGES marker'
# 澄清结论层
Contains 'clarification.md' '## 结论' 'clarification.md: conclusion layer'

$results | Format-Table -AutoSize Item, Status, Detail
$fail = @($results | Where-Object { $_.Status -ne 'PASS' })
if ($fail.Count) {
  Write-Host "BLOCKED - structure missing:"
  $fail | ForEach-Object { Write-Host "  - $($_.Item)" }
  exit 1
}
Write-Host 'OK - requirement-artifact structure valid.'
exit 0
