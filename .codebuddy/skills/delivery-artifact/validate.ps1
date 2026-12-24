<#
.SYNOPSIS
  Structure validation for delivery-artifact (S4).

.DESCRIPTION
  Checks P0/P1 structure markers for be-implementation, frontend-contract-check,
  ui-mapping. Exit 0 = PASS, 1 = MISSING, 2 = usage error.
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
function Test-ContractDeviation {
  $file = Join-Path $ChangeDir 'be-implementation.md'
  if (-not (Test-Path $file -PathType Leaf)) { return }  # 不存在跳过

  $text = [System.IO.File]::ReadAllText($file)
  $m = [regex]::Match($text, '(?s)契约偏差.*?(?=\n## |\z)')
  if (-not $m.Success) { return }  # 无该段跳过

  $trimmed = ($m.Value -replace '契约偏差', '') -replace '\s', ''
  if ($trimmed -eq '' -or $trimmed -eq '无' -or $trimmed -eq '无。') {
    Add 'be-implementation.md: 契约偏差' $true '无偏差'
    return
  }

  # 有偏差，必须有 CONTRACT-CHANGE 审批
  $log = Join-Path $ChangeDir 'pipeline-log.md'
  if (-not (Test-Path $log -PathType Leaf)) {
    Add 'be-implementation.md: 契约偏差审批' $false '有偏差但 pipeline-log 缺失'
    return
  }
  $ltext = [System.IO.File]::ReadAllText($log)
  if ($ltext -match 'CONTRACT-CHANGE') {
    Add 'be-implementation.md: 契约偏差审批' $true '有偏差且已审批'
  } else {
    Add 'be-implementation.md: 契约偏差审批' $false '有偏差但无 CONTRACT-CHANGE 审批'
  }
}

# be-implementation：契约比对 + 结论层
Contains 'be-implementation.md' '契约比对' 'be-implementation.md: contract compare'
Contains 'be-implementation.md' '## 结论' 'be-implementation.md: conclusion layer'
# 契约偏差：有偏差必有 CONTRACT-CHANGE 审批（第二轮 B2 次要兜底）
Test-ContractDeviation
# frontend-contract-check：逐字段矩阵
Contains 'frontend-contract-check.md' '逐字段矩阵' 'frontend-contract-check.md: field matrix'
# ui-mapping：图→实现映射
Contains 'ui-mapping.md' '映射' 'ui-mapping.md: mapping table'

$results | Format-Table -AutoSize Item, Status, Detail
$fail = @($results | Where-Object { $_.Status -ne 'PASS' })
if ($fail.Count) {
  Write-Host "BLOCKED - structure missing:"
  $fail | ForEach-Object { Write-Host "  - $($_.Item)" }
  exit 1
}
Write-Host 'OK - delivery-artifact structure valid.'
exit 0
