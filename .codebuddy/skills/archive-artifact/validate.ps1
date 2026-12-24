<#
.SYNOPSIS
  Structure validation for archive-artifact (S8/S9).

.DESCRIPTION
  Checks change-log scope + retrospective gate summary. Exit 0 = PASS, 1 = MISSING, 2 = usage.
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

# change-log：变更范围 + 结论层
Contains 'change-log.md' '变更范围' 'change-log.md: change scope'
Contains 'change-log.md' '## 结论' 'change-log.md: conclusion layer'
# retrospective（软产出）：门禁结论汇总
Contains 'retrospective.md' '门禁' 'retrospective.md: gate summary'

$results | Format-Table -AutoSize Item, Status, Detail
$fail = @($results | Where-Object { $_.Status -ne 'PASS' })
if ($fail.Count) {
  Write-Host "BLOCKED - structure missing:"
  $fail | ForEach-Object { Write-Host "  - $($_.Item)" }
  exit 1
}
Write-Host 'OK - archive-artifact structure valid.'
exit 0
