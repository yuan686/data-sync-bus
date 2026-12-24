<#
.SYNOPSIS
  Structure validation for design-artifact (S2/S3).

.DESCRIPTION
  Checks P0 must-keep field markers: api-contract field table, ui-baseline
  state matrix, design/architecture.md key-method list. Exit 0 = PASS, 1 = MISSING, 2 = usage.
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
function Test-ExplicitHumanNA([string]$Path, [string]$Marker) {
  if (-not (Test-ExplicitNA $Path $Marker)) { return $false }
  $t = [System.IO.File]::ReadAllText($Path)
  return $t -match '(?m)^\s*(?:依据|理由)\s*[:：]\s*(?:(?:用户|人工)(?:明确)?确认)\s*\S+'
}
function ContainsAny($rel, $markers, $label) {
  $full = Join-Path $ChangeDir $rel
  if (-not (Test-Path $full -PathType Leaf)) { return }  # skip absent, existence is check.ps1's job
  $t = [System.IO.File]::ReadAllText($full)
  $hit = $false
  foreach ($m in $markers) { if ($t.Contains($m)) { $hit = $true; break } }
  Add $label $hit "markers: $($markers -join ' | ')"
}
function ContainsInDir($rel, $marker, $label) {
  if ($rel -eq 'api-contract/' -and (Test-ExplicitNA (Join-Path $ChangeDir 'api-contract/README.md') 'API-CONTRACT')) { return }
  $full = Join-Path $ChangeDir $rel
  if (-not (Test-Path $full -PathType Container)) { return }  # skip absent dir, existence is check.ps1's job
  $files = @(Get-ChildItem $full -Recurse -File -Filter *.md -ErrorAction SilentlyContinue)
  if ($files.Count -eq 0) { return }
  $hit = $false
  foreach ($f in $files) {
    if ([System.IO.File]::ReadAllText($f.FullName).Contains($marker)) { $hit = $true; break }
  }
  Add $label $hit "marker: $marker (in dir)"
}
function Get-TableFirstColumn([string]$text, [string]$sectionName) {
  # 解析指定 section 标题下第一个 markdown 表格的第一列（跳过表头与分隔行）
  $result = @()
  $lines = $text -split "`r?`n"
  $inSection = $false
  $headerSeen = $false
  foreach ($line in $lines) {
    if ($line -match [regex]::Escape($sectionName)) { $inSection = $true; continue }
    if ($inSection -and $line -match '^##') { break }  # 下一个 section 标题，结束
    if ($inSection -and $line -match '^\|') {
      $cells = $line.Trim('|') -split '\|' | ForEach-Object { $_.Trim() }
      if ($cells.Count -lt 1) { continue }
      $first = $cells[0]
      if ($first -match '^-+$') { continue }  # 分隔行
      if (-not $headerSeen) { $headerSeen = $true; continue }  # 表头行
      if ($first -eq '') { continue }
      $result += $first
    }
  }
  return $result
}
function Test-RequiredFields {
  $readme = Join-Path $ChangeDir 'api-contract/README.md'
  if (Test-ExplicitNA $readme 'API-CONTRACT') { return }
  if (-not (Test-Path $readme -PathType Leaf)) { return }  # 无 README 跳过
  $text = [System.IO.File]::ReadAllText($readme)
  $fields = @(Get-TableFirstColumn $text '通用必返字段清单')
  if ($fields.Count -eq 0) { return }  # 无清单跳过

  $contractDir = Join-Path $ChangeDir 'api-contract'
  $allText = ''
  foreach ($f in (Get-ChildItem $contractDir -Recurse -File -Filter *.md -ErrorAction SilentlyContinue | Where-Object { $_.Name -ne 'README.md' })) {
    $allText += [System.IO.File]::ReadAllText($f.FullName)
  }
  $missing = @($fields | Where-Object { $allText -notmatch [regex]::Escape($_) })
  if ($missing.Count -eq 0) { Add '契约族一致性（通用必返字段）' $true '' }
  else { Add '契约族一致性（通用必返字段）' $false ("清单有、接口无: " + ($missing -join ', ')) }
}
function Test-AcCoverage {
  if (Test-ExplicitNA (Join-Path $ChangeDir 'api-contract/README.md') 'API-CONTRACT') { return }
  # specs 的 AC 标号全集（spec 文件以 AC-xxx 标注对应 PRD 验收标准）
  $specsDir = Join-Path $ChangeDir 'specs'
  $acIds = @()
  if (Test-Path $specsDir -PathType Container) {
    foreach ($f in (Get-ChildItem $specsDir -Recurse -File -Filter *.md -ErrorAction SilentlyContinue)) {
      $t = [System.IO.File]::ReadAllText($f.FullName)
      $acIds += [regex]::Matches($t, '\bAC-[A-Za-z0-9]+') | ForEach-Object { $_.Value }
    }
  }
  $acIds = @($acIds | Sort-Object -Unique)

  # README 覆盖矩阵的 AC 标号
  $readme = Join-Path $ChangeDir 'api-contract/README.md'
  $matrixIds = @()
  if (Test-Path $readme -PathType Leaf) {
    $text = [System.IO.File]::ReadAllText($readme)
    $matrixIds = @(Get-TableFirstColumn $text '需求覆盖矩阵')
  }

  if ($acIds.Count -eq 0 -and $matrixIds.Count -eq 0) { return }  # 双方都无，跳过
  $uncovered = @($acIds | Where-Object { $matrixIds -notcontains $_ })
  $extra = @($matrixIds | Where-Object { $acIds -notcontains $_ })
  if ($uncovered.Count -eq 0 -and $extra.Count -eq 0) { Add '需求覆盖矩阵' $true '' }
  else {
    $detail = ''
    if ($uncovered.Count -gt 0) { $detail += "spec 有、矩阵无: $($uncovered -join ', ') " }
    if ($extra.Count -gt 0) { $detail += "矩阵有、spec 无: $($extra -join ', ')" }
    Add '需求覆盖矩阵' $false $detail.Trim()
  }
}

# 契约字段表（四类不砍之契约）：字段表须含「类型 / 必填 / 示例」列
ContainsInDir 'api-contract/' '必填' 'api-contract/: field table (bi tian)'
ContainsInDir 'api-contract/' '示例' 'api-contract/: field table (shi li)'
# 契约来源锚点：字段须带来源锚点（字段表「来源」列，如 `ImportResultVO.java:12`）
ContainsInDir 'api-contract/' '来源' 'api-contract/: field source anchor'
# 契约字段链路（治 D2）：响应字段须标「来源链路」（同步/事务内/异步/MQ 后）
ContainsInDir 'api-contract/' '链路' 'api-contract/: field link annotation'
# 契约语义口径（治 D3）：逐接口契约须含「语义口径」节（totalCount 口径/过滤作用域/状态并入规则）
ContainsInDir 'api-contract/' '语义口径' 'api-contract/: semantic scope'
# 可行性预评估（治 D2）：design/feasibility.md 须含结论（无高风险则显式声明）
ContainsAny 'design/feasibility.md' @('高风险字段','无高风险','可行性预评估') 'design/feasibility.md: feasibility pre-eval'
# ui-baseline 状态矩阵；无 UI 时接受带依据的 N/A
$uiBaseline = Join-Path $ChangeDir 'ui-baseline.md'
$hasExplicitUiNA = Test-ExplicitNA $uiBaseline 'UI'
$hasHumanUiNA = Test-ExplicitHumanNA $uiBaseline 'UI'
if ($hasExplicitUiNA -and -not $hasHumanUiNA) {
  Add 'ui-baseline.md: UI N/A rationale' $false 'no-UI scope requires human confirmation'
} elseif ($hasHumanUiNA) {
  $uiText = [System.IO.File]::ReadAllText($uiBaseline)
  Add 'ui-baseline.md: UI N/A' ($uiText -notmatch '状态矩阵') 'UI N/A cannot also declare page status matrices'
} else {
  Contains 'ui-baseline.md' '状态矩阵' 'ui-baseline.md: state matrix'
}
# S10 页面设计：有文件时必须二选一标记
ContainsAny 'ui-design.md' @('UI-DESIGN: SKIP','UI-DESIGN: DESIGNED') 'ui-design.md: UI-DESIGN marker'
# design/architecture.md 重点方法/SQL 清单（无则显式声明）
ContainsAny 'design/architecture.md' @('重点方法','无重点方法') 'design/architecture.md: key method list'
# 契约族一致性 + 需求覆盖（第二轮：防内裂 + 防需求丢失）
Test-RequiredFields
Test-AcCoverage

$results | Format-Table -AutoSize Item, Status, Detail
$fail = @($results | Where-Object { $_.Status -ne 'PASS' })
if ($fail.Count) {
  Write-Host "BLOCKED - structure missing:"
  $fail | ForEach-Object { Write-Host "  - $($_.Item)" }
  exit 1
}
Write-Host 'OK - design-artifact structure valid.'
exit 0
