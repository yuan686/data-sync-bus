<#
.SYNOPSIS
  PRD 产物格式校验：三层（存在性 / marker / 引用闭环）。

.DESCRIPTION
  第 1 层 存在性：prd/README.md、prd/pages/*.md(>=1)、appendix 三件。
  第 2 层 marker：每页五章 + 附录表头 + README 页面清单/全局约定/同步锚点(含时间戳)。
  第 3 层 引用闭环：接口锚点(api-inventory.md#xxx)、枚举锚点(enum-dictionary#xxx)、
              README 页面清单与 pages/ 实际文件双向一致。
  退出码：0 = 全 PASS，1 = 至少一个 MISSING，2 = usage error。

.EXAMPLE
  powershell -NoProfile -File validate-prd.ps1
  powershell -NoProfile -File validate-prd.ps1 -PrdDir .\prd
#>
param(
  [string]$PrdDir = (Join-Path (Get-Location) 'prd')
)

$ErrorActionPreference = 'Stop'
if (-not (Test-Path $PrdDir)) { Write-Host "ERROR: prd dir not found: $PrdDir"; exit 2 }

$results = New-Object System.Collections.ArrayList
function Add($layer, $item, $ok, $detail = '') {
  [void]$results.Add([pscustomobject]@{ Layer = $layer; Item = $item; Status = $(if ($ok) { 'PASS' } else { 'MISSING' }); Detail = $detail })
}
function ReadText($path) { return [System.IO.File]::ReadAllText($path) }

# ============ 第 1 层：存在性 ============
$readme   = Join-Path $PrdDir 'README.md'
$pagesDir = Join-Path $PrdDir 'pages'
$apiInv   = Join-Path $PrdDir 'appendix\api-inventory.md'
$enumDict = Join-Path $PrdDir 'appendix\enum-dictionary.md'
$pageRel  = Join-Path $PrdDir 'appendix\page-relationships.md'

Add 1 'README.md' (Test-Path $readme -PathType Leaf)
$pages = @(Get-ChildItem -Path (Join-Path $pagesDir '*.md') -File -ErrorAction SilentlyContinue)
Add 1 'pages/*.md >= 1' ($pages.Count -ge 1) "$($pages.Count) file(s)"
Add 1 'appendix/api-inventory.md' (Test-Path $apiInv -PathType Leaf)
Add 1 'appendix/enum-dictionary.md' (Test-Path $enumDict -PathType Leaf)
Add 1 'appendix/page-relationships.md' (Test-Path $pageRel -PathType Leaf)

# ============ 第 2 层：marker ============
function Has($path, $marker, $layer, $label) {
  if (-not (Test-Path $path -PathType Leaf)) { return }
  Add $layer $label ((ReadText $path).Contains($marker)) "marker: $marker"
}

# README
Has $readme '同步锚点' 2 'README.md: 同步锚点'
if (Test-Path $readme -PathType Leaf) {
  $rt = ReadText $readme
  Add 2 'README.md: 锚点含同步时间' ($rt -match '\d{4}-\d{2}-\d{2}') 'sync timestamp'
}
Has $readme '## 页面清单' 2 'README.md: 页面清单'
Has $readme '## 全局约定' 2 'README.md: 全局约定'

# 每页五章
foreach ($p in $pages) {
  $name = 'pages/' + $p.Name
  Has $p.FullName '## 概述' 2 "$name: 概述"
  Has $p.FullName '## 字段' 2 "$name: 字段"
  Has $p.FullName '## 交互' 2 "$name: 交互"
  Has $p.FullName '## 依赖接口' 2 "$name: 依赖接口"
  Has $p.FullName '## 页面关系' 2 "$name: 页面关系"
  Has $p.FullName '> 路由' 2 "$name: 路由元信息"
}

# 附录表头
Has $apiInv '| 接口标识 | Method | Path | 所属服务 | 业务说明 |' 2 'api-inventory.md: 表头'
Has $enumDict '| 枚举名 | 值 | 业务含义 | 定义来源 |' 2 'enum-dictionary.md: 表头'
Has $pageRel '| 源页面 | 目标页面 | 携带参数 | 说明 |' 2 'page-relationships.md: 表头'

# ============ 第 3 层：引用闭环 ============
# 提取 markdown 表格第一列（跳过前 2 行：表头 + 分隔行）
function Get-Column1($path) {
  if (-not (Test-Path $path -PathType Leaf)) { return @() }
  $lines = (ReadText $path) -split "`r?`n"
  $vals = @()
  for ($i = 2; $i -lt $lines.Count; $i++) {
    $ln = $lines[$i]
    if ($ln -match '^\s*\|\s*([^|]+?)\s*\|') {
      $v = $Matches[1].Trim()
      if ($v -and $v -ne '---') { $vals += $v }
    }
  }
  return $vals
}

# 接口锚点闭环：pages 引用 api-inventory.md#xxx ⊆ api-inventory 接口标识列
$apiIds = Get-Column1 $apiInv
$apiRefs = @()
$enumRefs = @()
foreach ($p in $pages) {
  $t = ReadText $p.FullName
  $apiRefs += [regex]::Matches($t, 'api-inventory\.md#([A-Za-z0-9_-]+)') | ForEach-Object { $_.Groups[1].Value }
  $enumRefs += [regex]::Matches($t, 'enum-dictionary#([^)\s|]+)') | ForEach-Object { $_.Groups[1].Value }
}
$apiRefs = $apiRefs | Sort-Object -Unique
$enumRefs = $enumRefs | Sort-Object -Unique
foreach ($r in $apiRefs) { Add 3 "接口锚点 $r" ($apiIds -contains $r) '' }

# 枚举锚点闭环：pages 引用 enum-dictionary#xxx ⊆ enum-dictionary 枚举名列
$enumNames = Get-Column1 $enumDict
foreach ($r in $enumRefs) { Add 3 "枚举锚点 $r" ($enumNames -contains $r) '' }

# README 页面清单闭环：README 链接 ⊆ pages 实际文件，且 pages 文件 ⊆ README 链接
$readmeLinks = @([regex]::Matches((ReadText $readme), '\]\(\./pages/([^)]+\.md)\)') | ForEach-Object { $_.Groups[1].Value } | Sort-Object -Unique)
$pageFiles = @($pages | ForEach-Object { $_.Name } | Sort-Object)
foreach ($l in $readmeLinks) { Add 3 "README 页面链接 $l" ($pageFiles -contains $l) '' }
foreach ($f in $pageFiles) { Add 3 "页面 $f 已登记" ($readmeLinks -contains $f) '' }

# ============ 汇总 ============
$results | Format-Table -AutoSize Layer, Item, Status, Detail
$fail = @($results | Where-Object { $_.Status -ne 'PASS' })
$pass = @($results | Where-Object { $_.Status -eq 'PASS' })
Write-Host ''
Write-Host ("Summary: {0} PASS / {1} MISSING" -f $pass.Count, $fail.Count)
if ($fail.Count) {
  Write-Host ''
  Write-Host 'BLOCKED - PRD 校验失败:'
  foreach ($f in $fail) { Write-Host ("  - [L{0}] {1}" -f $f.Layer, $f.Item) }
  exit 1
}
Write-Host 'OK - PRD 结构校验通过。'
exit 0
