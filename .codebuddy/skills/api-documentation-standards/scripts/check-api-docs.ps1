<#
.SYNOPSIS
  校验接口文档是否符合 api-documentation-standards 规范（按服务拆分 + 逐接口七要素）。

.DESCRIPTION
  用法：
    powershell -NoProfile -File check-api-docs.ps1 -DocRoot <文档根目录>

  <文档根目录> 取值：
    openspec/changes/<change-id>/api-documentation   或   <工作区根>/docs/api

  校验内容：
    1) 服务目录结构（每个服务一个目录，含 index.md 与至少一个模块文档）
    2) 模块文档固定章节齐全（一、通用约定 / 1.1~1.3 / 二、接口清单 / 三、接口详情）
    3) 每个接口小节（### 3.<n>）七要素齐全且顺序正确
       （接口名称由小节标题承载，其余六项为 **请求方式** / **请求地址** / **请求字段** /
         **请求示例** / **响应字段** / **响应示例**）

  退出码：0 = 全部通过；1 = 存在不合规项或输入无效。

.NOTES
  本脚本含中文，必须保存为 UTF-8 with BOM（Windows PowerShell 5.1）。
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$DocRoot
)

$ErrorActionPreference = 'Stop'

$RequiredHeadings = @(
    '## 一、通用约定',
    '### 1.1 服务地址与鉴权',
    '### 1.2 统一响应结构',
    '### 1.3 错误码与状态码',
    '## 二、接口清单',
    '## 三、接口详情'
)

# 七要素中的六项显式标注（第一项「接口名称」由 ### 3.<n> 小节标题承载）
$Elements = @(
    '**请求方式**',
    '**请求地址**',
    '**请求字段**',
    '**请求示例**',
    '**响应字段**',
    '**响应示例**'
)

function Get-DocText {
    param([string]$Path)
    return [IO.File]::ReadAllText($Path, [Text.Encoding]::UTF8)
}

if (-not (Test-Path -LiteralPath $DocRoot -PathType Container)) {
    Write-Output ("FAIL 文档根目录不存在：{0}" -f $DocRoot)
    exit 1
}

$services = @(Get-ChildItem -LiteralPath $DocRoot -Directory | Sort-Object Name)
if ($services.Count -eq 0) {
    Write-Output ("FAIL {0} 下没有任何服务目录（应形如 <service>/<module>.md）" -f $DocRoot)
    exit 1
}

$failCount = 0
$interfaceTotal = 0

foreach ($svc in $services) {
    $svcName = $svc.Name

    $indexPath = Join-Path $svc.FullName 'index.md'
    if (-not (Test-Path -LiteralPath $indexPath -PathType Leaf)) {
        Write-Output ("FAIL {0}/index.md 缺少服务索引" -f $svcName)
        $failCount++
    }

    $docs = @(Get-ChildItem -LiteralPath $svc.FullName -File -Filter '*.md' |
        Where-Object { $_.Name -ne 'index.md' } | Sort-Object Name)

    if ($docs.Count -eq 0) {
        Write-Output ("FAIL {0}/ 下没有模块文档（应为 <module>.md 或 internal-<module>.md）" -f $svcName)
        $failCount++
        continue
    }

    foreach ($doc in $docs) {
        $rel = "{0}/{1}" -f $svcName, $doc.Name
        $content = Get-DocText $doc.FullName
        $problems = @()

        foreach ($h in $RequiredHeadings) {
            if ($content -notmatch [regex]::Escape($h)) {
                $problems += ("缺少固定章节「{0}」" -f $h)
            }
        }

        $blocks = [regex]::Matches($content, '(?ms)^###\s*3\.(\d+)\s*(.*?)(?=^###\s|\z)')
        if ($blocks.Count -eq 0) {
            $problems += '没有任何接口小节（应为 ### 3.<n> <接口名称>）'
        }

        foreach ($m in $blocks) {
            $no = $m.Groups[1].Value
            $title = ($m.Groups[2].Value -split "`r?`n")[0].Trim()
            if ([string]::IsNullOrWhiteSpace($title)) {
                $problems += ("3.{0} 缺少接口名称" -f $no)
            }

            $body = $m.Value
            $lastPos = -1
            foreach ($el in $Elements) {
                $pos = $body.IndexOf($el)
                if ($pos -lt 0) {
                    $problems += ("3.{0} {1} 缺少 {2}" -f $no, $title, $el)
                }
                elseif ($pos -lt $lastPos) {
                    $problems += ("3.{0} {1} 的 {2} 顺序不符合规范" -f $no, $title, $el)
                }
                else {
                    $lastPos = $pos
                }
            }
            $interfaceTotal++
        }

        if ($problems.Count -eq 0) {
            Write-Output ("OK   {0}（接口 {1} 个）" -f $rel, $blocks.Count)
        }
        else {
            $failCount++
            Write-Output ("FAIL {0}" -f $rel)
            foreach ($p in $problems) {
                Write-Output ("     - {0}" -f $p)
            }
        }
    }
}

Write-Output ''
Write-Output ("汇总：服务 {0} 个，接口 {1} 个，不合规文件/服务 {2} 个" -f $services.Count, $interfaceTotal, $failCount)

if ($failCount -gt 0) {
    exit 1
}

Write-Output 'PASS 接口文档结构符合 api-documentation-standards 规范'
exit 0
