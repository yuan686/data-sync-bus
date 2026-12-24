# Preview old Graphify snapshots; deletion requires -Apply.
# Use -WhatIf with -Apply to inspect PowerShell's proposed removals.
[CmdletBinding(SupportsShouldProcess = $true, ConfirmImpact = 'High')]
param(
    [Parameter(Mandatory = $true)][string]$GraphOut,
    [ValidateRange(1, 1000)][int]$Keep = 1,
    [switch]$Apply
)

$ErrorActionPreference = 'Stop'
$resolvedGraphOut = [System.IO.Path]::GetFullPath($GraphOut)
if (-not (Test-Path -LiteralPath $resolvedGraphOut -PathType Container)) {
    throw "目录不存在或不是目录: $resolvedGraphOut"
}

$graphItem = Get-Item -LiteralPath $resolvedGraphOut -Force
if ($graphItem.Name -ne 'graphify-out') {
    throw "拒绝清理：目标目录名必须是 graphify-out: $resolvedGraphOut"
}
if (($graphItem.Attributes -band [System.IO.FileAttributes]::ReparsePoint) -ne 0) {
    throw "拒绝清理：graphify-out 不能是符号链接或目录联接: $resolvedGraphOut"
}
$resolvedGraphOut = $graphItem.FullName

$dates = @(Get-ChildItem -LiteralPath $resolvedGraphOut -Directory -Force |
    Where-Object {
        $parsedDate = [datetime]::MinValue
        [datetime]::TryParseExact(
            $_.Name,
            'yyyy-MM-dd',
            [Globalization.CultureInfo]::InvariantCulture,
            [Globalization.DateTimeStyles]::None,
            [ref]$parsedDate
        )
    } |
    Sort-Object Name -Descending)
$toDelete = @($dates | Select-Object -Skip $Keep)

if (-not $Apply) {
    Write-Output "预览模式：共 $($dates.Count) 个日期快照，保留最近 $([Math]::Min($Keep, $dates.Count)) 个。"
    foreach ($item in $toDelete) { Write-Output "候选（未删除）: $($item.FullName)" }
    Write-Output '如确需清理，先核对候选路径，再显式传入 -Apply。'
    exit 0
}

$removed = 0
foreach ($item in $toDelete) {
    $target = [System.IO.Path]::GetFullPath($item.FullName)
    $parent = [System.IO.Path]::GetDirectoryName($target)
    if (-not [string]::Equals($parent, $resolvedGraphOut, [System.StringComparison]::OrdinalIgnoreCase) -or
        [System.IO.Path]::GetFileName($target) -notmatch '^\d{4}-\d{2}-\d{2}$') {
        throw "拒绝清理：快照路径越出 graphify-out: $target"
    }
    if (($item.Attributes -band [System.IO.FileAttributes]::ReparsePoint) -ne 0) {
        throw "拒绝清理：日期快照不能是符号链接或目录联接: $target"
    }
    if ($PSCmdlet.ShouldProcess($target, '删除旧 Graphify 快照')) {
        $nestedReparsePoints = @(Get-ChildItem -LiteralPath $target -Recurse -Force -ErrorAction Stop |
            Where-Object { ($_.Attributes -band [System.IO.FileAttributes]::ReparsePoint) -ne 0 })
        if ($nestedReparsePoints.Count -gt 0) {
            throw "拒绝清理：快照内含符号链接或目录联接: $($nestedReparsePoints[0].FullName)"
        }
        Remove-Item -LiteralPath $target -Recurse -Force
        $removed++
        Write-Output "已删除: $target"
    }
}

Write-Output "清理完成：共 $($dates.Count) 份日期快照，保留最近 $([Math]::Min($Keep, $dates.Count)) 份，删除 $removed 份。"
