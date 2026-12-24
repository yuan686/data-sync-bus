# 语义回写入口：探测可用 Python 后调用 write-semantics.py。
# 用法：powershell -NoProfile -File run-semantics.ps1 -Graph <merged-graph.json> -Semantics <semantics.json>
param(
    [Parameter(Mandatory = $true)][string]$Graph,
    [Parameter(Mandatory = $true)][string]$Semantics
)

$ErrorActionPreference = "Stop"

$py = $null

# 1) 显式指定优先
if ($env:GRAPHIFY_PYTHON -and (Test-Path -LiteralPath $env:GRAPHIFY_PYTHON)) {
    $py = $env:GRAPHIFY_PYTHON
}

# 2) 系统 python3 / python / py（排除 Windows Store 占位别名，并验证可运行）
if (-not $py) {
    foreach ($c in @('python3', 'python', 'py')) {
        $cmd = Get-Command $c -ErrorAction SilentlyContinue
        if ($cmd -and $cmd.Source -notlike '*WindowsApps*') {
            & $c --version 2>&1 | Out-Null
            if ($LASTEXITCODE -eq 0) { $py = $c; break }
        }
    }
}

# 3) graphify 环境 Python 兜底（graphify 把所用 Python 路径写在 .graphify_python）
if (-not $py) {
    $hint = Get-ChildItem -Path . -Recurse -Depth 8 -Filter '.graphify_python' -ErrorAction SilentlyContinue |
        Select-Object -First 1
    if ($hint) {
        $cand = (Get-Content -LiteralPath $hint.FullName -Raw).Trim()
        if ($cand -and (Test-Path -LiteralPath $cand)) { $py = $cand }
    }
}

if (-not $py) {
    Write-Error "未找到可用的 Python 3 解释器。请安装 Python 3.10+，或设置环境变量 GRAPHIFY_PYTHON 指向解释器路径。"
    exit 1
}

& $py (Join-Path $PSScriptRoot 'write-semantics.py') --graph $Graph --semantics $Semantics
exit $LASTEXITCODE
