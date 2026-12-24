<#
.SYNOPSIS
  harness requirement pipeline stage-exit artifact checker + drift self-check.

.DESCRIPTION
  Two jobs:
    1) Drift self-check (-CheckDrift, or auto-run before -Stage ALL): protocol 节点表
       vs SKILL 节点集 vs 本脚本阶段 switch 的 case vs 节点表责任角色 vs 画像字段
      （含同一挂载点优先级唯一）vs 启动摘要短句。不读 change 运行时状态。case 内部的内容断言不在此列。
    2) Stage-exit artifact check (-Stage Sx/ALL): 白名单从 protocol 节点表「产出」列
       + 画像注册表「产物」列运行时派生（不再手写平行清单）；顶层 .md 产物存在性
       从节点表派生，目录/glob/内容校验手写。

  Exit codes: 0 = PASS, 1 = MISSING/BLOCKED, 2 = usage or drift error.

.EXAMPLE
  powershell -File check-pipeline-artifacts.ps1 -CheckDrift
  powershell -File check-pipeline-artifacts.ps1 -ChangeId opportunity-create -Stage S3
  powershell -File check-pipeline-artifacts.ps1 -ChangeId opportunity-create -Stage ALL
#>
param(
  [string]$ChangeId,
  [string]$ChangeDir,
  [string]$Stage = 'ALL',
  [switch]$CheckDrift
)

$ErrorActionPreference = 'Stop'

# ============ 路径探测（兼容框架仓库与部署后项目两种布局） ============
$pipelineDir = Split-Path -Parent $PSScriptRoot
$protocolPath = Join-Path $pipelineDir 'protocol.md'

function Resolve-FrameworkRoot {
  $dir = $pipelineDir
  for ($i = 0; $i -lt 6; $i++) {
    if ((Test-Path (Join-Path $dir 'agents')) -and (Test-Path (Join-Path $dir 'skills'))) { return $dir }
    $dir = Split-Path -Parent $dir
    if (-not $dir) { break }
  }
  return $null
}
$frameworkRoot = Resolve-FrameworkRoot
$agentsDir = if ($frameworkRoot) { Join-Path $frameworkRoot 'agents' } else { $null }
$skillsDir = if ($frameworkRoot) { Join-Path $frameworkRoot 'skills' } else { $null }
$profilePath = $null
if ($frameworkRoot) {
  $profilePath = Join-Path $frameworkRoot 'profile-templates\pipeline.md'
  if (-not (Test-Path $profilePath)) { $profilePath = Join-Path $frameworkRoot 'project-profile\pipeline.md' }
}

# ============ 解析 protocol 节点表（唯一节点事实源） ============
function Get-Nodes {
  if (-not (Test-Path $protocolPath)) { throw "protocol.md not found: $protocolPath" }
  $text = [System.IO.File]::ReadAllText($protocolPath)
  $m = [regex]::Match($text, '(?s)<!-- NODES:BEGIN -->(.*?)<!-- NODES:END -->')
  if (-not $m.Success) { throw 'protocol.md 缺少 NODES:BEGIN/END 标记' }
  $nodes = @()
  foreach ($line in ($m.Groups[1].Value -split "`r?`n")) {
    $line = $line.Trim()
    if ($line -notmatch '^\|') { continue }
    $cells = $line.Trim('|') -split '\|' | ForEach-Object { $_.Trim() }
    if ($cells.Count -lt 5) { continue }
    $id = $cells[0]
    if ($id -match '^:?-+:?$' -or $id -eq '节点') { continue }
    $nodes += [pscustomobject]@{ Id = $id; Type = $cells[1]; Role = $cells[2]; Artifacts = $cells[3]; Marker = $cells[4] }
  }
  return $nodes
}
$script:nodes = @(Get-Nodes)

# ============ 派生白名单（节点表产出 + 画像注册表产物） ============
function Split-ArtifactTokens([string]$art) {
  $tokens = @()
  foreach ($tok in ($art -split '、')) {
    $tok = $tok -replace '（[^）]*）', '' -replace '\([^)]*\)', ''
    $tok = $tok.Trim()
    if ($tok -eq '' -or $tok -eq '—') { continue }
    $tokens += $tok
  }
  return $tokens
}

function Get-DerivedWhitelist {
  $files = @(); $dirs = @()
  foreach ($n in $script:nodes) {
    foreach ($tok in (Split-ArtifactTokens $n.Artifacts)) {
      if ($tok.EndsWith('/')) { $dirs += $tok.TrimEnd('/') }
      elseif ($tok -match '\.md$') { $files += $tok }
      # 其余裸词（图谱/PRD/归档）忽略
    }
  }
  # 画像注册表注入（§一 产物列，空格分隔）
  if ($profilePath -and (Test-Path $profilePath)) {
    $ptext = [System.IO.File]::ReadAllText($profilePath)
    $inTable = $false
    foreach ($line in ($ptext -split "`r?`n")) {
      if ($line -match '扩展节点注册表') { $inTable = $true; continue }
      if ($inTable -and $line -match '^## ') { $inTable = $false }
      if (-not $inTable -or $line -notmatch '^\|') { continue }
      $cells = $line.Trim('|') -split '\|' | ForEach-Object { $_.Trim() }
      if ($cells.Count -lt 6) { continue }
      if ($cells[0] -match '^:?-+:?$' -or $cells[0] -eq '挂载点') { continue }
      foreach ($tok in ($cells[4] -split '\s+')) {
        $tok = $tok.Trim()
        if ($tok -eq '' -or $tok -eq '—' -or $tok -eq '台账') { continue }
        if ($tok.EndsWith('/')) { $dirs += $tok.TrimEnd('/') }
        elseif ($tok -match '\.md$') { $files += $tok }
      }
    }
  }
  return [pscustomobject]@{ Files = @($files | Sort-Object -Unique); Dirs = @($dirs | Sort-Object -Unique) }
}
$script:whitelist = Get-DerivedWhitelist

# ============ 画像注册表「门禁」列派生：扩展门禁台账标记名 ============
function Get-ProfileGates {
  $gates = @()
  if ($profilePath -and (Test-Path $profilePath)) {
    $ptext = [System.IO.File]::ReadAllText($profilePath)
    $inTable = $false
    foreach ($line in ($ptext -split "`r?`n")) {
      if ($line -match '扩展节点注册表') { $inTable = $true; continue }
      if ($inTable -and $line -match '^## ') { $inTable = $false }
      if (-not $inTable -or $line -notmatch '^\|') { continue }
      $cells = $line.Trim('|') -split '\|' | ForEach-Object { $_.Trim() }
      if ($cells.Count -lt 6) { continue }
      if ($cells[0] -match '^:?-+:?$' -or $cells[0] -eq '挂载点') { continue }
      $node = $cells[2] -replace '`', ''
      if (-not $node -or $node -eq '—') { continue }  # 模板占位行
      $gate = $cells[5]
      if ($gate -and $gate -ne '—') { $gates += $gate }
    }
  }
  return @($gates | Sort-Object -Unique)
}
$script:profileGates = @(Get-ProfileGates)

# ============ 通用门禁派生：节点表 Type=='G' 的「台账标记」列 ============
function Get-ProtocolGates {
  $gates = @()
  foreach ($n in $script:nodes) {
    if ($n.Type -ne 'G') { continue }
    if (-not $n.Marker -or $n.Marker -eq '—') { continue }
    foreach ($g in ($n.Marker -split '[/、]')) {
      $g = $g.Trim()
      if ($g) { $gates += $g }
    }
  }
  return @($gates | Sort-Object -Unique)
}
$script:protocolGates = @(Get-ProtocolGates)

# ============ 漂移自检（四方差集） ============
function Get-RuleBulletMap([string]$Path) {
  $map = @{}
  $text = [System.IO.File]::ReadAllText($Path)
  foreach ($line in ($text -split "`r?`n")) {
    $trim = $line.Trim()
    if ($trim -notmatch '^- ') { continue }
    $ids = @([regex]::Matches($trim, '`([A-Z]+-\d+)`') | ForEach-Object { $_.Groups[1].Value } | Sort-Object -Unique)
    if ($ids.Count -eq 0) { continue }
    $key = $ids -join ','
    if ($map.ContainsKey($key)) { $map[$key] = $map[$key] + "`n" + $trim } else { $map[$key] = $trim }
  }
  return $map
}

function Test-BootstrapSummaryDrift {
  if (-not $frameworkRoot) { Write-Host '  WARN: 未定位框架根，跳过启动摘要对照'; return $false }
  $codebuddyBootstrap = Join-Path $frameworkRoot 'rules\profile-bootstrap.md'
  $workspaceRoot = Split-Path -Parent $frameworkRoot
  $cursorBootstrap = Join-Path $workspaceRoot '.cursor\rules\profile-bootstrap.mdc'
  $sharedCode = Join-Path $workspaceRoot '.cursor\rules\shared-code.mdc'
  $missing = @($codebuddyBootstrap, $cursorBootstrap, $sharedCode | Where-Object { -not (Test-Path -LiteralPath $_) })
  if ($missing.Count) {
    Write-Host "  DRIFT: 启动摘要文件缺失: $($missing -join ', ')"
    return $true
  }
  $codebuddyMap = Get-RuleBulletMap $codebuddyBootstrap
  $cursorMap = Get-RuleBulletMap $cursorBootstrap
  $sharedMap = Get-RuleBulletMap $sharedCode
  $sharedOnlyIds = @('SHR-001', 'SHR-002', 'SHR-003', 'SHR-004', 'QUA-405', 'QUA-406', 'QUA-407')
  $drift = $false
  foreach ($key in @($codebuddyMap.Keys)) {
    $ids = @($key -split ',')
    $onlyShared = @($ids | Where-Object { $sharedOnlyIds -notcontains $_ }).Count -eq 0
    if ($onlyShared) {
      if (-not $sharedMap.ContainsKey($key) -or $sharedMap[$key] -ne $codebuddyMap[$key]) {
        Write-Host "  DRIFT: 启动摘要与 shared-code 不一致: $key"
        $drift = $true
      }
    } elseif (-not $cursorMap.ContainsKey($key) -or $cursorMap[$key] -ne $codebuddyMap[$key]) {
      Write-Host "  DRIFT: CodeBuddy 与 Cursor 启动摘要不一致: $key"
      $drift = $true
    }
  }
  foreach ($key in @($cursorMap.Keys)) {
    if (-not $codebuddyMap.ContainsKey($key)) {
      Write-Host "  DRIFT: Cursor 启动摘要多出条文: $key"
      $drift = $true
    }
  }
  $pipelineMarker = '小需求改动和小 bug 修复'
  $codebuddyPipeline = @([System.IO.File]::ReadAllLines($codebuddyBootstrap) | ForEach-Object { $_.Trim() } | Where-Object { $_.StartsWith($pipelineMarker) })
  $cursorPipeline = @([System.IO.File]::ReadAllLines($cursorBootstrap) | ForEach-Object { $_.Trim() } | Where-Object { $_.StartsWith($pipelineMarker) })
  if ($codebuddyPipeline.Count -ne 1 -or $cursorPipeline.Count -ne 1 -or $codebuddyPipeline[0] -ne $cursorPipeline[0]) {
    Write-Host '  DRIFT: 两份启动摘要的小改动流水线门禁不一致'
    $drift = $true
  }
  return $drift
}

function Test-Drift {
  Write-Host '== drift self-check =='
  $drift = $false
  $nodeIds = @($script:nodes | ForEach-Object { $_.Id })

  # 收集 agents 名单（供第 2、3 步共用）+ allowedSkills 字面引用（供第 2.5 步）
  $agentNames = @()
  $agentSkillRefs = @()
  if ($agentsDir -and (Test-Path $agentsDir)) {
    foreach ($f in (Get-ChildItem $agentsDir -Filter *.md)) {
      $atext = [System.IO.File]::ReadAllText($f.FullName)
      $nm = [regex]::Match($atext, '(?m)^name:\s*(.+)$')
      $agentName = if ($nm.Success) { $nm.Groups[1].Value.Trim() } else { $f.BaseName }
      $agentNames += $agentName
      $am = [regex]::Match($atext, '(?m)^allowedSkills:\s*(.+)$')
      if ($am.Success) {
        foreach ($tok in ($am.Groups[1].Value -split ',')) {
          $tok = $tok.Trim()
          if ($tok -eq '' -or $tok -match '\{\{') { continue }  # 占位符交由初始化替换，跳过
          $agentSkillRefs += [pscustomobject]@{ Agent = $agentName; Skill = $tok }
        }
      }
    }
  }

  # 1. SKILL 节点集 vs 节点表
  if ($skillsDir -and (Test-Path $skillsDir)) {
    $skillPath = Join-Path $skillsDir 'requirement-pipeline\SKILL.md'
    if (Test-Path $skillPath) {
      $stext = [System.IO.File]::ReadAllText($skillPath)
      $skillIds = @([regex]::Matches($stext, '(?m)^###\s+(S\d+|G\d+|B\d+)') | ForEach-Object { $_.Groups[1].Value } | Sort-Object -Unique)
      $missing = @($nodeIds | Where-Object { $skillIds -notcontains $_ })
      $extra = @($skillIds | Where-Object { $nodeIds -notcontains $_ })
      if ($missing.Count -gt 0) { Write-Host "  DRIFT: 节点表有、SKILL 缺: $($missing -join ', ')"; $drift = $true }
      if ($extra.Count -gt 0) { Write-Host "  DRIFT: SKILL 有、节点表缺: $($extra -join ', ')"; $drift = $true }
    } else { Write-Host '  WARN: SKILL.md not found, skip SKILL drift check' }
  }

  # 1.5 阶段 switch 的 case 集合 == 节点表（不核对 case 内部断言）
  $selfText = if ($PSCommandPath) { [System.IO.File]::ReadAllText($PSCommandPath) } else { '' }
  if ($selfText) {
    $caseIds = @([regex]::Matches($selfText, "(?m)^    '([SGB]\d+)' \{") | ForEach-Object { $_.Groups[1].Value } | Sort-Object -Unique)
    $missingCase = @($nodeIds | Where-Object { $caseIds -notcontains $_ })
    $extraCase = @($caseIds | Where-Object { $nodeIds -notcontains $_ })
    if ($missingCase.Count -gt 0) { Write-Host "  DRIFT: 节点表有、阶段 switch 缺 case: $($missingCase -join ', ')"; $drift = $true }
    if ($extraCase.Count -gt 0) { Write-Host "  DRIFT: 阶段 switch 有、节点表缺: $($extraCase -join ', ')"; $drift = $true }
  }

  # 2. 节点表责任角色 ⊆ agents（单向：责任角色的唯一真相源在节点表）
  foreach ($n in $script:nodes) {
    foreach ($r in ($n.Role -split '、')) {
      $r = $r.Trim()
      if ($r -eq '' -or $r -eq '人工') { continue }
      if ($agentNames -notcontains $r) { Write-Host "  DRIFT: 节点 $($n.Id) 责任角色无对应 agent: $r"; $drift = $true }
    }
  }

  # 2.5 allowedSkills 引用闭环：字面 skill 名 ⊆ skills 目录（占位符已跳过）
  if ($skillsDir -and (Test-Path $skillsDir)) {
    $availableSkills = @(Get-ChildItem $skillsDir -Directory | ForEach-Object { $_.Name })
    $manifestPath = Join-Path $frameworkRoot '.harness-init-manifest.json'
    if (Test-Path $manifestPath -PathType Leaf) {
      try {
        $manifest = Get-Content $manifestPath -Raw -Encoding UTF8 | ConvertFrom-Json
        $availableSkills += @($manifest.externalSkills | Where-Object { -not [string]::IsNullOrWhiteSpace([string]$_) })
      } catch {
        Write-Host "  DRIFT: 初始化资产清单无法解析: $manifestPath"; $drift = $true
      }
    }
    foreach ($ref in $agentSkillRefs) {
      if ($availableSkills -notcontains $ref.Skill) {
        Write-Host "  DRIFT: agent $($ref.Agent) allowedSkills 引用不存在的 skill: $($ref.Skill)"; $drift = $true
      }
    }
  }

  # 3. 画像注册表校验（字段合法性 + 节点 vs §三 标题）
  if ($profilePath -and (Test-Path $profilePath)) {
    $ptext = [System.IO.File]::ReadAllText($profilePath)
    $regNodes = @()
    $validHooks = @('@post-dev', '@post-review', '@post-integration')
    $seenPrio = @{}
    $inTable = $false
    foreach ($line in ($ptext -split "`r?`n")) {
      if ($line -match '扩展节点注册表') { $inTable = $true; continue }
      if ($inTable -and $line -match '^## ') { $inTable = $false }
      if (-not $inTable -or $line -notmatch '^\|') { continue }
      $cells = $line.Trim('|') -split '\|' | ForEach-Object { $_.Trim() }
      if ($cells.Count -lt 6) { continue }
      if ($cells[0] -match '^:?-+:?$' -or $cells[0] -eq '挂载点') { continue }
      $hook = $cells[0] -replace '`', ''; $prio = $cells[1]; $node = $cells[2] -replace '`', ''; $role = $cells[3] -replace '`', ''; $gate = $cells[5]
      # 跳过节点为空的行（模板占位行）
      if (-not $node -or $node -eq '—') { continue }
      # 门禁列：非空非 — 时须为无空白的合法台账标记名（供 Test-Gate 正则匹配）
      if ($gate -and $gate -ne '—' -and $gate -match '\s') { Write-Host "  DRIFT: 画像门禁名含空白: '$gate'（节点 $node）"; $drift = $true }
      # 挂载点合法性
      if ($validHooks -notcontains $hook) { Write-Host "  DRIFT: 画像挂载点非法: '$hook'（节点 $node）"; $drift = $true }
      # 优先级必须大于 0；按数值比较，避免 01 与 1 被当成不同优先级
      $prioValue = 0L
      if (-not [long]::TryParse($prio, [ref]$prioValue) -or $prioValue -le 0) { Write-Host "  DRIFT: 画像优先级必须是正整数: '$prio'（节点 $node）"; $drift = $true }
      else {
        $prioKey = "$hook|$prioValue"
        if ($seenPrio.ContainsKey($prioKey)) { Write-Host "  DRIFT: 画像同一挂载点优先级重复: $hook $prio（节点 $node）"; $drift = $true }
        else { $seenPrio[$prioKey] = $node }
      }
      # 责任角色 ⊆ agents ∪ 人工
      foreach ($r in ($role -split '、')) {
        $r = $r.Trim()
        if ($r -eq '' -or $r -eq '—' -or $r -eq '人工') { continue }
        if ($agentNames -notcontains $r) { Write-Host "  DRIFT: 画像责任角色无对应 agent: '$r'（节点 $node）"; $drift = $true }
      }
      $regNodes += $node
    }
    # 按父标题分段收集 §二 / §三 的 ### 标题
    $sec2Titles = @(); $sec3Titles = @(); $curSection = ''
    foreach ($line in ($ptext -split "`r?`n")) {
      if ($line -match '^##\s+一') { $curSection = '1'; continue }
      if ($line -match '^##\s+二') { $curSection = '2'; continue }
      if ($line -match '^##\s+三') { $curSection = '3'; continue }
      if ($line -match '^##\s+') { $curSection = ''; continue }
      if ($line -match '^###\s+(.+)$') {
        if ($curSection -eq '2') { $sec2Titles += $Matches[1].Trim() }
        elseif ($curSection -eq '3') { $sec3Titles += $Matches[1].Trim() }
      }
    }
    # §二 节点 ID 校验：标题首 token 必须 ∈ 通用节点表
    foreach ($t in $sec2Titles) {
      $tok = ($t -split '\s+')[0]
      if ($tok -notmatch '^(S\d+|G\d+|B\d+)$') {
        Write-Host "  DRIFT: 画像 §二 小节标题无合法节点 ID: $t"; $drift = $true
      } elseif ($nodeIds -notcontains $tok) {
        Write-Host "  DRIFT: 画像 §二 覆盖不存在的节点: $t"; $drift = $true
      }
    }
    if ($regNodes.Count -eq 0) {
      Write-Host '  (画像注册表为空，跳过画像一致性校验)'
    } else {
      foreach ($rn in $regNodes) {
        if ($sec3Titles -notcontains $rn) { Write-Host "  DRIFT: 画像注册表节点无 §三 流程: $rn"; $drift = $true }
      }
      foreach ($st in $sec3Titles) {
        if ($regNodes -notcontains $st) { Write-Host "  DRIFT: 画像 §三 流程无注册表登记: $st"; $drift = $true }
      }
    }
  }

  if (Test-BootstrapSummaryDrift) { $drift = $true }

  if ($drift) { Write-Host '  => DRIFT detected'; return $false }
  Write-Host '  => OK (no drift)'
  return $true
}

# ============ 结果收集 ============
$script:results = New-Object System.Collections.ArrayList
function Add-Result([string]$StageId, [string]$Item, [string]$Status, [string]$Detail) {
  [void]$script:results.Add([pscustomobject]@{ Stage = $StageId; Item = $Item; Status = $Status; Detail = $Detail })
}

# ============ Test-* 原语 ============
function Test-Rel([string]$StageId, [string]$Rel, [string]$Kind = 'file', [string]$Label = '') {
  $name = if ($Label) { $Label } else { $Rel }
  $full = Join-Path $ChangeDir $Rel
  if ($Kind -eq 'file') {
    if (Test-Path $full -PathType Leaf) { Add-Result $StageId $name 'PASS' '' }
    else { Add-Result $StageId $name 'MISSING' 'file not found' }
  }
  elseif ($Kind -eq 'dir') {
    if (Test-Path $full -PathType Container) { Add-Result $StageId $name 'PASS' '' }
    else { Add-Result $StageId $name 'MISSING' 'directory not found' }
  }
  else {
    $ok = (Test-Path $full -PathType Container) -and ((Get-ChildItem $full -Force -ErrorAction SilentlyContinue | Measure-Object).Count -gt 0)
    if ($ok) { Add-Result $StageId $name 'PASS' '' }
    else { Add-Result $StageId $name 'MISSING' 'directory missing or empty' }
  }
}

function Test-Glob([string]$StageId, [string]$Pattern, [int]$Min = 1) {
  $full = Join-Path $ChangeDir $Pattern
  $items = @(Get-ChildItem -Path $full -File -ErrorAction SilentlyContinue)
  if ($items.Count -ge $Min) { Add-Result $StageId $Pattern 'PASS' "$($items.Count) file(s)" }
  else { Add-Result $StageId $Pattern 'MISSING' "expected >= $Min, found $($items.Count)" }
}

function Test-Content([string]$StageId, [string]$Rel, [string]$Pattern, [string]$Label) {
  $full = Join-Path $ChangeDir $Rel
  if (-not (Test-Path $full -PathType Leaf)) { Add-Result $StageId $Label 'MISSING' "$Rel not found"; return }
  $text = [System.IO.File]::ReadAllText($full)
  if ($text -match $Pattern) { Add-Result $StageId $Label 'PASS' '' }
  else { Add-Result $StageId $Label 'MISSING' "required text not found in $Rel" }
}

function Test-ConclusionPass([string]$StageId, [string]$Rel, [string]$Conclusion, [string]$Label) {
  $full = Join-Path $ChangeDir $Rel
  if (-not (Test-Path $full -PathType Leaf)) { Add-Result $StageId $Label 'MISSING' "$Rel not found"; return }
  $text = [System.IO.File]::ReadAllText($full)
  $rx = '(?ms)##\s*结论\s*\r?\n\s*' + [regex]::Escape($Conclusion) + '(?=\s|$|[:：—–])[^\r\n]*$'
  if ($text -match $rx) { Add-Result $StageId $Label 'PASS' '' }
  else { Add-Result $StageId $Label 'MISSING' "no exact $Conclusion conclusion immediately under ## 结论" }
}

function Test-IsExplicitNA([string]$FullPath, [string]$Marker) {
  if (-not (Test-Path $FullPath -PathType Leaf)) { return $false }
  $text = [System.IO.File]::ReadAllText($FullPath)
  $markerPattern = '(?m)^\s*' + [regex]::Escape($Marker) + '\s*[:：]\s*N/A\s*$'
  $hasReason = $text -match '(?m)^\s*(?:理由|依据)\s*[:：]\s*\S+'
  return ($text -match $markerPattern) -and $hasReason
}

function Test-IsHumanConfirmedNA([string]$FullPath, [string]$Marker) {
  if (-not (Test-IsExplicitNA $FullPath $Marker)) { return $false }
  $text = [System.IO.File]::ReadAllText($FullPath)
  return $text -match '(?m)^\s*(?:理由|依据)\s*[:：]\s*(?:(?:用户|人工)(?:明确)?确认)\s*\S+'
}

function Test-RequirementSide([string]$StageId, [string]$Rel) {
  $full = Join-Path $ChangeDir $Rel
  if (-not (Test-Path $full -PathType Leaf)) { Add-Result $StageId "$Rel (plain-text)" 'MISSING' 'file not found'; return }
  if (Test-IsHumanConfirmedNA $full '本端范围') {
    Add-Result $StageId "${Rel}: N/A" 'PASS' 'no endpoint scope with human-confirmed rationale'
    return
  }
  Test-PlainText $StageId $Rel
  Test-Content $StageId $Rel '## 本端口径' "${Rel}: 本端口径 section"
  Test-Content $StageId $Rel '## 本端验收标准 AC' "${Rel}: acceptance criteria section"
}

function Test-ApiContractScope([string]$StageId) {
  $dir = Join-Path $ChangeDir 'api-contract'
  if (-not (Test-Path $dir -PathType Container)) { Add-Result $StageId 'api-contract/' 'MISSING' 'directory not found'; return }
  $apiFiles = @(Get-ChildItem $dir -Recurse -File -Filter *.md -ErrorAction SilentlyContinue | Where-Object { $_.Name -ne 'README.md' })
  $readme = Join-Path $dir 'README.md'
  if ($apiFiles.Count -gt 0) {
    if (Test-IsExplicitNA $readme 'API-CONTRACT') { Add-Result $StageId 'api-contract/' 'MISSING' 'interface documents conflict with API-CONTRACT: N/A'; return }
    Add-Result $StageId 'api-contract/' 'PASS' "$($apiFiles.Count) interface document(s)"; return
  }
  if (Test-IsExplicitNA $readme 'API-CONTRACT') { Add-Result $StageId 'api-contract/' 'PASS' 'N/A with rationale'; return }
  Add-Result $StageId 'api-contract/' 'MISSING' 'write interface contracts or README with API-CONTRACT: N/A and a reason'
}

function Test-SchemaScope([string]$StageId) {
  $dir = Join-Path $ChangeDir 'schema'
  $sqlFiles = @(Get-ChildItem $dir -Recurse -File -Filter *.sql -ErrorAction SilentlyContinue)
  $readme = Join-Path $dir 'README.md'
  if ($sqlFiles.Count -gt 0) {
    if (Test-IsExplicitNA $readme 'SCHEMA') { Add-Result $StageId 'schema/' 'MISSING' 'SQL files conflict with SCHEMA: N/A'; return }
    Add-Result $StageId 'schema/' 'PASS' "$($sqlFiles.Count) SQL file(s)"; return
  }
  if (Test-IsExplicitNA $readme 'SCHEMA') { Add-Result $StageId 'schema/' 'PASS' 'N/A with rationale'; return }
  Add-Result $StageId 'schema/' 'MISSING' 'write SQL files or schema/README.md with SCHEMA: N/A and a reason'
}

function Test-MocksScope([string]$StageId) {
  $dir = Join-Path $ChangeDir 'mocks'
  $jsonFiles = @(Get-ChildItem $dir -Recurse -File -Filter *.json -ErrorAction SilentlyContinue)
  $readme = Join-Path $dir 'README.md'
  if ($jsonFiles.Count -gt 0) {
    if (Test-IsExplicitNA $readme 'MOCKS') { Add-Result $StageId 'mocks/' 'MISSING' 'mock files conflict with MOCKS: N/A'; return }
    Add-Result $StageId 'mocks/' 'PASS' "$($jsonFiles.Count) mock file(s)"; return
  }
  if (Test-IsExplicitNA $readme 'MOCKS') { Add-Result $StageId 'mocks/' 'PASS' 'N/A with rationale'; return }
  Add-Result $StageId 'mocks/' 'MISSING' 'write mock JSON files or mocks/README.md with MOCKS: N/A and a reason'
}

function Test-UiBaseline([string]$StageId) {
  $path = Join-Path $ChangeDir 'ui-baseline.md'
  $hasNA = Test-IsHumanConfirmedNA $path 'UI'
  if ((Test-IsExplicitNA $path 'UI') -and -not $hasNA) {
    Add-Result $StageId 'ui-baseline.md: UI N/A' 'MISSING' 'no-UI scope must be explicitly confirmed by a user or human approver'; return
  }
  if ($hasNA) {
    if ((Test-Path $path -PathType Leaf) -and ([System.IO.File]::ReadAllText($path) -match '状态矩阵')) {
      Add-Result $StageId 'ui-baseline.md' 'MISSING' 'status matrix conflicts with UI: N/A'
    } else { Add-Result $StageId 'ui-baseline.md' 'PASS' 'N/A with rationale' }
    return
  }
  Test-Content $StageId 'ui-baseline.md' '状态矩阵' 'ui-baseline.md: status matrix section'
}

function Test-UiAcceptance([string]$StageId) {
  $path = Join-Path $ChangeDir 'acceptance-ui.md'
  if (-not (Test-Path $path -PathType Leaf)) { Add-Result $StageId 'acceptance-ui.md' 'MISSING' 'file not found'; return }
  $text = [System.IO.File]::ReadAllText($path)
  if ($text -match '(?ms)##\s*结论\s*\r?\n\s*UI验收：N/A(?=\s|$|[:：—–])') {
    if (Test-IsHumanConfirmedNA $path 'UI验收') { Add-Result $StageId 'acceptance-ui.md: UI验收 N/A' 'PASS' 'N/A with human-confirmed rationale' }
    else { Add-Result $StageId 'acceptance-ui.md: UI验收 N/A' 'MISSING' 'N/A requires a human-confirmed no-UI scope rationale' }
    return
  }
  if ($text -notmatch '(?s)##\s*结论\s*\r?\n\s*UI验收：Pass(?=\s|$|[:：—–])') { Add-Result $StageId 'acceptance-ui.md: Pass' 'MISSING' 'expected an exact UI验收：Pass conclusion under ## 结论'; return }
  if ($text -notmatch '(岗位操作|操作步骤|调用方操作)') { Add-Result $StageId 'acceptance-ui.md: 操作记录' 'MISSING' 'operation evidence heading not found'; return }
  Add-Result $StageId 'acceptance-ui.md' 'PASS' ''
}

function Test-ProductAcceptance([string]$StageId) {
  $path = Join-Path $ChangeDir 'acceptance-product.md'
  if (-not (Test-Path $path -PathType Leaf)) { Add-Result $StageId 'acceptance-product.md' 'MISSING' 'file not found'; return }
  $text = [System.IO.File]::ReadAllText($path)
  if ($text -match '(?ms)##\s*结论\s*\r?\n\s*产品验收：N/A(?=\s|$|[:：—–])') {
    if (Test-IsHumanConfirmedNA $path '产品验收') { Add-Result $StageId 'acceptance-product.md: N/A' 'PASS' 'no product-facing behavior with human-confirmed rationale' }
    else { Add-Result $StageId 'acceptance-product.md: N/A' 'MISSING' 'N/A requires confirmed scope rationale' }
    return
  }
  Test-ConclusionPass $StageId 'acceptance-product.md' '产品验收：Pass' 'acceptance-product.md: Pass'
  Test-Content $StageId 'acceptance-product.md' '(岗位操作|操作步骤|调用方操作)' 'acceptance-product.md: operation evidence'
}

function Test-PlainText([string]$StageId, [string]$Rel) {
  $full = Join-Path $ChangeDir $Rel
  if (-not (Test-Path $full -PathType Leaf)) { Add-Result $StageId "$Rel (plain-text)" 'MISSING' 'file not found'; return }
  $text = [System.IO.File]::ReadAllText($full)
  $m = [regex]::Matches($text, '<(h[1-6]|p|ul|ol|li|table|tr|td|th|div|span|strong|b|em|br|img|code)[\s/>]')
  if ($m.Count -eq 0) { Add-Result $StageId "$Rel (plain-text)" 'PASS' 'no HTML tag residue' }
  else { Add-Result $StageId "$Rel (plain-text)" 'MISSING' "HTML tag residue: $($m.Count) occurrence(s)" }
}

function Test-Images([string]$StageId) {
  $rel = 'requirement-assets/index.md'
  $full = Join-Path $ChangeDir $rel
  if (-not (Test-Path $full -PathType Leaf)) {
    Add-Result $StageId 'requirement-assets/index.md' 'MISSING' 'not found'
    return
  }
  $text = [System.IO.File]::ReadAllText($full)
  $m = [regex]::Match($text, '(?m)^[ \t]*IMAGES[ \t]*:.*$')
  if (-not $m.Success) { Add-Result $StageId 'IMAGES: marker' 'MISSING' 'no IMAGES: line'; return }
  $line = $m.Value.Trim()
  if ($line -match 'decision[ \t]*=[ \t]*PENDING') {
    Add-Result $StageId 'IMAGES: decision' 'BLOCKED' 'decision=PENDING - waiting for human'
  }
  elseif ($line -match 'decision[ \t]*=[ \t]*NO_UI') {
    if ($text -match '(?m)^\s*依据\s*[:：]\s*(?:(?:用户|人工)(?:明确)?确认)\s*\S+|^\s*(?:用户|人工)(?:明确)?确认\s*[:：]\s*\S+') { Add-Result $StageId 'IMAGES: decision' 'PASS' $line }
    else { Add-Result $StageId 'IMAGES: decision' 'MISSING' 'NO_UI requires a rationale and human confirmation' }
  }
  elseif ($line -match 'decision[ \t]*=[ \t]*(AUTO|SUPPLEMENT|FALLBACK|DESIGN|NO_UI)') {
    $refs = @([regex]::Matches($text, 'requirement-assets/[^\s\)\]"<>]+\.(?:png|jpg|jpeg)') | ForEach-Object { $_.Value } | Sort-Object -Unique)
    if ($line -match 'decision[ \t]*=[ \t]*(AUTO|SUPPLEMENT|FALLBACK)' -and $refs.Count -eq 0) { Add-Result $StageId 'IMAGES: decision' 'MISSING' 'image decision requires at least one screenshot reference' }
    else {
      $missing = @($refs | Where-Object { -not (Test-Path (Join-Path $ChangeDir $_) -PathType Leaf) })
      if ($missing.Count -eq 0) { Add-Result $StageId 'IMAGES: decision' 'PASS' $line }
      else { Add-Result $StageId 'IMAGES: decision' 'MISSING' ('unresolved screenshot: ' + ($missing -join ', ')) }
    }
  }
  else { Add-Result $StageId 'IMAGES: decision' 'MISSING' "unsupported marker: $line" }
}

function Test-ImageRefs([string]$StageId, [string]$Rel) {
  $idx = Join-Path $ChangeDir 'requirement-assets/index.md'
  $uiDesign = Join-Path $ChangeDir 'ui-design.md'
  $decisionSkip = (Test-Path $idx -PathType Leaf) -and ([System.IO.File]::ReadAllText($idx) -match 'decision[ \t]*=[ \t]*(FALLBACK|DESIGN|NO_UI)')
  $uiNotApplicable = Test-IsHumanConfirmedNA (Join-Path $ChangeDir 'ui-baseline.md') 'UI'
  $designed = (Test-Path $uiDesign -PathType Leaf) -and ([System.IO.File]::ReadAllText($uiDesign).Contains('UI-DESIGN: DESIGNED'))
  if ($decisionSkip -or $designed -or $uiNotApplicable) {
    Add-Result $StageId "$Rel image refs" 'PASS' 'skipped - no screenshot baseline'
    return
  }
  $full = Join-Path $ChangeDir $Rel
  if (-not (Test-Path $full -PathType Leaf)) { Add-Result $StageId "$Rel image refs" 'MISSING' "$Rel not found"; return }
  $text = [System.IO.File]::ReadAllText($full)
  $refs = @([regex]::Matches($text, 'requirement-assets/[^\s\)\]"]+\.(?:png|jpg|jpeg)') | ForEach-Object { $_.Value } | Sort-Object -Unique)
  if ($refs.Count -eq 0) { Add-Result $StageId "$Rel image refs" 'MISSING' 'no requirement-assets/*.png reference'; return }
  $missing = @($refs | Where-Object { -not (Test-Path (Join-Path $ChangeDir $_) -PathType Leaf) })
  if ($missing.Count -eq 0) { Add-Result $StageId "$Rel image refs" 'PASS' "$($refs.Count) ref(s) resolved" }
  else { Add-Result $StageId "$Rel image refs" 'MISSING' ('unresolved: ' + ($missing -join ', ')) }
}

function Test-UiDesign([string]$StageId) {
  $full = Join-Path $ChangeDir 'ui-design.md'
  if (-not (Test-Path $full -PathType Leaf)) { return }
  $text = [System.IO.File]::ReadAllText($full)
  $designed = $text.Contains('UI-DESIGN: DESIGNED')
  $skip = $text.Contains('UI-DESIGN: SKIP')
  $index = Join-Path $ChangeDir 'requirement-assets/index.md'
  $baseline = Join-Path $ChangeDir 'ui-baseline.md'
  $noUi = ((Test-Path $index -PathType Leaf) -and ([System.IO.File]::ReadAllText($index) -match 'decision[ \t]*=[ \t]*NO_UI')) -or (Test-IsHumanConfirmedNA $baseline 'UI')
  if ($designed -and $noUi) {
    Add-Result $StageId 'ui-design.md: marker' 'MISSING' 'DESIGNED conflicts with the confirmed no-UI scope'
    return
  }
  if ($designed -and $skip) {
    Add-Result $StageId 'ui-design.md: marker' 'MISSING' 'both SKIP and DESIGNED'
    return
  }
  if ($skip) {
    $hasSource = $text -match 'requirement-assets/[^\s\)\]"<>]+\.(?:png|jpg|jpeg)' -or ($noUi -and $text -match '(?m)^\s*依据\s*[:：]\s*\S+')
    if ($hasSource) { Add-Result $StageId 'ui-design.md: SKIP' 'PASS' ''; return }
    Add-Result $StageId 'ui-design.md: SKIP' 'MISSING' 'SKIP requires an image source or a reasoned no-UI decision'; return
  }
  if ($designed) {
    if ($text.Contains('状态')) { Add-Result $StageId 'ui-design.md: DESIGNED' 'PASS' '' }
    else { Add-Result $StageId 'ui-design.md: DESIGNED' 'MISSING' 'designed pages missing 状态' }
    return
  }
  Add-Result $StageId 'ui-design.md: marker' 'MISSING' 'expected UI-DESIGN: SKIP or UI-DESIGN: DESIGNED'
}

function Test-Gate([string]$GateId) {
  $log = Join-Path $ChangeDir 'pipeline-log.md'
  if (-not (Test-Path $log -PathType Leaf)) { Add-Result 'GATE' $GateId 'MISSING' 'pipeline-log.md not found'; return }
  $text = [System.IO.File]::ReadAllText($log)
  $gatePrefix = '(?m)^\s*' + [regex]::Escape($GateId) + '\s*:\s*PASS'
  $replyPattern = '(?:"[^"\r\n]*\S[^"\r\n]*"|“[^”\r\n]*\S[^”\r\n]*”|[^\s"''“][^\r\n]*)'
  $rx = '(?m)^\s*' + [regex]::Escape($GateId) + '\s*:\s*PASS\s*\r?\n\s*人工答复(?:\s*\(原文\))?\s*[:：]\s*' + $replyPattern
  if ($text -match $rx) { Add-Result 'GATE' $GateId 'PASS' 'PASS marker with adjacent human reply' }
  elseif ($text -notmatch $gatePrefix) { Add-Result 'GATE' $GateId 'MISSING' ("no '" + $GateId + ": PASS' record") }
  else { Add-Result 'GATE' $GateId 'MISSING' 'PASS marker lacks a recorded human reply; agent self-approval is not accepted' }
}

function Test-NoDmlPending([string]$StageId) {
  $designDir = Join-Path $ChangeDir 'design'
  if (-not (Test-Path $designDir -PathType Container)) { Add-Result $StageId 'DML 回填' 'MISSING' 'design/ not found'; return }
  $files = @(Get-ChildItem $designDir -Recurse -File -Filter *.md -ErrorAction SilentlyContinue)
  $pending = @($files | Where-Object { ([System.IO.File]::ReadAllText($_.FullName) -match '待回填') })
  if ($pending.Count -eq 0) { Add-Result $StageId 'DML 回填' 'PASS' 'no pending DML' }
  else { Add-Result $StageId 'DML 回填' 'MISSING' "$($pending.Count) file(s) still 待回填" }
}

function Test-OpenTasks([hashtable]$Stack, [string]$Role) {
  if (-not $Stack.ContainsKey($Role)) { return $false }
  return @($Stack[$Role] | Where-Object { $_ -ne '' }).Count -gt 0
}

function Test-MembersStatus([string]$StageId) {
  $file = Join-Path $ChangeDir 'members-status.md'
  $dispatchedQueue = @()
  $dispatchedIds = @()
  $busyRoles = @()
  $idleRoles = @()
  $terminatedRoles = @()
  $statusRoles = @{}
  $statusSeen = $false

  # 1. 状态表 + 挂起队列（文件存在才校验）
  if (Test-Path $file -PathType Leaf) {
    $lines = [System.IO.File]::ReadAllLines($file)
    $section = ''
    $statusHeaderOk = $false
    $queueHeaderOk = $false
    $enumErr = @()

    foreach ($line in $lines) {
      if ($line -match '^##\s*状态') { $section = '状态'; continue }
      if ($line -match '^##\s*挂起队列') { $section = '队列'; continue }
      if ($line -match '^##\s+') { $section = ''; continue }
      if ($line -notmatch '^\|') { continue }
      if ($line -match '^\|[\s\-:]*\|') { continue }

      $cells = @($line.Trim('|') -split '\|' | ForEach-Object { $_.Trim() })

      if ($section -eq '状态') {
        if ($cells[0] -eq '成员') {
          if ($cells.Count -ge 4) { $statusHeaderOk = $true }
          continue
        }
        if ($cells.Count -ge 2) {
          $role = ($cells[0] -replace '@', '' -replace '`', '').Trim()
          $st = ($cells[1] -replace '`', '')
          if (-not $role) { $enumErr += '成员名为空' }
          elseif ($statusRoles.ContainsKey($role)) { $enumErr += "成员状态重复: '$role'" }
          elseif ($st -notin @('idle', 'busy', 'terminated')) { $enumErr += "成员状态非法: '$st'" }
          else {
            $statusRoles[$role] = $st
            if ($st -eq 'busy') { $busyRoles += $role }
            elseif ($st -eq 'idle') { $idleRoles += $role }
            else { $terminatedRoles += $role }
          }
        }
      }
      elseif ($section -eq '队列') {
        if ($cells[0] -eq '任务标识') {
          if ($cells.Count -ge 7) { $queueHeaderOk = $true }
          continue
        }
        if ($cells.Count -ge 7) {
          $qs = $cells[6] -replace '`', ''
          if ($qs -notin @('待复核', '已转发', '已丢弃')) { $enumErr += "挂起条目状态非法: '$qs'" }
          elseif ($qs -eq '已转发') {
            $queueTask = ($cells[0] -replace '`', '').Trim()
            $queueRole = ($cells[1] -replace '@', '' -replace '`', '').Trim()
            if (-not $queueTask -or -not $queueRole) { $enumErr += '已转发挂起条目缺任务标识或目标' }
            else { $dispatchedQueue += "$queueRole|$queueTask" }
          }
        }
      }
    }

    if ($statusHeaderOk) { Add-Result $StageId 'members-status.md: 状态表' 'PASS' '' }
    else { Add-Result $StageId 'members-status.md: 状态表' 'MISSING' 'no 状态 table (4 cols)' }
    if ($queueHeaderOk) { Add-Result $StageId 'members-status.md: 挂起队列表' 'PASS' '' }
    else { Add-Result $StageId 'members-status.md: 挂起队列表' 'MISSING' 'no 挂起队列 table (7 cols)' }
    foreach ($e in $enumErr) { Add-Result $StageId "members-status.md: $e" 'MISSING' '' }
    $statusSeen = $true
  }

  # 2. 按 pipeline-log 的 MEMBER 行重放未完成任务
  $stack = @{}
  $log = Join-Path $ChangeDir 'pipeline-log.md'
  if (Test-Path $log -PathType Leaf) {
    $ltext = [System.IO.File]::ReadAllText($log)
    $memberLines = @($ltext -split "`r?`n" | Where-Object { $_ -match '^\s*MEMBER\s*:' })
    if ($memberLines.Count -gt 0) {
      $busyErr = @()
      $doneErr = @()

      foreach ($line in $memberLines) {
        $m = [regex]::Match($line, '^\s*MEMBER\s*:\s*(SPAWNED|DISPATCH|DONE|TERMINATED)\s*(.*)$')
        if (-not $m.Success) { $busyErr += "MEMBER 台账格式非法: $($line.Trim())"; continue }
        $op = $m.Groups[1].Value
        $parts = $m.Groups[2].Value.Trim() -split '\s+'
        $role = ($parts[0] -replace '@', '')
        $task = if ($parts.Count -ge 2) { $parts[1] } else { '' }
        if (-not $role -or -not $task) { $busyErr += "MEMBER $op 缺角色或任务标识: $($line.Trim())"; continue }

        switch ($op) {
          'SPAWNED' {
            if (Test-OpenTasks $stack $role) { $busyErr += "$role busy 投递/重复派工: $task（已有未完成任务）" }
            if (-not $stack.ContainsKey($role)) { $stack[$role] = @() }
            $stack[$role] = @($stack[$role]) + $task
          }
          'DISPATCH' {
            $dispatchedIds += "$role|$task"
            if (Test-OpenTasks $stack $role) { $busyErr += "$role busy 投递/重复派工: $task（已有未完成任务）" }
            if (-not $stack.ContainsKey($role)) { $stack[$role] = @() }
            $stack[$role] = @($stack[$role]) + $task
          }
          'DONE' {
            if ($stack.ContainsKey($role) -and @($stack[$role]) -contains $task) {
              $stack[$role] = @($stack[$role] | Where-Object { $_ -ne $task })
            } else { $doneErr += "$role DONE 无对应派工: $task" }
          }
          'TERMINATED' {
            if ($stack.ContainsKey($role) -and @($stack[$role]) -contains $task) {
              $stack[$role] = @($stack[$role] | Where-Object { $_ -ne $task })
            } else { $busyErr += "$role TERMINATED 无对应未完成派工: $task" }
          }
        }
      }

      if ($busyErr.Count -eq 0) { Add-Result $StageId 'members-status.md: busy 投递检查' 'PASS' '' }
      else { foreach ($e in $busyErr) { Add-Result $StageId "members-status.md: 对账" 'MISSING' $e } }
      if ($doneErr.Count -eq 0) { Add-Result $StageId 'members-status.md: DONE 对账' 'PASS' '' }
      else { foreach ($e in $doneErr) { Add-Result $StageId "members-status.md: 对账" 'MISSING' $e } }
    }
  }

  # 3. 状态表 busy/idle 与未完成 SPAWNED/DISPATCH 对齐
  if ($statusSeen) {
    $stateErr = @()
    foreach ($role in $busyRoles) {
      if (-not (Test-OpenTasks $stack $role)) { $stateErr += "状态表 busy 但无未完成 SPAWNED/DISPATCH: $role" }
    }
    foreach ($role in $idleRoles) {
      if (Test-OpenTasks $stack $role) { $stateErr += "状态表 idle 仍有未完成派工: $role" }
    }
    foreach ($role in $terminatedRoles) {
      if (Test-OpenTasks $stack $role) { $stateErr += "状态表 terminated 仍有未完成派工: $role" }
    }
    foreach ($role in @($stack.Keys)) {
      if (-not (Test-OpenTasks $stack $role)) { continue }
      if (-not $statusRoles.ContainsKey($role)) { $stateErr += "有未完成派工但状态表缺少成员: $role" }
      elseif ($statusRoles[$role] -ne 'busy') { $stateErr += "有未完成派工但状态不是 busy: $role=$($statusRoles[$role])" }
    }
    if ($stateErr.Count -eq 0) { Add-Result $StageId 'members-status.md: 状态与台账' 'PASS' '' }
    else { foreach ($e in $stateErr) { Add-Result $StageId "members-status.md: 对账" 'MISSING' $e } }
  }

  # 4. 挂起队列「已转发」必须有 MEMBER: DISPATCH
  if ($dispatchedQueue.Count -gt 0) {
    $missing = @($dispatchedQueue | Where-Object { $dispatchedIds -notcontains $_ })
    if ($missing.Count -eq 0) { Add-Result $StageId 'members-status.md: 转发台账' 'PASS' '' }
    else { foreach ($m in $missing) { Add-Result $StageId "members-status.md: 对账" 'MISSING' "转发缺 DISPATCH: $m" } }
  }
}

function Test-ContractCoverage([string]$StageId) {
  $specsDir = Join-Path $ChangeDir 'specs'
  $ifaceDir = Join-Path $ChangeDir 'api-contract'
  if (-not (Test-Path $specsDir -PathType Container)) { return }
  if (-not (Test-Path $ifaceDir -PathType Container)) { return }
  if (Test-IsExplicitNA (Join-Path $ifaceDir 'README.md') 'API-CONTRACT') { return }
  $specsText = ''
  foreach ($f in (Get-ChildItem $specsDir -Recurse -Filter *.md -ErrorAction SilentlyContinue)) {
    $specsText += [System.IO.File]::ReadAllText($f.FullName) + "`n"
  }
  $acIds = @([regex]::Matches($specsText, '\bAC-[A-Za-z0-9-]+') | ForEach-Object { $_.Value } | Sort-Object -Unique)
  if ($acIds.Count -eq 0) { Add-Result $StageId 'api-contract: AC 覆盖' 'PASS' 'specs 无 AC 标识，跳过'; return }
  $contractText = ''
  foreach ($f in (Get-ChildItem $ifaceDir -Filter *.md -ErrorAction SilentlyContinue)) {
    $contractText += [System.IO.File]::ReadAllText($f.FullName) + "`n"
  }
  $missing = @($acIds | Where-Object { $contractText -notmatch [regex]::Escape($_) })
  if ($missing.Count -eq 0) { Add-Result $StageId 'api-contract: AC 覆盖' 'PASS' "$($acIds.Count) AC(s) 全覆盖" }
  else { Add-Result $StageId 'api-contract: AC 覆盖' 'MISSING' ("specs 有但契约无引用: " + ($missing -join ', ')) }
}

function Test-ContractSelfConsistency([string]$StageId) {
  $ifaceDir = Join-Path $ChangeDir 'api-contract'
  if (-not (Test-Path $ifaceDir -PathType Container)) { return }
  if (Test-IsExplicitNA (Join-Path $ifaceDir 'README.md') 'API-CONTRACT') { return }
  $readme = Join-Path $ifaceDir 'README.md'
  if (-not (Test-Path $readme -PathType Leaf)) { return }
  $rt = [System.IO.File]::ReadAllText($readme)
  $readmeFields = @()
  foreach ($line in ($rt -split "`r?`n")) {
    if ($line -notmatch '^\s*\|') { continue }
    foreach ($m in [regex]::Matches($line, '`([a-z][a-zA-Z0-9]{2,}(\.[a-zA-Z0-9]+)*)`')) {
      $readmeFields += $m.Groups[1].Value
    }
  }
  $readmeFields = @($readmeFields | Where-Object { $_ -notin @('true','false','null') } | Sort-Object -Unique)
  if ($readmeFields.Count -eq 0) { Add-Result $StageId 'api-contract: README↔逐接口自洽' 'PASS' 'README 无字段候选，跳过'; return }
  $all = ''
  foreach ($f in (Get-ChildItem $ifaceDir -Filter *.md -ErrorAction SilentlyContinue | Where-Object { $_.Name -ne 'README.md' })) {
    $all += [System.IO.File]::ReadAllText($f.FullName) + "`n"
  }
  $missing = @($readmeFields | Where-Object { $all -notmatch [regex]::Escape($_) })
  if ($missing.Count -eq 0) { Add-Result $StageId 'api-contract: README↔逐接口自洽' 'PASS' '' }
  else { Add-Result $StageId 'api-contract: README↔逐接口自洽' 'MISSING' ("README 出现但逐接口未列: " + ($missing -join ', ')) }
}

function Test-ContractChangeLedger([string]$StageId) {
  $ifaceDir = Join-Path $ChangeDir 'api-contract'
  $log = Join-Path $ChangeDir 'pipeline-log.md'
  if (-not (Test-Path $ifaceDir -PathType Container)) { return }
  if (Test-IsExplicitNA (Join-Path $ifaceDir 'README.md') 'API-CONTRACT') { return }
  if (-not (Test-Path $log -PathType Leaf)) { return }
  $contractText = ''
  foreach ($f in (Get-ChildItem $ifaceDir -Filter *.md -ErrorAction SilentlyContinue)) {
    $contractText += [System.IO.File]::ReadAllText($f.FullName) + "`n"
  }
  # 契约版本标记 v<major>.<minor> 冻结；minor ≥ 1 视为冻结后变更
  $changed = $false
  foreach ($m in [regex]::Matches($contractText, 'v([0-9]+)\.([0-9]+)\s*冻结')) {
    if ([int]$m.Groups[2].Value -ge 1) { $changed = $true; break }
  }
  if (-not $changed) { return }
  $ltext = [System.IO.File]::ReadAllText($log)
  if ($ltext -match '(?m)^\s*CONTRACT-CHANGE\s*:') {
    Add-Result $StageId '契约变更: 人工决策记录' 'PASS' '冻结后契约变更已有 CONTRACT-CHANGE 记录'
  } else {
    Add-Result $StageId '契约变更: 人工决策记录' 'MISSING' '契约版本已升级但 pipeline-log.md 无 CONTRACT-CHANGE 记录（未经人工决策）'
  }
}

function Test-Whitelist {
  $items = Get-ChildItem -Path $ChangeDir -Force -ErrorAction SilentlyContinue
  foreach ($item in $items) {
    if ($item.PSIsContainer) {
      if ($script:whitelist.Dirs -notcontains $item.Name) {
        Add-Result 'WHITELIST' $item.Name 'BLOCKED' 'directory not in whitelist'
      }
    } else {
      $ext = [System.IO.Path]::GetExtension($item.Name)
      if ($script:whitelist.Files -notcontains $item.Name -and $ext -ne '.sql') {
        Add-Result 'WHITELIST' $item.Name 'BLOCKED' 'file not in whitelist'
      }
    }
  }
}

# 派生：当前节点的顶层 .md 产物存在性
function Test-NodeMdFiles([string]$StageId) {
  $node = $script:nodes | Where-Object { $_.Id -eq $StageId }
  if (-not $node) { return }
  foreach ($tok in (Split-ArtifactTokens $node.Artifacts)) {
    if ($tok -match '\.md$') { Test-Rel $StageId $tok 'file' }
  }
}

# ============ 主流程 ============
if ($CheckDrift) {
  if (Test-Drift) { exit 0 } else { exit 2 }
}

if (-not $ChangeDir) {
  if (-not $ChangeId) { Write-Host 'ERROR: -ChangeId or -ChangeDir is required (or use -CheckDrift)'; exit 2 }
  $repoRoot = Split-Path -Parent (Split-Path -Parent (Split-Path -Parent (Split-Path -Parent $PSScriptRoot)))
  $ChangeDir = Join-Path (Join-Path $repoRoot 'openspec\changes') $ChangeId
}
if (-not (Test-Path $ChangeDir)) { Write-Host "ERROR: change dir not found: $ChangeDir"; exit 2 }

$nodeIds = @($script:nodes | ForEach-Object { $_.Id })
if ($Stage -ne 'ALL' -and $nodeIds -notcontains $Stage) {
  Write-Host "ERROR: unknown stage '$Stage' (valid: $($nodeIds -join ', '))"; exit 2
}

Write-Host "Change dir : $ChangeDir"
Write-Host "Stage(s)   : $Stage"
Write-Host ''

# -Stage ALL 时自动前置漂移自检
if ($Stage -eq 'ALL') {
  if (-not (Test-Drift)) { Write-Host ''; Write-Host 'BLOCKED - drift detected'; exit 2 }
}

$targets = if ($Stage -eq 'ALL') { $nodeIds } else { @($Stage) }

foreach ($s in $targets) {
  Test-NodeMdFiles $s
  switch ($s) {
    'S0' {
      Test-PlainText 'S0' 'requirement-parent.md'
      Test-RequirementSide 'S0' 'requirement-be.md'
      Test-RequirementSide 'S0' 'requirement-fe.md'
      Test-Content 'S0' 'pipeline-log.md' '(?m)^\s*TEAM\s*:' 'pipeline-log.md: TEAM record'
      Test-Content 'S0' 'pipeline-log.md' '(?m)^\s*ISSUE\s*:' 'pipeline-log.md: ISSUE source record'
      Test-Images 'S0'
    }
    'S1' { }
    'S10' { Test-UiDesign 'S10' }
    'S2' {
      Test-Glob 'S2' 'specs/*/spec.md'
      Test-UiBaseline 'S2'
      Test-ImageRefs 'S2' 'ui-baseline.md'
    }
    'G1' { }
    'S3' {
      Test-Rel 'S3' 'design/architecture.md'
      Test-Rel 'S3' 'design/feasibility.md'
      Test-ApiContractScope 'S3'
      Test-SchemaScope 'S3'
      Test-Content 'S3' 'design/architecture.md' '(重点方法|无重点方法)' 'design/architecture.md: key methods section'
      if (-not (Test-IsExplicitNA (Join-Path $ChangeDir 'api-contract/README.md') 'API-CONTRACT')) {
        Test-ContractCoverage 'S3'
        Test-ContractSelfConsistency 'S3'
      }
    }
    'G2' { }
    'B0' {
      Test-MocksScope 'B0'
    }
    'S4' { }
    'S5' {
      Test-ConclusionPass 'S5' 'verification.md' 'Pass' 'verification.md: Pass conclusion'
    }
    'S6' {
      Test-Rel 'S6' 'reviews' 'nonempty' 'reviews/'
    }
    'B1' {
      Test-NoDmlPending 'B1'
    }
    'S7' { }
    'S11' {
      Test-ProductAcceptance 'S11'
      Test-UiAcceptance 'S11'
    }
    'S8' {
      Test-Rel 'S8' 'api-documentation' 'nonempty' 'api-documentation/'
    }
    'S9' {
      Test-Content 'S9' 'pipeline-log.md' '(?m)^\s*ARCHIVE\s*:' 'pipeline-log.md: ARCHIVE record'
    }
    default { }
  }
}

# ============ 门禁台账校验（统一从真相源派生，不再手抄门禁名）============
# 通用门禁：节点表 Type=='G' 的「台账标记」列；扩展门禁：画像注册表「门禁」列。
# -Stage ALL 校验全部门禁；单 stage 仅校验该阶段自身门禁（若是门禁节点）。
$gateTargets = @()
if ($Stage -eq 'ALL') {
  $gateTargets = @(@($script:protocolGates) + @($script:profileGates) | Sort-Object -Unique)
} else {
  $sn = $script:nodes | Where-Object { $_.Id -eq $Stage -and $_.Type -eq 'G' }
  if ($sn -and $sn.Marker -and $sn.Marker -ne '—') {
    foreach ($g in ($sn.Marker -split '[/、]')) { $g = $g.Trim(); if ($g) { $gateTargets += $g } }
  }
}
foreach ($g in $gateTargets) { Test-Gate $g }

Test-Whitelist

Test-MembersStatus 'MEMBERS'

Test-ContractChangeLedger 'CONTRACT'

# 结构校验（dispatcher：结论层 + 分族校验器）
$validator = Join-Path $PSScriptRoot 'validate-artifacts.ps1'
& $validator -ChangeDir $ChangeDir -Artifact ALL *> $null
if ($LASTEXITCODE -ne 0) {
  Add-Result 'VALIDATE' 'artifact structure' 'BLOCKED' 'structure validation failed'
} else {
  Add-Result 'VALIDATE' 'artifact structure' 'PASS' ''
}

if ($script:results.Count -eq 0) { Write-Host 'No checks executed.'; exit 2 }

$script:results | Format-Table -AutoSize Stage, Item, Status, Detail

$pass = @($script:results | Where-Object { $_.Status -eq 'PASS' })
$fail = @($script:results | Where-Object { $_.Status -ne 'PASS' })

Write-Host ''
Write-Host ("Summary: {0} PASS / {1} MISSING" -f $pass.Count, $fail.Count)

if ($fail.Count -gt 0) {
  Write-Host ''
  Write-Host 'BLOCKED - missing items (stage exit not satisfied):'
  foreach ($f in $fail) { Write-Host ("  - [{0}] {1} : {2}" -f $f.Stage, $f.Item, $f.Detail) }
  exit 1
}

Write-Host 'OK - all required artifacts present.'
exit 0
