<#
.SYNOPSIS
  harness pipeline artifact format validator (dispatcher).

.DESCRIPTION
  Two layers: (1) generic conclusion-layer check on fixed-name artifacts,
  (2) dispatch to per-family structure validators under each artifact skill.
  Absent artifacts are skipped (existence is check-pipeline-artifacts.ps1's job).
  Exit 0 = all PASS, 1 = at least one MISSING/BLOCKED, 2 = usage error.

.EXAMPLE
  powershell -File .codebuddy/scripts/validate-artifacts.ps1 -ChangeId opportunity-create -Artifact ALL
  powershell -File .codebuddy/scripts/validate-artifacts.ps1 -ChangeId opportunity-create -Artifact design
#>
param(
  [string]$ChangeId,
  [string]$ChangeDir,
  [ValidateSet('requirement','design','delivery','verification','review-acceptance','archive','ALL')]
  [string]$Artifact = 'ALL'
)

$ErrorActionPreference = 'Stop'

# "conclusion" marker built via code points (script kept ASCII, no BOM needed)
$jielun = [string][char]0x7ed3 + [string][char]0x8bba
$conclusionMarker = '## ' + $jielun

if (-not $ChangeDir) {
  if (-not $ChangeId) { Write-Host 'ERROR: -ChangeId or -ChangeDir is required'; exit 2 }
  # 脚本位于 .codebuddy/spec-engineering/pipeline/scripts/，向上 4 级到仓库根
  $repoRoot = Split-Path -Parent (Split-Path -Parent (Split-Path -Parent (Split-Path -Parent $PSScriptRoot)))
  $ChangeDir = Join-Path (Join-Path $repoRoot 'openspec\changes') $ChangeId
}
if (-not (Test-Path $ChangeDir)) { Write-Host "ERROR: change dir not found: $ChangeDir"; exit 2 }

$failed = @()

# Layer 1: generic conclusion-layer check (skip absent artifacts)
$conclusionArtifacts = @(
  'requirement-parent.md','clarification.md','proposal.md',
  'ui-baseline.md','ui-design.md','be-implementation.md','frontend-contract-check.md','ui-mapping.md',
  'verification.md','verification-integration.md','acceptance-product.md','acceptance-ui.md','change-log.md','retrospective.md'
)
foreach ($name in $conclusionArtifacts) {
  $full = Join-Path $ChangeDir $name
  if (-not (Test-Path $full -PathType Leaf)) { continue }
  $t = [System.IO.File]::ReadAllText($full)
  if (-not $t.Contains($conclusionMarker)) {
    Write-Host "MISSING conclusion layer: $name"
    $failed += $name
  }
}

# Layer 2: dispatch to per-family structure validators
$skillMap = @{
  'requirement'       = 'requirement-artifact'
  'design'            = 'design-artifact'
  'delivery'          = 'delivery-artifact'
  'verification'      = 'verification-artifact'
  'review-acceptance' = 'review-acceptance-artifact'
  'archive'           = 'archive-artifact'
}
$targets = if ($Artifact -eq 'ALL') { $skillMap.Keys } else { @($Artifact) }

# 探测框架根（兼容框架源仓库 pipeline/scripts/ 与部署后 .codebuddy/spec-engineering/pipeline/scripts/ 两种布局）
$frameworkRoot = $null
$probeDir = $PSScriptRoot
for ($i = 0; $i -lt 6; $i++) {
  if ((Test-Path (Join-Path $probeDir 'agents')) -and (Test-Path (Join-Path $probeDir 'skills'))) { $frameworkRoot = $probeDir; break }
  $probeDir = Split-Path -Parent $probeDir
  if (-not $probeDir) { break }
}

foreach ($t in $targets) {
  $skill = $skillMap[$t]
  if ($frameworkRoot) {
    $script = Join-Path $frameworkRoot "skills\$skill\validate.ps1"
  } else {
    # 回退：部署后布局 .codebuddy/spec-engineering/pipeline/scripts/ 向上 3 级到 .codebuddy 再进 skills/
    $dotCodebuddy = Split-Path -Parent (Split-Path -Parent (Split-Path -Parent $PSScriptRoot))
    $script = Join-Path $dotCodebuddy "skills\$skill\validate.ps1"
  }
  Write-Host "== $t ($skill) =="
  & $script -ChangeDir $ChangeDir
  if ($LASTEXITCODE -ne 0) { $failed += "$t-family" }
}

if ($failed.Count) {
  Write-Host ''
  Write-Host 'BLOCKED - validation failed:'
  $failed | ForEach-Object { Write-Host "  - $_" }
  exit 1
}
Write-Host 'OK - all present artifacts valid.'
exit 0
