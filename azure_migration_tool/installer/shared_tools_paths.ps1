# Machine-wide migration tools root (all users on this PC).
# Default: C:\ProgramData\AzureMigrationTool\tools

function Get-SharedMigrationToolsRoot {
    if ($env:AMT_SHARED_TOOLS_ROOT) {
        return $env:AMT_SHARED_TOOLS_ROOT.Trim()
    }
    $pd = [Environment]::GetFolderPath("CommonApplicationData")
    if (-not $pd) { $pd = $env:ProgramData }
    if (-not $pd) { $pd = "C:\ProgramData" }
    return Join-Path $pd "AzureMigrationTool\tools"
}

function Ensure-SharedMigrationToolsDir {
    param([string]$RelativeDir)
    $root = Get-SharedMigrationToolsRoot
    $path = if ($RelativeDir) { Join-Path $root $RelativeDir } else { $root }
    New-Item -ItemType Directory -Force -Path $path | Out-Null
    Set-SharedMigrationToolsAcl -Path $path
    return $path
}

function Set-SharedMigrationToolsAcl {
    param([string]$Path)
    if (-not (Test-Path -LiteralPath $Path)) { return }
  try {
        & icacls $Path /inheritance:e /grant "Users:(OI)(CI)M" /T 2>$null | Out-Null
    } catch {
        # Non-fatal if icacls unavailable
    }
}