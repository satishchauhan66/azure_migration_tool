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

function Trim-MariaDbClientInstallTree {
    <#
    Keep bin/ (+ share/ for charsets). Drop mysql-test and other payloads that break
    NSIS (long paths) and inflate the setup installer.
    #>
    param([Parameter(Mandatory)][string]$ExtractedRoot)
    if (-not (Test-Path -LiteralPath $ExtractedRoot)) { return }
    foreach ($name in @(
            "mysql-test", "include", "scripts", "sql-bench", "cmake", "man", "docs", "lib"
        )) {
        $p = Join-Path $ExtractedRoot $name
        if (Test-Path -LiteralPath $p) {
            Remove-Item -LiteralPath $p -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
}

function Sync-MariaDbExtractMirror {
    param(
        [Parameter(Mandatory)][string]$SourceRoot,
        [Parameter(Mandatory)][string]$InstallerRoot,
        [Parameter(Mandatory)][string]$AppToolsRoot
    )
    New-Item -ItemType Directory -Force -Path (Split-Path $InstallerRoot -Parent) | Out-Null
    if (Test-Path $InstallerRoot) { Remove-Item -Recurse -Force $InstallerRoot }
    Copy-Item -LiteralPath $SourceRoot -Destination $InstallerRoot -Recurse -Force
    New-Item -ItemType Directory -Force -Path (Split-Path $AppToolsRoot -Parent) | Out-Null
    if (Test-Path $AppToolsRoot) { Remove-Item -Recurse -Force $AppToolsRoot }
    Copy-Item -LiteralPath $SourceRoot -Destination $AppToolsRoot -Recurse -Force
}