# Download MariaDB 10.1.48 Windows x64 client for dumps from MySQL/MariaDB 10.1 and older sources.
# Mirrored to installer\ and app\tools\ for NSIS / PyInstaller bundling.

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -LiteralPath $MyInvocation.MyCommand.Path
$AppDir = Split-Path -LiteralPath $ScriptDir
. (Join-Path $ScriptDir "shared_tools_paths.ps1")

$Version = "10.1.48"
$ZipName = "mariadb-$Version-winx64.zip"
$Url = "https://archive.mariadb.org/mariadb-$Version/winx64-packages/$ZipName"
$ExtractFolderName = "mariadb-$Version-winx64"

$SharedMaria = Ensure-SharedMigrationToolsDir -RelativeDir "mariadb_client_legacy\extracted\$ExtractFolderName"
$DumpExe = Join-Path $SharedMaria "bin\mysqldump.exe"

if ((Test-Path $DumpExe) -and ((Get-Item $DumpExe).Length -gt 100000)) {
    Write-Host "Legacy MariaDB client already present (shared): $SharedMaria"
    Trim-MariaDbClientInstallTree -ExtractedRoot $SharedMaria
    $InstallerRoot = Join-Path $ScriptDir "mariadb_client_legacy\extracted\$ExtractFolderName"
    $AppTools = Join-Path (Join-Path (Join-Path $AppDir "tools\mariadb_client_legacy") "extracted") $ExtractFolderName
    Sync-MariaDbExtractMirror -SourceRoot $SharedMaria -InstallerRoot $InstallerRoot -AppToolsRoot $AppTools
    exit 0
}

$TempZip = Join-Path $ScriptDir "mariadb_legacy_client_temp.zip"
Write-Host "Downloading legacy MariaDB client $Version (Windows x64)..."
$ProgressPreference = "SilentlyContinue"
try {
    Invoke-WebRequest -Uri $Url -OutFile $TempZip -UseBasicParsing -TimeoutSec 600
} catch {
    Write-Error "Download failed: $_"
    exit 1
}

if (-not (Test-Path $TempZip) -or (Get-Item $TempZip).Length -lt 1000000) {
    Write-Error "Downloaded ZIP missing or too small."
    exit 1
}

$ExtractParent = Join-Path (Ensure-SharedMigrationToolsDir "mariadb_client_legacy\extracted") ""
if (Test-Path (Join-Path $ExtractParent $ExtractFolderName)) {
    Remove-Item -Recurse -Force (Join-Path $ExtractParent $ExtractFolderName)
}
New-Item -ItemType Directory -Force -Path $ExtractParent | Out-Null

Write-Host "Extracting to shared folder..."
Expand-Archive -LiteralPath $TempZip -DestinationPath $ExtractParent -Force
Remove-Item $TempZip -Force

if (-not (Test-Path $DumpExe)) {
    Write-Error "Expected bin\mysqldump.exe not found under $ExtractParent"
    exit 1
}

Trim-MariaDbClientInstallTree -ExtractedRoot $SharedMaria

Set-SharedMigrationToolsAcl -Path (Get-SharedMigrationToolsRoot)

$InstallerRoot = Join-Path $ScriptDir "mariadb_client_legacy\extracted\$ExtractFolderName"
$AppTools = Join-Path (Join-Path (Join-Path $AppDir "tools\mariadb_client_legacy") "extracted") $ExtractFolderName
Sync-MariaDbExtractMirror -SourceRoot $SharedMaria -InstallerRoot $InstallerRoot -AppToolsRoot $AppTools

Write-Host "Legacy MariaDB client installed (all users):"
Write-Host "  $SharedMaria"
exit 0