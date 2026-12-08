# Download MariaDB 10.11 Windows x64 client into machine-wide ProgramData (all users).
# Also mirrors to installer\ and app\tools\ for setup / PyInstaller bundling.

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -LiteralPath $MyInvocation.MyCommand.Path
$AppDir = Split-Path -LiteralPath $ScriptDir
. (Join-Path $ScriptDir "shared_tools_paths.ps1")

$Version = "10.11.10"
$ZipName = "mariadb-$Version-winx64.zip"
$Url = "https://downloads.mariadb.com/MariaDB/mariadb-$Version/winx64-packages/$ZipName"
$ExtractFolderName = "mariadb-$Version-winx64"

$SharedMaria = Ensure-SharedMigrationToolsDir -RelativeDir "mariadb_client\extracted\$ExtractFolderName"
$BinExe = Join-Path $SharedMaria "bin\mysql.exe"

if ((Test-Path $BinExe) -and ((Get-Item $BinExe).Length -gt 100000)) {
    Write-Host "MariaDB client already present (shared): $SharedMaria"
    & $BinExe --version 2>&1 | Select-Object -First 1
    exit 0
}

$TempZip = Join-Path $ScriptDir "mariadb_client_temp.zip"
Write-Host "Downloading MariaDB client $Version (Windows x64)..."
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

$ExtractParent = Join-Path (Ensure-SharedMigrationToolsDir "mariadb_client\extracted") ""
if (Test-Path (Join-Path $ExtractParent $ExtractFolderName)) {
    Remove-Item -Recurse -Force (Join-Path $ExtractParent $ExtractFolderName)
}
New-Item -ItemType Directory -Force -Path $ExtractParent | Out-Null

Write-Host "Extracting to shared folder..."
Expand-Archive -LiteralPath $TempZip -DestinationPath $ExtractParent -Force
Remove-Item $TempZip -Force

if (-not (Test-Path $BinExe)) {
    Write-Error "Expected bin\mysql.exe not found under $ExtractParent"
    exit 1
}

Set-SharedMigrationToolsAcl -Path (Get-SharedMigrationToolsRoot)

# Mirror for installer build / dev
$InstallerRoot = Join-Path $ScriptDir "mariadb_client\extracted\$ExtractFolderName"
New-Item -ItemType Directory -Force -Path (Split-Path $InstallerRoot -Parent) | Out-Null
if (Test-Path $InstallerRoot) { Remove-Item -Recurse -Force $InstallerRoot }
Copy-Item -LiteralPath $SharedMaria -Destination $InstallerRoot -Recurse -Force

$AppTools = Join-Path (Join-Path (Join-Path $AppDir "tools\mariadb_client") "extracted") $ExtractFolderName
New-Item -ItemType Directory -Force -Path (Split-Path $AppTools -Parent) | Out-Null
if (Test-Path $AppTools) { Remove-Item -Recurse -Force $AppTools }
Copy-Item -LiteralPath $SharedMaria -Destination $AppTools -Recurse -Force

Write-Host "MariaDB client installed (all users):"
Write-Host "  $SharedMaria"
& $BinExe --version 2>&1 | Select-Object -First 1
exit 0