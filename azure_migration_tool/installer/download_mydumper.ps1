# Prepare mydumper + myloader in machine-wide ProgramData (all users).
# MariaDB client via download_mariadb_client.ps1. MyDumper from URL, MSYS2, or installer\mydumper\.

param([switch]$AllowPartial)

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -LiteralPath $MyInvocation.MyCommand.Path
$AppDir = Split-Path -LiteralPath $ScriptDir
. (Join-Path $ScriptDir "shared_tools_paths.ps1")

$MariaScript = Join-Path $ScriptDir "download_mariadb_client.ps1"
if (-not (Test-Path $MariaScript)) {
    Write-Error "Missing $MariaScript"
    exit 1
}
Write-Host "Ensuring MariaDB client..."
& $MariaScript
if ($LASTEXITCODE -ne 0) {
    Write-Error "download_mariadb_client.ps1 failed"
    exit 1
}

$LegacyMariaScript = Join-Path $ScriptDir "download_mariadb_legacy_client.ps1"
if (Test-Path $LegacyMariaScript) {
    Write-Host "Ensuring legacy MariaDB client (10.1 mysqldump for older sources)..."
    & $LegacyMariaScript
    if ($LASTEXITCODE -ne 0) {
        Write-Host "WARNING: Legacy MariaDB client download failed (migrations from MySQL 10.1 need setup bundle)." -ForegroundColor Yellow
    }
}

$SharedMydumper = Ensure-SharedMigrationToolsDir -RelativeDir "mydumper"
$BuildMydumper = Join-Path $ScriptDir "mydumper"
$AppMydumper = Join-Path $AppDir "tools\mydumper"

function Get-MariaBinDir {
    $versionDir = "mariadb-10.11.10-winx64"
    $candidates = @(
        (Join-Path (Get-SharedMigrationToolsRoot) "mariadb_client\extracted\$versionDir\bin"),
        (Join-Path $ScriptDir "mariadb_client\extracted\$versionDir\bin"),
        (Join-Path $AppDir "tools\mariadb_client\extracted\$versionDir\bin")
    )
    foreach ($bin in $candidates) {
        if (Test-Path $bin) { return $bin }
    }
    return $null
}

function Copy-DllsFromMariaDb {
    param([string]$TargetDir)
    $bin = Get-MariaBinDir
    if (-not $bin) { return }
    Get-ChildItem -LiteralPath $bin -Filter "*.dll" -ErrorAction SilentlyContinue | ForEach-Object {
        Copy-Item -LiteralPath $_.FullName -Destination (Join-Path $TargetDir $_.Name) -Force
    }
}

function Publish-MigrationEngine {
    param([string]$SourceDir)
    foreach ($dest in @($SharedMydumper, $AppMydumper)) {
        New-Item -ItemType Directory -Force -Path $dest | Out-Null
        Copy-Item -LiteralPath (Join-Path $SourceDir "mydumper.exe") -Destination (Join-Path $dest "mydumper.exe") -Force
        Copy-Item -LiteralPath (Join-Path $SourceDir "myloader.exe") -Destination (Join-Path $dest "myloader.exe") -Force
        Copy-DllsFromMariaDb -TargetDir $dest
    }
    New-Item -ItemType Directory -Force -Path $BuildMydumper | Out-Null
    Copy-Item -LiteralPath (Join-Path $SourceDir "mydumper.exe") -Destination (Join-Path $BuildMydumper "mydumper.exe") -Force
    Copy-Item -LiteralPath (Join-Path $SourceDir "myloader.exe") -Destination (Join-Path $BuildMydumper "myloader.exe") -Force
    Copy-DllsFromMariaDb -TargetDir $BuildMydumper
    Set-SharedMigrationToolsAcl -Path (Get-SharedMigrationToolsRoot)
}

function Read-UrlFile {
    param([string]$Path)
    if (-not (Test-Path $Path)) { return $null }
    $line = (Get-Content -LiteralPath $Path -ErrorAction SilentlyContinue | Select-Object -First 1)
    if ($line) { return $line.Trim() }
    return $null
}

function Try-DownloadZip {
    param([string]$Url)
    if (-not $Url) { return $false }
    Write-Host "Downloading migration engine package..."
    $zipPath = Join-Path $ScriptDir "mydumper_windows_temp.zip"
    $extract = Join-Path $ScriptDir "mydumper_zip_extract"
    try {
        Invoke-WebRequest -Uri $Url -OutFile $zipPath -UseBasicParsing -TimeoutSec 600
    } catch {
        Write-Host "Download failed."
        return $false
    }
    if (-not (Test-Path $zipPath) -or (Get-Item $zipPath).Length -lt 50000) {
        return $false
    }
    if (Test-Path $extract) { Remove-Item -Recurse -Force $extract }
    New-Item -ItemType Directory -Force -Path $extract | Out-Null
    Expand-Archive -LiteralPath $zipPath -DestinationPath $extract -Force
    Remove-Item $zipPath -Force
    $md = Get-ChildItem -Path $extract -Recurse -Filter "mydumper.exe" | Select-Object -First 1
    $ml = Get-ChildItem -Path $extract -Recurse -Filter "myloader.exe" | Select-Object -First 1
    if (-not $md -or -not $ml) {
        Remove-Item -Recurse -Force $extract
        return $false
    }
    $staging = Join-Path $extract "_staging"
    New-Item -ItemType Directory -Force -Path $staging | Out-Null
    Copy-Item -LiteralPath $md.FullName -Destination (Join-Path $staging "mydumper.exe") -Force
    Copy-Item -LiteralPath $ml.FullName -Destination (Join-Path $staging "myloader.exe") -Force
    Publish-MigrationEngine -SourceDir $staging
    Remove-Item -Recurse -Force $extract
    return $true
}

function Try-Msys2 {
    $candidates = @(
        "C:\msys64\mingw64\bin\mydumper.exe",
        "C:\msys64\usr\bin\mydumper.exe"
    )
    foreach ($mdPath in $candidates) {
        if (-not (Test-Path $mdPath)) { continue }
        $mlPath = Join-Path (Split-Path $mdPath -Parent) "myloader.exe"
        if (-not (Test-Path $mlPath)) { continue }
        $staging = Join-Path $env:TEMP "amt_mydumper_stage"
        New-Item -ItemType Directory -Force -Path $staging | Out-Null
        Copy-Item -LiteralPath $mdPath -Destination (Join-Path $staging "mydumper.exe") -Force
        Copy-Item -LiteralPath $mlPath -Destination (Join-Path $staging "myloader.exe") -Force
        Publish-MigrationEngine -SourceDir $staging
        return $true
    }
    return $false
}

$MdShared = Join-Path $SharedMydumper "mydumper.exe"
$MlShared = Join-Path $SharedMydumper "myloader.exe"
$have = (Test-Path $MdShared) -and (Test-Path $MlShared)

if (-not $have) {
    $MdBuild = Join-Path $BuildMydumper "mydumper.exe"
    $MlBuild = Join-Path $BuildMydumper "myloader.exe"
    if ((Test-Path $MdBuild) -and (Test-Path $MlBuild)) {
        Publish-MigrationEngine -SourceDir $BuildMydumper
        $have = $true
    }
}

if (-not $have) {
    $url = $env:AMT_MYDUMPER_WINDOWS_ZIP_URL
    if (-not $url) { $url = Read-UrlFile (Join-Path $ScriptDir "mydumper_windows.url") }
    if (-not $url) {
        $url = Read-UrlFile (Join-Path (Get-SharedMigrationToolsRoot) "mydumper_windows.url")
    }
    if ($url -and (Try-DownloadZip -Url $url)) { $have = $true }
    elseif (Try-Msys2) { $have = $true }
}

if ($have) {
    Write-Host "Migration engine ready (shared): $SharedMydumper"
    & $MdShared --version 2>&1 | Select-Object -First 1
    exit 0
}

Write-Host "Migration engine package was not installed."
Write-Host "Database client is in: $(Get-SharedMigrationToolsRoot)"
Write-Host "Use the full Azure Migration Tool setup from your administrator, or deploy the migration engine package to the shared tools folder."
if ($AllowPartial) { exit 0 }
exit 2