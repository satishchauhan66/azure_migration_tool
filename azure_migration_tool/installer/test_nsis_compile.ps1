# Compile every installer branch without downloading or recompressing release payloads.
$ErrorActionPreference = "Stop"

$makensis = @(
    (Get-Command makensis.exe -ErrorAction SilentlyContinue).Source,
    "${env:ProgramFiles(x86)}\NSIS\makensis.exe",
    "${env:ProgramFiles}\NSIS\makensis.exe"
) | Where-Object { $_ -and (Test-Path $_) } | Select-Object -First 1

if (-not $makensis) {
    throw "makensis.exe not found. Install NSIS or run: choco install nsis -y"
}

$payloads = @{
    ODBC = "odbc\msodbcsql18_x64.msi"
    AZURECLI = "azurecli\AzureCLI.msi"
    JAVA = "java\bin\java.exe"
    BCP = "tools\SqlCmdLnUtils.msi"
    AZCOPY = "azcopy\azcopy.exe"
    MARIADB_CLIENT = "mariadb_client\extracted\mariadb-10.11.10-winx64\bin\mysql.exe"
    MARIADB_LEGACY_CLIENT = "mariadb_client_legacy\extracted\mariadb-10.1.48-winx64\bin\mysqldump.exe"
    MYDUMPER = @("mydumper\mydumper.exe", "mydumper\myloader.exe", "mydumper\client.dll")
}

$root = Join-Path ([IO.Path]::GetTempPath()) ("amt-nsis-" + [guid]::NewGuid().ToString("N"))
$installer = Join-Path $root "installer"
$dist = Join-Path $root "dist"
try {
    New-Item -ItemType Directory -Path $installer, $dist -Force | Out-Null
    $script = Join-Path $installer "AzureMigrationTool.nsi"
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot "AzureMigrationTool.nsi") -Destination $script
    [IO.File]::WriteAllText((Join-Path $dist "AzureMigrationTool_smoke.exe"), "stub")
    $options = @("/WX", "/DVERSION=smoke")
    foreach ($component in $payloads.Keys) {
        $options += "/DHAVE_$component"
        foreach ($file in $payloads[$component]) {
            New-Item -ItemType File -Path (Join-Path $installer $file) -Value "stub" -Force | Out-Null
        }
    }
    & $makensis @options $script
    if ($LASTEXITCODE -ne 0) { throw "NSIS compile failed (exit $LASTEXITCODE)." }
    if (-not (Test-Path -LiteralPath (Join-Path $dist "AzureMigrationTool_Setup_smoke.exe") -PathType Leaf)) {
        throw "NSIS did not produce the smoke test installer."
    }
    Write-Host "NSIS compile smoke test passed."
} finally {
    if (Test-Path -LiteralPath $root) { Remove-Item -LiteralPath $root -Recurse -Force }
}