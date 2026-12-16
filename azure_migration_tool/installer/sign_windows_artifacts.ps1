# Authenticode-sign Windows exes (PyInstaller app + NSIS setup).
# Used locally or from GitHub Actions when cert secrets are configured.
#
# Environment:
#   WINDOWS_SIGNING_CERT_BASE64  - base64-encoded .pfx (required to sign)
#   WINDOWS_SIGNING_CERT_PASSWORD - PFX password (optional if empty)
#
# Usage:
#   .\installer\sign_windows_artifacts.ps1 -Path dist\AzureMigrationTool_1.0.0.exe, dist\AzureMigrationTool_Setup_1.0.0.exe
#   (with env vars set) — or omit -Path to sign default dist\AzureMigrationTool*.exe for current __version__

param(
    [string[]]$Path = @()
)

$ErrorActionPreference = "Stop"

function Find-SignTool {
    $candidates = @()
    $kitsRoot = "${env:ProgramFiles(x86)}\Windows Kits\10\bin"
    if (Test-Path $kitsRoot) {
        $candidates += Get-ChildItem -Path $kitsRoot -Recurse -Filter "signtool.exe" -ErrorAction SilentlyContinue |
            Where-Object { $_.FullName -match '\\x64\\signtool\.exe$' }
    }
    $vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
    if (Test-Path $vswhere) {
        $vs = & $vswhere -latest -products * -requires Microsoft.VisualStudio.Component.Windows10SDK -property installationPath 2>$null
        if ($vs) {
            $st = Join-Path $vs "SDK\ScopeCppSDK\vc15\Redist\MSVC\*\x64\signtool.exe"
            $candidates += Get-Item $st -ErrorAction SilentlyContinue
        }
    }
    $best = $candidates | Sort-Object FullName -Descending | Select-Object -First 1
    if ($best) { return $best.FullName }
    $cmd = Get-Command signtool.exe -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    return $null
}

function Get-PublicCertificate(
    [System.Security.Cryptography.X509Certificates.X509Certificate2]$Certificate
) {
    return [System.Security.Cryptography.X509Certificates.X509Certificate2]::new($Certificate.RawData)
}

function Add-TemporaryRootTrust(
    [System.Security.Cryptography.X509Certificates.X509Certificate2]$PublicCertificate
) {
    $store = New-Object System.Security.Cryptography.X509Certificates.X509Store(
        [System.Security.Cryptography.X509Certificates.StoreName]::Root,
        [System.Security.Cryptography.X509Certificates.StoreLocation]::CurrentUser
    )
    $store.Open([System.Security.Cryptography.X509Certificates.OpenFlags]::ReadWrite)
    try {
        $existing = $store.Certificates.Find(
            [System.Security.Cryptography.X509Certificates.X509FindType]::FindByThumbprint,
            $PublicCertificate.Thumbprint,
            $false
        )
        if ($existing.Count -gt 0) {
            return $false
        }
        $store.Add($PublicCertificate)
        return $true
    } finally {
        $store.Close()
    }
}

function Remove-TemporaryRootTrust(
    [System.Security.Cryptography.X509Certificates.X509Certificate2]$PublicCertificate
) {
    $store = New-Object System.Security.Cryptography.X509Certificates.X509Store(
        [System.Security.Cryptography.X509Certificates.StoreName]::Root,
        [System.Security.Cryptography.X509Certificates.StoreLocation]::CurrentUser
    )
    $store.Open([System.Security.Cryptography.X509Certificates.OpenFlags]::ReadWrite)
    try {
        $existing = $store.Certificates.Find(
            [System.Security.Cryptography.X509Certificates.X509FindType]::FindByThumbprint,
            $PublicCertificate.Thumbprint,
            $false
        )
        foreach ($cert in $existing) {
            $store.Remove($cert)
        }
    } finally {
        $store.Close()
    }
}

function Test-SelfSignedCertificate(
    [System.Security.Cryptography.X509Certificates.X509Certificate2]$Certificate
) {
    return $Certificate.Subject -eq $Certificate.Issuer
}

function Invoke-SignatureVerify {
    param(
        [string]$SignTool,
        [string]$File
    )
    # Failed verify must not leave a non-zero exit code for the GitHub Actions pwsh step.
    $prevNativeErr = $PSNativeCommandUseErrorActionPreference
    $PSNativeCommandUseErrorActionPreference = $false
    try {
        & $SignTool verify /v /pa /ph $File
        return $LASTEXITCODE -eq 0
    } finally {
        $PSNativeCommandUseErrorActionPreference = $prevNativeErr
    }
}

$certB64 = [Environment]::GetEnvironmentVariable("WINDOWS_SIGNING_CERT_BASE64")
if ([string]::IsNullOrWhiteSpace($certB64)) {
    Write-Host "Sign skipped: WINDOWS_SIGNING_CERT_BASE64 is not set." -ForegroundColor Yellow
    exit 0
}

$ScriptDir = Split-Path -LiteralPath $MyInvocation.MyCommand.Path
$AppDir = Split-Path -LiteralPath $ScriptDir

if (-not $Path -or $Path.Count -eq 0) {
    $version = $null
    $initPath = Join-Path $AppDir "__init__.py"
    if (Test-Path $initPath) {
        $content = Get-Content -LiteralPath $initPath -Raw -Encoding UTF8
        if ($content -match '__version__\s*=\s*"([^"]+)"') { $version = $Matches[1].Trim() }
    }
    $dist = Join-Path $AppDir "dist"
    $Path = @()
    if ($version) {
        $Path += Join-Path $dist "AzureMigrationTool_$version.exe"
        $Path += Join-Path $dist "AzureMigrationTool_Setup_$version.exe"
    } else {
        $Path += Get-ChildItem -Path $dist -Filter "AzureMigrationTool*.exe" -ErrorAction SilentlyContinue |
            ForEach-Object { $_.FullName }
    }
}

$toSign = @()
foreach ($p in $Path) {
    $resolved = if ([System.IO.Path]::IsPathRooted($p)) { $p } else { Join-Path $AppDir $p }
    if (Test-Path -LiteralPath $resolved) {
        $toSign += (Resolve-Path -LiteralPath $resolved).Path
    } else {
        Write-Host "Sign skip (not found): $resolved" -ForegroundColor Yellow
    }
}

if ($toSign.Count -eq 0) {
    Write-Host "Sign skipped: no files to sign." -ForegroundColor Yellow
    exit 0
}

$signtool = Find-SignTool
if (-not $signtool) {
    Write-Error "signtool.exe not found. Install Windows SDK or use windows-latest in CI."
}

$pfxBytes = [Convert]::FromBase64String($certB64.Trim())
$pfxPath = Join-Path $env:TEMP ("amt-sign-{0}.pfx" -f [Guid]::NewGuid().ToString("N"))
$csp = New-Object System.Security.Cryptography.X509Certificates.X509Certificate2(
    $pfxBytes,
    [Environment]::GetEnvironmentVariable("WINDOWS_SIGNING_CERT_PASSWORD"),
    [System.Security.Cryptography.X509Certificates.X509KeyStorageFlags]::EphemeralKeySet
)
$publicCert = Get-PublicCertificate -Certificate $csp
$addedTempRootTrust = $false
try {
    [System.IO.File]::WriteAllBytes($pfxPath, $pfxBytes)
} catch {
    Remove-Item -LiteralPath $pfxPath -Force -ErrorAction SilentlyContinue
    throw
}

$timestamp = "http://timestamp.digicert.com"
$signArgsBase = @(
    "sign",
    "/ph",
    "/fd", "SHA256",
    "/tr", $timestamp,
    "/td", "SHA256",
    "/f", $pfxPath
)
$pwd = [Environment]::GetEnvironmentVariable("WINDOWS_SIGNING_CERT_PASSWORD")
if (-not [string]::IsNullOrEmpty($pwd)) {
    $signArgsBase += @("/p", $pwd)
}

Write-Host "Using signtool: $signtool"
Write-Host "Certificate subject: $($csp.Subject)"

$prevNativeErr = $PSNativeCommandUseErrorActionPreference
$PSNativeCommandUseErrorActionPreference = $false

try {
    if (Test-SelfSignedCertificate -Certificate $csp) {
        $addedTempRootTrust = Add-TemporaryRootTrust -PublicCertificate $publicCert
        if ($addedTempRootTrust) {
            Write-Host "Self-signed cert: trusted in CurrentUser\Root for verify on this runner." -ForegroundColor DarkYellow
        }
    }

    foreach ($file in $toSign) {
        Write-Host "Signing: $file"
        & $signtool @signArgsBase $file
        if ($LASTEXITCODE -ne 0) {
            Write-Error "signtool failed for $file (exit $LASTEXITCODE)"
        }

        if (-not (Invoke-SignatureVerify -SignTool $signtool -File $file)) {
            Write-Error "Signature verification failed for $file"
        }
        Write-Host "  OK (verified)" -ForegroundColor Green
    }

    Write-Host "Signed $($toSign.Count) file(s)." -ForegroundColor Green
} finally {
    $PSNativeCommandUseErrorActionPreference = $prevNativeErr
    if ($addedTempRootTrust) {
        Remove-TemporaryRootTrust -PublicCertificate $publicCert
    }
    Remove-Item -LiteralPath $pfxPath -Force -ErrorAction SilentlyContinue
}

exit 0