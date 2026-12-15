# Creates an exportable self-signed Authenticode cert (Personal store) and writes
# GitHub secret files. Use only for pipeline testing — public SmartScreen trust
# requires an OV/EV cert from a public CA. Run create once, then upload_github_signing_secrets.ps1

param(
    [string]$Subject = "CN=Azure Migration Tool, O=66Degrees",
    [int]$YearsValid = 5
)

$ErrorActionPreference = "Stop"
$existing = Get-ChildItem Cert:\CurrentUser\My -CodeSigningCert -ErrorAction SilentlyContinue |
    Where-Object { $_.Subject -eq $Subject -and $_.HasPrivateKey } | Select-Object -First 1

if ($existing) {
    Write-Host "Using existing code-signing cert: $($existing.Subject)" -ForegroundColor Cyan
    $cert = $existing
} else {
    Write-Host "Creating self-signed code-signing certificate..." -ForegroundColor Cyan
    $cert = New-SelfSignedCertificate `
        -Type CodeSigningCert `
        -Subject $Subject `
        -CertStoreLocation Cert:\CurrentUser\My `
        -KeyExportPolicy Exportable `
        -KeySpec Signature `
        -KeyLength 2048 `
        -HashAlgorithm SHA256 `
        -NotAfter (Get-Date).AddYears($YearsValid)
}

# Fixed CI password (only protects the PFX blob in GitHub; rotate by re-running upload).
$ciPassword = "AmtGitHubSigning-{0}" -f ([Guid]::NewGuid().ToString("N").Substring(0, 12))
$securePwd = ConvertTo-SecureString -String $ciPassword -Force -AsPlainText
$tempPfx = Join-Path $env:TEMP ("amt-ci-sign-{0}.pfx" -f [Guid]::NewGuid().ToString("N"))

try {
    Export-PfxCertificate -Cert $cert -FilePath $tempPfx -Password $securePwd | Out-Null
    $b64 = [Convert]::ToBase64String([IO.File]::ReadAllBytes($tempPfx))

    $outDir = Join-Path $PSScriptRoot ".signing-secrets-local"
    New-Item -ItemType Directory -Force -Path $outDir | Out-Null
    Set-Content -LiteralPath (Join-Path $outDir "WINDOWS_SIGNING_CERT_BASE64.txt") -Value $b64 -Encoding UTF8 -NoNewline
    Set-Content -LiteralPath (Join-Path $outDir "WINDOWS_SIGNING_CERT_PASSWORD.txt") -Value $ciPassword -Encoding UTF8 -NoNewline

    Write-Host "Wrote GitHub secret files under: $outDir" -ForegroundColor Green
    Write-Host "Thumbprint: $($cert.Thumbprint)"
} finally {
    Remove-Item -LiteralPath $tempPfx -Force -ErrorAction SilentlyContinue
}