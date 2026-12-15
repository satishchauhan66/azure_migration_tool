# Export a code-signing cert from the Windows certificate store and prepare
# values for GitHub Actions (repository secret or Environment secret).
#
# Run on the machine that already has your Authenticode cert installed
# (Personal / "My" store — NOT "Trusted Root" or "Intermediate" CA folders).
#
#   cd azure_migration_tool
#   .\installer\prepare_github_signing_secret.ps1
#
# Optional: -Thumbprint <hex> to skip the picker; -StoreLocation CurrentUser|LocalMachine

param(
    [string]$Thumbprint = "",
    [ValidateSet("CurrentUser", "LocalMachine")]
    [string]$StoreLocation = "CurrentUser"
)

$ErrorActionPreference = "Stop"

function Get-CodeSigningCerts([System.Security.Cryptography.X509Certificates.StoreLocation]$loc) {
    $store = New-Object System.Security.Cryptography.X509Certificates.X509Store("My", $loc)
    $store.Open([System.Security.Cryptography.X509Certificates.OpenFlags]::ReadOnly)
    try {
        $all = @($store.Certificates.Find(
            [System.Security.Cryptography.X509Certificates.X509FindType]::FindByKeyUsage,
            [int][System.Security.Cryptography.X509Certificates.X509KeyUsageFlags]::DigitalSignature,
            $false))
        return @($all | Where-Object {
            $_.HasPrivateKey -and (
                ($_.EnhancedKeyUsageList | ForEach-Object { $_.FriendlyName }) -contains "Code Signing" -or
                ($_.EnhancedKeyUsageList.ObjectId -contains "1.3.6.1.5.5.7.3.3")
            )
        } | Sort-Object NotAfter -Descending)
    } finally {
        $store.Close()
    }
}

$locEnum = [System.Security.Cryptography.X509Certificates.StoreLocation]::$StoreLocation
$certs = Get-CodeSigningCerts $locEnum
if ($StoreLocation -eq "CurrentUser" -and $certs.Count -eq 0) {
    Write-Host "No code-signing certs in CurrentUser\My; trying LocalMachine\My (may need Administrator)..."
    $locEnum = [System.Security.Cryptography.X509Certificates.StoreLocation]::LocalMachine
    $certs = Get-CodeSigningCerts $locEnum
    $StoreLocation = "LocalMachine"
}

if ($certs.Count -eq 0) {
    Write-Error @"
No code-signing certificate with a private key was found in Personal (My).

You need an Authenticode OV/EV cert issued to you — not a CA root from 'Trusted Root'.
Install the .pfx from your CA, or request a cert whose private key can be exported for CI.
"@
}

$cert = $null
if ($Thumbprint) {
    $t = $Thumbprint.Replace(" ", "").ToUpperInvariant()
    $cert = $certs | Where-Object { $_.Thumbprint -eq $t } | Select-Object -First 1
    if (-not $cert) { Write-Error "Thumbprint not found among code-signing certs: $Thumbprint" }
} elseif ($certs.Count -eq 1) {
    $cert = $certs[0]
} else {
    Write-Host "Code-signing certificates in ${StoreLocation}\My:`n"
    for ($i = 0; $i -lt $certs.Count; $i++) {
        $c = $certs[$i]
        Write-Host "  [$i] $($c.Subject)"
        Write-Host "      Thumbprint: $($c.Thumbprint)  Expires: $($c.NotAfter.ToString('yyyy-MM-dd'))"
    }
    Write-Host ""
    $pick = Read-Host "Enter index number"
    $idx = [int]$pick
    if ($idx -lt 0 -or $idx -ge $certs.Count) { Write-Error "Invalid index" }
    $cert = $certs[$idx]
}

try {
    $null = [System.Security.Cryptography.X509Certificates.RSACertificateExtensions]::GetRSAPrivateKey($cert)
} catch {
    Write-Error "Private key not accessible: $_"
}

if (-not $cert.HasPrivateKey) {
    Write-Error "Selected certificate has no private key."
}

Write-Host "`nSelected: $($cert.Subject)" -ForegroundColor Cyan
Write-Host "Thumbprint: $($cert.Thumbprint)"

$exportable = $true
try {
    $key = $cert.PrivateKey
    if ($key -and $key.CspKeyContainerInfo -and -not $key.CspKeyContainerInfo.Exportable) {
        $exportable = $false
    }
} catch { }

if (-not $exportable) {
    Write-Error @"
This private key is marked non-exportable (common with hardware tokens / some corporate policies).
GitHub Actions cannot use it via PFX. Options: use a CI-friendly exportable cert, Azure Trusted Signing, or SignPath.
"@
}

$plainPwd = Read-Host "New PFX password for GitHub (will be WINDOWS_SIGNING_CERT_PASSWORD)" -AsSecureString
$pwd = [Runtime.InteropServices.Marshal]::PtrToStringAuto(
    [Runtime.InteropServices.Marshal]::SecureStringToBSTR($plainPwd))
if ([string]::IsNullOrEmpty($pwd)) {
    Write-Host "Using empty PFX password." -ForegroundColor Yellow
}
$securePwd = ConvertTo-SecureString -String $pwd -Force -AsPlainText

$tempPfx = Join-Path $env:TEMP ("amt-github-signing-{0}.pfx" -f [Guid]::NewGuid().ToString("N"))
try {
    Export-PfxCertificate -Cert $cert -FilePath $tempPfx -Password $securePwd | Out-Null
    $bytes = [IO.File]::ReadAllBytes($tempPfx)
    $b64 = [Convert]::ToBase64String($bytes)

    $outDir = Join-Path $PSScriptRoot ".signing-secrets-local"
    New-Item -ItemType Directory -Force -Path $outDir | Out-Null
    $b64File = Join-Path $outDir "WINDOWS_SIGNING_CERT_BASE64.txt"
    $pwdFile = Join-Path $outDir "WINDOWS_SIGNING_CERT_PASSWORD.txt"
    Set-Content -LiteralPath $b64File -Value $b64 -Encoding UTF8 -NoNewline
    Set-Content -LiteralPath $pwdFile -Value $pwd -Encoding UTF8 -NoNewline

    Write-Host "`nWrote (git-ignored folder):" -ForegroundColor Green
    Write-Host "  $b64File"
    Write-Host "  $pwdFile"

    try {
        Set-Clipboard -Value $b64
        Write-Host "Base64 copied to clipboard for WINDOWS_SIGNING_CERT_BASE64." -ForegroundColor Green
    } catch {
        Write-Host "Copy base64 from the .txt file (clipboard unavailable)." -ForegroundColor Yellow
    }

    Write-Host @"

--- GitHub setup ---

1. Repo → Settings → Environments → New environment → name: windows-code-signing
   (The build workflow uses this environment when signing.)

2. Open windows-code-signing → Environment secrets → Add:
   WINDOWS_SIGNING_CERT_BASE64  = contents of WINDOWS_SIGNING_CERT_BASE64.txt
   WINDOWS_SIGNING_CERT_PASSWORD = same password you entered above

   (Repository secrets with the same names also work if you skip Environments.)

3. Push to main or run 'Build EXE and Installer' workflow. Check the Sign steps in the log.

4. Delete $outDir when secrets are saved in GitHub. Never commit those files.

SmartScreen still needs a public-trust code-signing cert; self-signed Personal certs show a publisher
but will not remove SmartScreen for other users.
"@
} finally {
    Remove-Item -LiteralPath $tempPfx -Force -ErrorAction SilentlyContinue
}