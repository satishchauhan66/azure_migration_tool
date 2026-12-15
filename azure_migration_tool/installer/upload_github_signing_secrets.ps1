# Push WINDOWS_SIGNING_* from installer/.signing-secrets-local/ to GitHub.
# Requires: gh auth login (GitHub CLI)
param(
    [string]$EnvironmentName = "windows-code-signing"
)

$ErrorActionPreference = "Stop"
$dir = Join-Path $PSScriptRoot ".signing-secrets-local"
$b64File = Join-Path $dir "WINDOWS_SIGNING_CERT_BASE64.txt"
$pwdFile = Join-Path $dir "WINDOWS_SIGNING_CERT_PASSWORD.txt"

if (-not (Test-Path $b64File)) {
    Write-Error "Missing $b64File — run prepare_github_signing_secret.ps1 or create_signing_cert_for_ci.ps1 first."
}

$gh = Get-Command gh -ErrorAction SilentlyContinue
if (-not $gh) {
    Write-Error "GitHub CLI (gh) not found. Install: winget install GitHub.cli"
}

& gh auth status 2>&1 | Out-Null
if ($LASTEXITCODE -ne 0) {
    Write-Error "Run: gh auth login"
}

$b64 = Get-Content -LiteralPath $b64File -Raw
$pwd = if (Test-Path $pwdFile) { Get-Content -LiteralPath $pwdFile -Raw } else { "" }

Write-Host "Setting environment secrets on '$EnvironmentName'..."
$b64 | & gh secret set WINDOWS_SIGNING_CERT_BASE64 --env $EnvironmentName
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
if ([string]::IsNullOrEmpty($pwd)) {
    "" | & gh secret set WINDOWS_SIGNING_CERT_PASSWORD --env $EnvironmentName
} else {
    $pwd.TrimEnd() | & gh secret set WINDOWS_SIGNING_CERT_PASSWORD --env $EnvironmentName
}
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "Done. Secrets are on GitHub environment: $EnvironmentName" -ForegroundColor Green