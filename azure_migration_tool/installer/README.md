# Azure Migration Tool – NSIS Installer

Developed by Satish Chauhan.

This folder contains a **separate installer flow** that does not change the existing PyInstaller build. It produces a Windows setup executable (e.g. `AzureMigrationTool_Setup.exe`) for easy deployment.

## Prerequisites

- **NSIS 3.x** installed and on `PATH`.  
  Download: https://nsis.sourceforge.io/  
  Or with Chocolatey: `choco install nsis`

- **Built exe** from the main build: run `python build_exe.py` from the `azure_migration_tool` folder first.  
   This creates `azure_migration_tool/dist/AzureMigrationTool.exe` and also copies it to `AzureMigrationTool_<version>.exe` (e.g. `AzureMigrationTool_1.1.6.exe`) so each build produces a new file.

## Build steps

1. **Build the application exe** (from repo root or `azure_migration_tool`):

   ```bash
   cd azure_migration_tool
   python build_exe.py
   ```

   This produces `azure_migration_tool/dist/AzureMigrationTool.exe`.

2. **Build the installer** (from the same `azure_migration_tool` folder):

   ```bash
   makensis installer\AzureMigrationTool.nsi
   ```

   When you use `installer\build_installer.bat` or `build_installer.ps1`, the script passes the app version so the output is **versioned**: `dist/AzureMigrationTool_Setup_1.1.6.exe` (or whatever `__version__` is). Each build creates a **new file** instead of overwriting the previous one. If you run `makensis` directly without `/DVERSION`, the output is `AzureMigrationTool_Setup.exe`.

3. **Distribute** the setup exe (e.g. `AzureMigrationTool_Setup_1.1.6.exe`).  
   End users run the setup to install the app (Start Menu shortcut, Add/Remove Programs, uninstaller). The installer can include **ODBC Driver 18** and **Java 17** so the destination PC has everything for SQL Server, Azure SQL, and DB2/JDBC.

   **Upgrades:** Running a newer setup on a PC that already has the app installed (same scope: current user or all users) closes any running `AzureMigrationTool.exe` instances, silently uninstalls the previous version, then installs the new version. Add/Remove Programs keeps a single entry (stable uninstall id), with `DisplayVersion` updated to the new build.

## What the installer can include (all-in-one)

| Component | How to include | Purpose |
|-----------|----------------|---------|
| **App exe** | Build with `python build_exe.py` (includes `drivers/db2jcc4.jar` if present) | Main app + DB2 JDBC driver |
| **ODBC Driver 18** | Place `msodbcsql18_x64.msi` in `installer/odbc/` or let `build_installer.ps1` download it | SQL Server / Azure SQL |
| **Java 17** | Run `.\installer\download_java.ps1` then build, or use `.\installer\build_installer.ps1 -IncludeJava` | DB2 Compare (Schema/Data) tabs |
| **AzCopy v10** | Downloaded automatically by `build_installer.ps1`, or run `.\installer\download_azcopy.ps1` | Local Backup → Blob upload (required) |
| **Azure CLI** | Downloaded automatically by `build_installer.ps1`, or run `.\installer\download_azure_cli.ps1` | `az login` for Azure AD / Managed Identity blob uploads |
| **MariaDB client** | `.\installer\download_mariadb_client.ps1` or `build_installer.ps1` | Mydumper tab (libmysql / `mysql.exe`); bundled under `tools\mariadb_client` |
| **MariaDB 10.1 client** | `build_installer.ps1` / CI (required; not downloaded at migration time) | Installed with setup under `tools\mariadb_client_legacy` for **10.1** sources (e.g. pgnet) |
| **MyDumper / MyLoader** | `.\installer\download_mydumper.ps1` + exes or `mydumper_windows.url` | Mydumper tab; bundled under `tools\mydumper` when exes are present |

**ODBC:** The folder `installer/odbc/` can contain `msodbcsql18_x64.msi`. If present, the installer bundles it and runs it during setup. Download from https://go.microsoft.com/fwlink/?linkid=2249006 or let `build_installer.ps1` download it.

**Java:** Run `.\installer\download_java.ps1` to download Eclipse Temurin 17 and extract to `installer/java/`. If `installer/java/bin/java.exe` exists at build time, the installer bundles it so the app finds it next to the exe (no separate Java install on the target PC). Or use `.\installer\build_installer.ps1 -IncludeJava` to download Java and then build.

**AzCopy:** `build_installer.ps1` downloads AzCopy v10 into `installer/azcopy/` and installs it under `$INSTDIR\tools\azcopy\azcopy.exe`. The PyInstaller exe also embeds the same folder when present at build time.

**Azure CLI:** `build_installer.ps1` downloads `AzureCLI.msi` into `installer/azurecli/` and the setup runs it (machine-wide) so `az` is on PATH for Azure AD blob uploads. Prefer **All users** install. After setup, open the app and click **Sign in to Azure** (browser `az login`).

## Optional: run the helper script

From `azure_migration_tool` you can run:

```batch
installer\build_installer.bat
```

This checks that the exe exists and then runs `makensis` for you.

**PowerShell (recommended)** – downloads ODBC (and optionally Java) if missing; by default uses existing exe and builds the installer:

```powershell
.\installer\build_installer.ps1                  # use existing dist\AzureMigrationTool.exe, create versioned setup (default)
.\installer\build_installer.ps1 -BuildExe        # build exe from code first, then create installer
.\installer\build_installer.ps1 -IncludeJava     # download Java 17 if needed, then build installer (uses existing exe)
.\installer\build_installer.ps1 -BuildExe -IncludeJava  # build exe, add Java, then build installer
```

You must have **NSIS** installed (e.g. from https://nsis.sourceforge.io/ or `choco install nsis -y` as Administrator) to produce `AzureMigrationTool_Setup.exe`.

**DB2 JDBC:** Bundled inside the exe. `build_exe.py` and `build_installer.ps1` fetch `db2jcc4.jar` into `drivers/` at **build time** and PyInstaller embeds it. Target PCs do **not** download the driver. Optional helper: `.\installer\download_db2_jdbc.ps1`. Also use `-IncludeJava` so Java is in the setup for JDBC.

## Code signing (SmartScreen / Publisher name)

Unsigned setups show **Publisher: Unknown** and SmartScreen “not commonly downloaded.” CI signing is **off by default** (`ENABLE_WINDOWS_CODE_SIGNING: 'false'` in [`.github/workflows/build.yml`](../../.github/workflows/build.yml)). To enable: set that env to `'true'`, uncomment `environment: windows-code-signing` on the job, and configure secrets (names must match exactly):

| Secret | Value |
|--------|--------|
| `WINDOWS_SIGNING_CERT_BASE64` | Base64 of your `.pfx` (includes private key) |
| `WINDOWS_SIGNING_CERT_PASSWORD` | PFX password you chose when exporting |

**Not the Trusted Root CA store.** You need a **code-signing** cert in **Personal (My)** — usually issued by a public CA (OV/EV), or a corporate cert with an **exportable** private key. CA roots in “Trusted Root Certification Authorities” cannot sign your app.

### Export from your PC → GitHub Environment

On the machine where the cert is installed:

```powershell
cd azure_migration_tool
.\installer\prepare_github_signing_secret.ps1
```

The script lists certs in `CurrentUser\My` (then `LocalMachine\My`), exports a `.pfx`, writes base64 + password under `installer/.signing-secrets-local/` (git-ignored), and prints GitHub steps.

In GitHub: **Settings → Environments → `windows-code-signing`** (created automatically on first workflow run if missing) → **Environment secrets** → add the two names above. The workflow [`.github/workflows/build.yml`](../../.github/workflows/build.yml) uses `environment: windows-code-signing`. Repository-level secrets work too if you prefer not to use Environments.

The workflow runs `installer\sign_windows_artifacts.ps1` after the app exe is built (before NSIS) and again on the setup exe. If secrets are missing, signing is skipped and builds behave as before.

Local signing (same env vars):

```powershell
$env:WINDOWS_SIGNING_CERT_BASE64 = "..."
$env:WINDOWS_SIGNING_CERT_PASSWORD = "..."
.\installer\sign_windows_artifacts.ps1   # signs dist\AzureMigrationTool_* for current __version__
```

Use an **OV** or **EV** Authenticode cert from a public CA (or [Azure Trusted Signing](https://learn.microsoft.com/en-us/azure/trusted-signing/overview) where available). EV builds SmartScreen reputation faster.

## Notes

- The NSIS script does **not** modify `build_exe.py` or the PyInstaller output; it only packages the existing `dist/AzureMigrationTool.exe`.
- For an **all-in-one** setup: use ODBC MSI in `installer/odbc/`, Java in `installer/java/` (via `download_java.ps1` or `-IncludeJava`), and build the exe with `drivers/db2jcc4.jar` present. The resulting installer will deploy the app, ODBC Driver 18, and Java 17 so the target PC needs nothing else.
