; Azure Migration Tool - NSIS Installer
; Developed by 66Degrees
; Separate flow: run AFTER building the exe with build_exe.py
; Requires: NSIS 3.x (https://nsis.sourceforge.io/)
; Build: from azure_migration_tool dir run: makensis installer\AzureMigrationTool.nsi
;
; Per-user vs all-users (similar to VS Code): MultiUser page + /CurrentUser /AllUsers on command line.

; ---------------------------------------------------------------------------
; Product (needed before MultiUser registry defines)
; ---------------------------------------------------------------------------
!define PRODUCT_NAME       "Azure Migration Tool"
!define PRODUCT_PUBLISHER  "Satish Chauhan"
; Stable uninstall id so upgrades replace the same Add/Remove Programs entry (not per-version keys).
!define PRODUCT_UNINSTALL_ID "{7E4A9B2C-3D5F-41E8-9A6B-2C8D1E0F3A4B}"
!define UNINSTALL_REG_KEY    "Software\Microsoft\Windows\CurrentVersion\Uninstall\${PRODUCT_UNINSTALL_ID}"
!define LEGACY_UNINSTALL_KEY "Software\Microsoft\Windows\CurrentVersion\Uninstall\${PRODUCT_NAME}"

; ---------------------------------------------------------------------------
; Multi-user (must be before !include MultiUser.nsh; MULTIUSER_MUI pulls in MUI2)
; ---------------------------------------------------------------------------
!define MULTIUSER_EXECUTIONLEVEL Highest
!define MULTIUSER_MUI
!define MULTIUSER_INSTALLMODE_COMMANDLINE
; Default selection when the account can install for everyone (admin): current user (change if you prefer).
!define MULTIUSER_INSTALLMODE_DEFAULT_CURRENTUSER
!define MULTIUSER_USE_PROGRAMFILES64
!define MULTIUSER_INSTALLMODE_INSTDIR "${PRODUCT_NAME}"

; Remember install folder for upgrades (hive matches mode at end of install)
!define MULTIUSER_INSTALLMODE_INSTDIR_REGISTRY_KEY "Software\${PRODUCT_NAME}"
!define MULTIUSER_INSTALLMODE_INSTDIR_REGISTRY_VALUENAME "InstallPath"

!include "MultiUser.nsh"
!include "nsExec.nsh"

; ---------------------------------------------------------------------------
; Paths (relative to this script's directory)
; ---------------------------------------------------------------------------
!define PRODUCT_EXE        "AzureMigrationTool.exe"
; Source: versioned exe when /DVERSION passed (build_installer.ps1), else unversioned
!ifdef VERSION
!define SOURCE_EXE         "..\dist\AzureMigrationTool_${VERSION}.exe"
!else
!define SOURCE_EXE         "..\dist\AzureMigrationTool.exe"
!endif
; Bundled ODBC Driver 18 x64 MSI (optional - install runs it during setup)
!define ODBC_MSI           "odbc\msodbcsql18_x64.msi"
; Bundled Azure CLI MSI (az login for AzCopy Entra uploads) - run download_azure_cli.ps1
!define AZURECLI_MSI       "azurecli\AzureCLI.msi"
; Bundled Java (Eclipse Temurin 17) for DB2/JDBC - run installer\download_java.ps1 to populate
!define JAVA_DIR           "java"
; SQL Server Command Line Utilities (bcp.exe) - run installer\build_installer.ps1 to download MSI
!define BCP_MSI            "tools\SqlCmdLnUtils.msi"
; AzCopy v10 (blob upload) - run installer\download_azcopy.ps1 or build_installer.ps1
!define AZCOPY_DIR         "azcopy"
; MariaDB client + MyDumper (Mydumper tab) - run installer\download_mydumper.ps1
!define MARIADB_CLIENT_DIR "mariadb_client"
!define MARIADB_LEGACY_CLIENT_DIR "mariadb_client_legacy"
!define MYDUMPER_DIR       "mydumper"

; ---------------------------------------------------------------------------
; Installer attributes
; ---------------------------------------------------------------------------
Name "${PRODUCT_NAME}"
; VERSION passed by build_installer.bat / build_installer.ps1 (e.g. /DVERSION=1.2.0)
!ifdef VERSION
OutFile "..\dist\AzureMigrationTool_Setup_${VERSION}.exe"
!else
OutFile "..\dist\AzureMigrationTool_Setup.exe"
!endif
; Placeholder; MultiUser + .onInit set real $INSTDIR
InstallDir "$PROGRAMFILES64\${PRODUCT_NAME}"
Unicode True

; ---------------------------------------------------------------------------
; UI (custom icon if present: run python build_exe.py — creates ..\resources\app.ico)
; ---------------------------------------------------------------------------
!if /FileExists "..\resources\app.ico"
  !define MUI_ICON "..\resources\app.ico"
  !define MUI_UNICON "..\resources\app.ico"
!endif
!define MUI_ABORTWARNING
!define MUI_BRANDINGTEXT "Developed by 66Degrees"
!define MUI_WELCOMEPAGE_TITLE "Welcome to ${PRODUCT_NAME} Setup"
!define MUI_WELCOMEPAGE_TEXT "This will install ${PRODUCT_NAME} and optional components.$\r$\n$\r$\nIf a previous version is already installed, Setup will close any running instances, uninstall the old version, then install this version.$\r$\n$\r$\nYou can install for the current user only, or for all users (requires administrator).$\r$\n$\r$\nIncluded: application; AzCopy (blob upload); Azure CLI (az login for blob auth); BCP/SQL Command Line tools (if bundled); MariaDB clients (10.11 + legacy 10.1 for older MySQL sources) and MyDumper tools (if bundled); ODBC Driver 18 (all-users); Java 17 for DB2/JDBC if bundled.$\r$\nThe app exe already contains the DB2 JDBC driver (db2jcc4.jar).$\r$\n$\r$\nClick Next to continue."
!define MUI_FINISHPAGE_TITLE "Completing ${PRODUCT_NAME} Setup"
!define MUI_FINISHPAGE_TEXT "${PRODUCT_NAME} has been installed.$\r$\n$\r$\nPer-user installs may skip machine-wide MSIs (ODBC / Azure CLI); use All users install or install those tools separately if needed.$\r$\n$\r$\nAfter setup, open the app and click Sign in to Azure (uses Azure CLI / browser).$\r$\n$\r$\nDeveloped by 66Degrees."
!define MUI_FINISHPAGE_RUN "$INSTDIR\${PRODUCT_EXE}"
!define MUI_FINISHPAGE_RUN_TEXT "Run ${PRODUCT_NAME} now"

; Run a console tool without flashing cmd.exe (taskkill, icacls, robocopy, msiexec).
!macro HiddenExecToLog command
  nsExec::ExecToLog ${command}
  Pop $0
!macroend

Function .onInit
  !insertmacro MULTIUSER_INIT
FunctionEnd

Function un.onInit
  !insertmacro MULTIUSER_UNINIT
FunctionEnd

; Close every running instance so upgrade/uninstall can replace locked files.
Function CloseRunningApplication
  DetailPrint "Closing running ${PRODUCT_NAME} processes..."
  ; /F force, /T kill process tree; non-zero when nothing is running — ignore.
  !insertmacro HiddenExecToLog '"$SYSDIR\taskkill.exe" /F /IM "${PRODUCT_EXE}" /T"'
  Sleep 1500
FunctionEnd

; Same close logic for the uninstaller binary (must be duplicated for un.*).
Function un.CloseRunningApplication
  DetailPrint "Closing running ${PRODUCT_NAME} processes..."
  !insertmacro HiddenExecToLog '"$SYSDIR\taskkill.exe" /F /IM "${PRODUCT_EXE}" /T"'
  Sleep 1500
FunctionEnd

; Remove a previous install (same scope: current user or all users) before copying new files.
Function UninstallPreviousVersion
  Push $R1
  Push $R2

  Call CloseRunningApplication

  ${if} $MultiUser.InstallMode == "AllUsers"
    Call upv_read_allusers
    ${IfThen} $R1 != "" ${|} Call upv_run_allusers ${|}
  ${else}
    Call upv_read_currentuser
    ${IfThen} $R1 != "" ${|} Call upv_run_currentuser ${|}
  ${endif}

  Pop $R2
  Pop $R1
FunctionEnd

Function upv_read_allusers
  ReadRegStr $R1 HKLM "Software\${PRODUCT_NAME}" "InstallPath"
  ${if} $R1 == ""
    ReadRegStr $R1 HKLM "${UNINSTALL_REG_KEY}" "InstallLocation"
  ${endif}
  ${if} $R1 == ""
    ReadRegStr $R1 HKLM "${LEGACY_UNINSTALL_KEY}" "InstallLocation"
  ${endif}
FunctionEnd

Function upv_read_currentuser
  ReadRegStr $R1 HKCU "Software\${PRODUCT_NAME}" "InstallPath"
  ${if} $R1 == ""
    ReadRegStr $R1 HKCU "${UNINSTALL_REG_KEY}" "InstallLocation"
  ${endif}
  ${if} $R1 == ""
    ReadRegStr $R1 HKCU "${LEGACY_UNINSTALL_KEY}" "InstallLocation"
  ${endif}
FunctionEnd

Function upv_run_allusers
  IfFileExists "$R1\Uninstall.exe" 0 upv_run_allusers_done
  DetailPrint "Removing previous version from $R1..."
  ExecWait '"$R1\Uninstall.exe" /allusers /S _?=$R1' $R2
upv_run_allusers_done:
FunctionEnd

Function upv_run_currentuser
  IfFileExists "$R1\Uninstall.exe" 0 upv_run_currentuser_done
  DetailPrint "Removing previous version from $R1..."
  ExecWait '"$R1\Uninstall.exe" /currentuser /S _?=$R1' $R2
upv_run_currentuser_done:
FunctionEnd

; Copy migration tools to ProgramData only on all-users (elevated) installs.
; Per-user setups keep tools under $INSTDIR\tools (avoids ~100 write errors under ProgramData).
Function PublishSharedMigrationTools
  ${if} $MultiUser.InstallMode != "AllUsers"
    DetailPrint "Per-user install: shared tools stay under the application folder."
    Return
  ${endif}
  CreateDirectory "$COMMONAPPDATA\AzureMigrationTool\tools"
  DetailPrint "Preparing ProgramData migration tools (all users)..."
  !insertmacro HiddenExecToLog '"$WINDIR\System32\icacls.exe" "$COMMONAPPDATA\AzureMigrationTool" /inheritance:e /grant Users:(OI)(CI)M /T"'
  !ifdef HAVE_MARIADB_CLIENT
  IfFileExists "$INSTDIR\tools\mariadb_client\*.*" 0 publish_skip_maria
  DetailPrint "Publishing MariaDB client to ProgramData..."
  CreateDirectory "$COMMONAPPDATA\AzureMigrationTool\tools\mariadb_client"
  !insertmacro HiddenExecToLog '"$WINDIR\System32\robocopy.exe" "$INSTDIR\tools\mariadb_client" "$COMMONAPPDATA\AzureMigrationTool\tools\mariadb_client" /E /IS /IT /R:2 /W:2 /NFL /NDL /NJH /NJS /NC /NS /NP"'
publish_skip_maria:
  !endif
  !ifdef HAVE_MARIADB_LEGACY_CLIENT
  IfFileExists "$INSTDIR\tools\mariadb_client_legacy\*.*" 0 publish_skip_maria_legacy
  DetailPrint "Publishing legacy MariaDB client to ProgramData..."
  CreateDirectory "$COMMONAPPDATA\AzureMigrationTool\tools\mariadb_client_legacy"
  !insertmacro HiddenExecToLog '"$WINDIR\System32\robocopy.exe" "$INSTDIR\tools\mariadb_client_legacy" "$COMMONAPPDATA\AzureMigrationTool\tools\mariadb_client_legacy" /E /IS /IT /R:2 /W:2 /NFL /NDL /NJH /NJS /NC /NS /NP"'
publish_skip_maria_legacy:
  !endif
  !ifdef HAVE_MYDUMPER
  IfFileExists "$INSTDIR\tools\mydumper\mydumper.exe" 0 publish_skip_md
  DetailPrint "Publishing MyDumper to ProgramData..."
  CreateDirectory "$COMMONAPPDATA\AzureMigrationTool\tools\mydumper"
  !insertmacro HiddenExecToLog '"$WINDIR\System32\robocopy.exe" "$INSTDIR\tools\mydumper" "$COMMONAPPDATA\AzureMigrationTool\tools\mydumper" /E /IS /IT /R:2 /W:2 /NFL /NDL /NJH /NJS /NC /NS /NP"'
publish_skip_md:
  !endif
FunctionEnd

!insertmacro MUI_PAGE_WELCOME
!insertmacro MULTIUSER_PAGE_INSTALLMODE
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH

!insertmacro MUI_UNPAGE_CONFIRM
!insertmacro MUI_UNPAGE_INSTFILES

!insertmacro MUI_LANGUAGE "English"

; ---------------------------------------------------------------------------
; Installer sections
; ---------------------------------------------------------------------------
Section "MainSection" SEC01
  Call UninstallPreviousVersion
  SetOutPath "$INSTDIR"

  ; Main exe (versioned in dist; install as AzureMigrationTool.exe for shortcuts)
  File /oname=${PRODUCT_EXE} "${SOURCE_EXE}"

  ; ODBC: machine-wide MSI only for all-users install (needs admin context)
  !ifdef HAVE_ODBC
  ${if} $MultiUser.InstallMode == "AllUsers"
    SetOutPath "$INSTDIR\odbc"
    File "${ODBC_MSI}"
    DetailPrint "Installing ODBC Driver 18 for SQL Server (all users)..."
    !insertmacro HiddenExecToLog '"$SYSDIR\msiexec.exe" /i "$INSTDIR\odbc\msodbcsql18_x64.msi" /quiet IACCEPTMSODBCSQLLICENSETERMS=YES'
    SetOutPath "$INSTDIR"
  ${else}
    DetailPrint "Skipping bundled ODBC MSI (per-user install). Install ODBC Driver 18 separately if required."
  ${endif}
  !endif

  ; Azure CLI: required for AzCopy Entra (AZCLI) blob uploads — machine-wide MSI
  !ifdef HAVE_AZURECLI
  ${if} $MultiUser.InstallMode == "AllUsers"
    SetOutPath "$INSTDIR\azurecli"
    File "${AZURECLI_MSI}"
    DetailPrint "Installing Microsoft Azure CLI (az) for blob upload sign-in..."
    !insertmacro HiddenExecToLog '"$SYSDIR\msiexec.exe" /i "$INSTDIR\azurecli\AzureCLI.msi" /quiet /norestart'
    SetOutPath "$INSTDIR"
  ${else}
    ; Per-user mode: still attempt MSI (may prompt elevation / fail without admin)
    SetOutPath "$INSTDIR\azurecli"
    File "${AZURECLI_MSI}"
    DetailPrint "Installing Microsoft Azure CLI (az) — may require administrator approval..."
    !insertmacro HiddenExecToLog '"$SYSDIR\msiexec.exe" /i "$INSTDIR\azurecli\AzureCLI.msi" /quiet /norestart'
    ${if} $0 != 0
      DetailPrint "Azure CLI MSI returned $0. Install manually: winget install Microsoft.AzureCLI"
    ${endif}
    SetOutPath "$INSTDIR"
  ${endif}
  !endif

  !ifdef HAVE_JAVA
  DetailPrint "Installing bundled Java (for DB2/JDBC)..."
  SetOutPath "$INSTDIR"
  File /r "${JAVA_DIR}"
  !endif

  !ifdef HAVE_BCP
  SetOutPath "$INSTDIR\tools"
  File "${BCP_MSI}"
  DetailPrint "Installing SQL Server Command Line Utilities (bcp.exe)..."
  !insertmacro HiddenExecToLog '"$SYSDIR\msiexec.exe" /i "$INSTDIR\tools\SqlCmdLnUtils.msi" /quiet /norestart'
  SetOutPath "$INSTDIR"
  !endif

  !ifdef HAVE_AZCOPY
  DetailPrint "Installing bundled AzCopy (blob upload)..."
  SetOutPath "$INSTDIR\tools\azcopy"
  File "${AZCOPY_DIR}\azcopy.exe"
  SetOutPath "$INSTDIR"
  !endif

  !ifdef HAVE_MARIADB_CLIENT
  DetailPrint "Installing bundled MariaDB client (MySQL/Mydumper)..."
  ; File /r includes the top-level folder name — SetOutPath must be the parent (not ...\mariadb_client).
  RMDir /r "$INSTDIR\tools\mariadb_client"
  SetOutPath "$INSTDIR\tools"
  File /r "${MARIADB_CLIENT_DIR}"
  SetOutPath "$INSTDIR"
  !endif

  !ifdef HAVE_MARIADB_LEGACY_CLIENT
  DetailPrint "Installing legacy MariaDB client (mysqldump for MySQL/MariaDB 10.1 sources)..."
  RMDir /r "$INSTDIR\tools\mariadb_client_legacy"
  SetOutPath "$INSTDIR\tools"
  File /r "${MARIADB_LEGACY_CLIENT_DIR}"
  SetOutPath "$INSTDIR"
  !endif

  !ifdef HAVE_MYDUMPER
  DetailPrint "Installing bundled MyDumper / MyLoader..."
  CreateDirectory "$INSTDIR\tools\mydumper"
  SetOutPath "$INSTDIR\tools\mydumper"
  File "${MYDUMPER_DIR}\mydumper.exe"
  File "${MYDUMPER_DIR}\myloader.exe"
  File /nonfatal "${MYDUMPER_DIR}\*.dll"
  SetOutPath "$INSTDIR"
  !endif

  Call PublishSharedMigrationTools

  ; Registry + uninstall (hive follows install mode; stable id for in-place upgrades)
  ${if} $MultiUser.InstallMode == "AllUsers"
    WriteRegStr HKLM "Software\${PRODUCT_NAME}" "InstallPath" "$INSTDIR"
    WriteUninstaller "$INSTDIR\Uninstall.exe"
    WriteRegStr HKLM "${UNINSTALL_REG_KEY}" "DisplayName" "${PRODUCT_NAME}"
    WriteRegStr HKLM "${UNINSTALL_REG_KEY}" "UninstallString" '"$INSTDIR\Uninstall.exe" /allusers'
    WriteRegStr HKLM "${UNINSTALL_REG_KEY}" "QuietUninstallString" '"$INSTDIR\Uninstall.exe" /allusers /S'
    WriteRegStr HKLM "${UNINSTALL_REG_KEY}" "InstallLocation" "$INSTDIR"
    WriteRegStr HKLM "${UNINSTALL_REG_KEY}" "Publisher" "${PRODUCT_PUBLISHER}"
  ${else}
    WriteRegStr HKCU "Software\${PRODUCT_NAME}" "InstallPath" "$INSTDIR"
    WriteUninstaller "$INSTDIR\Uninstall.exe"
    WriteRegStr HKCU "${UNINSTALL_REG_KEY}" "DisplayName" "${PRODUCT_NAME}"
    WriteRegStr HKCU "${UNINSTALL_REG_KEY}" "UninstallString" '"$INSTDIR\Uninstall.exe" /currentuser'
    WriteRegStr HKCU "${UNINSTALL_REG_KEY}" "QuietUninstallString" '"$INSTDIR\Uninstall.exe" /currentuser /S'
    WriteRegStr HKCU "${UNINSTALL_REG_KEY}" "InstallLocation" "$INSTDIR"
    WriteRegStr HKCU "${UNINSTALL_REG_KEY}" "Publisher" "${PRODUCT_PUBLISHER}"
  ${endif}
  !ifdef VERSION
    ${if} $MultiUser.InstallMode == "AllUsers"
      WriteRegStr HKLM "${UNINSTALL_REG_KEY}" "DisplayVersion" "${VERSION}"
    ${else}
      WriteRegStr HKCU "${UNINSTALL_REG_KEY}" "DisplayVersion" "${VERSION}"
    ${endif}
  !endif
  ; Drop legacy uninstall key from older installers (same display name, separate registry path).
  ${if} $MultiUser.InstallMode == "AllUsers"
    DeleteRegKey HKLM "${LEGACY_UNINSTALL_KEY}"
  ${else}
    DeleteRegKey HKCU "${LEGACY_UNINSTALL_KEY}"
  ${endif}

  ; Start Menu: SetShellVarContext was set by MultiUser (all vs current)
  CreateDirectory "$SMPROGRAMS\${PRODUCT_NAME}"
  CreateShortCut "$SMPROGRAMS\${PRODUCT_NAME}\${PRODUCT_NAME}.lnk" "$INSTDIR\${PRODUCT_EXE}" "" "$INSTDIR\${PRODUCT_EXE}" 0
  CreateShortCut "$SMPROGRAMS\${PRODUCT_NAME}\Uninstall.lnk" "$INSTDIR\Uninstall.exe" "" "$INSTDIR\Uninstall.exe" 0
SectionEnd

; ---------------------------------------------------------------------------
; Uninstaller
; ---------------------------------------------------------------------------
Section "Uninstall"
  Call un.CloseRunningApplication
  Delete "$INSTDIR\${PRODUCT_EXE}"
  Delete "$INSTDIR\Uninstall.exe"
  Delete "$INSTDIR\odbc\msodbcsql18_x64.msi"
  RMDir "$INSTDIR\odbc"
  Delete "$INSTDIR\azurecli\AzureCLI.msi"
  RMDir "$INSTDIR\azurecli"
  Delete "$INSTDIR\tools\SqlCmdLnUtils.msi"
  Delete "$INSTDIR\tools\azcopy\azcopy.exe"
  RMDir "$INSTDIR\tools\azcopy"
  RMDir /r "$INSTDIR\tools\mariadb_client"
  RMDir /r "$INSTDIR\tools\mariadb_client_legacy"
  Delete "$INSTDIR\tools\mydumper\mydumper.exe"
  Delete "$INSTDIR\tools\mydumper\myloader.exe"
  Delete "$INSTDIR\tools\mydumper\*.dll"
  RMDir "$INSTDIR\tools\mydumper"
  RMDir "$INSTDIR\tools"
  ${if} $MultiUser.InstallMode == "AllUsers"
    RMDir /r "$COMMONAPPDATA\AzureMigrationTool\tools"
    RMDir "$COMMONAPPDATA\AzureMigrationTool"
  ${endif}
  RMDir /r "$INSTDIR\java"
  RMDir "$INSTDIR"

  RMDir /r "$SMPROGRAMS\${PRODUCT_NAME}"

  ${if} $MultiUser.InstallMode == "AllUsers"
    DeleteRegKey HKLM "${UNINSTALL_REG_KEY}"
    DeleteRegKey HKLM "${LEGACY_UNINSTALL_KEY}"
    DeleteRegKey HKLM "Software\${PRODUCT_NAME}"
  ${else}
    DeleteRegKey HKCU "${UNINSTALL_REG_KEY}"
    DeleteRegKey HKCU "${LEGACY_UNINSTALL_KEY}"
    DeleteRegKey HKCU "Software\${PRODUCT_NAME}"
  ${endif}
SectionEnd
