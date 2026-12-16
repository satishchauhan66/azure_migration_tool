#!/usr/bin/env python
# Author: S@tish Chauhan

"""
Build Azure Migration Tool - Creates small exe with all dependencies.

Usage:
    python build_exe.py           # Build exe
    python build_exe.py --clean   # Clean and rebuild
    python build_exe.py --debug   # Build with console window
"""

import os
import sys
import shutil
import subprocess
import argparse
from pathlib import Path
from typing import Optional


def print_header(text):
    print("\n" + "=" * 60)
    print(f" {text}")
    print("=" * 60)


def ensure_bundled_db2_jdbc(drivers_dir: Path) -> bool:
    """
    Ensure drivers/db2jcc4.jar exists for PyInstaller bundling.
    Downloads once at build time into drivers/ (never at end-user runtime).
    """
    drivers_dir.mkdir(parents=True, exist_ok=True)
    jar_path = drivers_dir / "db2jcc4.jar"
    if jar_path.is_file() and jar_path.stat().st_size > 1_000_000:
        return True

    url = "https://repo1.maven.org/maven2/com/ibm/db2/jcc/11.5.9.0/jcc-11.5.9.0.jar"
    print(f"  Fetching DB2 JDBC driver for embed (build-time only)...")
    print(f"  {url}")
    try:
        import ssl
        import urllib.request

        ssl_context = ssl.create_default_context()
        # Corporate proxies sometimes break cert chains during build
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        with urllib.request.urlopen(url, context=ssl_context, timeout=120) as response:
            data = response.read()
        jar_path.write_bytes(data)
        if jar_path.is_file() and jar_path.stat().st_size > 1_000_000:
            print(f"  [OK] Embedded driver ready: {jar_path} ({jar_path.stat().st_size / 1024 / 1024:.1f} MB)")
            return True
        print("  [FAIL] Downloaded jar looks too small")
        return False
    except Exception as ex:
        print(f"  [FAIL] Could not fetch db2jcc4.jar: {ex}")
        print(f"  Place db2jcc4.jar manually in: {drivers_dir}")
        return False


def _write_ico_from_png(png_path: Path, ico_path: Path, app_dir: Path) -> bool:
    """Create a multi-resolution Windows .ico from a PNG (needs Pillow)."""
    try:
        from PIL import Image
    except ImportError:
        print("  Installing Pillow for icon generation...")
        subprocess.run(
            [sys.executable, "-m", "pip", "install", "pillow", "-q"],
            capture_output=True,
            text=True,
        )
        try:
            from PIL import Image
        except ImportError:
            print(
                "  [WARN] Pillow not available — install with: pip install pillow\n"
                "         Exe/installer will build without a custom icon until app.ico exists."
            )
            return False
    try:
        img = Image.open(png_path).convert("RGBA")
        sizes = [
            (16, 16),
            (24, 24),
            (32, 32),
            (48, 48),
            (64, 64),
            (128, 128),
            (256, 256),
        ]
        ico_path.parent.mkdir(parents=True, exist_ok=True)
        img.save(ico_path, format="ICO", sizes=sizes)
        rel = ico_path.relative_to(app_dir)
        print(f"  [OK] Wrote {rel} (from {png_path.name})")
        return True
    except Exception as e:
        print(f"  [WARN] Could not create app.ico: {e}")
        return False


def ensure_app_ico(app_dir: Path) -> Optional[Path]:
    """
    Resolve resources/logo.png (or legacy build/logo.png), refresh resources/app.ico.
    Returns path to app.ico if it exists or was created.
    """
    resources = app_dir / "resources"
    png_res = resources / "logo.png"
    png_build = app_dir / "build" / "logo.png"
    png = png_res if png_res.exists() else png_build
    if not png.exists():
        return None
    resources.mkdir(parents=True, exist_ok=True)
    if png == png_build and not png_res.exists():
        try:
            shutil.copy2(png, png_res)
            png = png_res
            print(f"  Copied build/logo.png -> resources/logo.png")
        except OSError as e:
            print(f"  [WARN] Could not copy logo to resources/: {e}")
    ico = resources / "app.ico"
    need = not ico.exists() or ico.stat().st_mtime < png.stat().st_mtime
    if need:
        if not _write_ico_from_png(png, ico, app_dir):
            return ico if ico.exists() else None
    return ico if ico.exists() else None


def ensure_bundled_mariadb_clients(app_dir: Path) -> bool:
    """Ensure MariaDB 10.11 + 10.1 legacy clients exist for PyInstaller / NSIS (build-time only)."""
    installer_dir = app_dir / "installer"
    main_mysql = (
        installer_dir
        / "mariadb_client"
        / "extracted"
        / "mariadb-10.11.10-winx64"
        / "bin"
        / "mysql.exe"
    )
    legacy_dump = (
        installer_dir
        / "mariadb_client_legacy"
        / "extracted"
        / "mariadb-10.1.48-winx64"
        / "bin"
        / "mysqldump.exe"
    )
    if main_mysql.is_file() and legacy_dump.is_file():
        print("  [OK] MariaDB clients present for bundle (10.11 + legacy 10.1)")
        return True
    if not sys.platform.startswith("win"):
        print("  [WARN] MariaDB client ZIPs not bundled; run download scripts on Windows before release.")
        return main_mysql.is_file() or legacy_dump.is_file()

    scripts = (
        installer_dir / "download_mariadb_client.ps1",
        installer_dir / "download_mariadb_legacy_client.ps1",
    )
    for script in scripts:
        if not script.is_file():
            print(f"  [FAIL] Missing {script}")
            return False
        print(f"  Running {script.name} (build-time)...")
        result = subprocess.run(
            [
                "powershell.exe",
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                str(script),
            ],
            cwd=str(installer_dir),
            capture_output=True,
            text=True,
            timeout=900,
        )
        if result.returncode != 0:
            tail = ((result.stdout or "") + "\n" + (result.stderr or "")).strip()[-1500:]
            print(f"  [FAIL] {script.name} exited {result.returncode}")
            if tail:
                print(tail)
            return False

    ok = main_mysql.is_file() and legacy_dump.is_file()
    if ok:
        print("  [OK] MariaDB clients ready (10.11 + legacy 10.1)")
    else:
        print("  [FAIL] MariaDB client folders incomplete after download scripts.")
    return ok


def build_pyinstaller(app_dir: Path, console: bool = False) -> bool:
    """Build exe with PyInstaller."""
    
    print("  Checking PyInstaller...")
    try:
        import PyInstaller
    except ImportError:
        print("  Installing PyInstaller...")
        subprocess.run([sys.executable, '-m', 'pip', 'install', 'pyinstaller', '-q'])
    
    project_root = app_dir.parent
    drivers_dir = app_dir / 'drivers'
    
    # Build datas list (Legacy tabs use azure_migration_tool.validation only – no db2_azure_validation)
    datas_list = []
    
    # Add drivers folder (includes db2jcc4.jar for DB2 connections)
    db2_jar = drivers_dir / 'db2jcc4.jar'
    if not db2_jar.is_file() or db2_jar.stat().st_size < 1_000_000:
        print("  [FAIL] drivers/db2jcc4.jar missing — cannot bundle DB2 JDBC driver")
        return False
    if drivers_dir.exists():
        datas_list.append((str(drivers_dir), 'drivers'))

    java_bundle = app_dir / 'installer' / 'java'
    java_exe = java_bundle / 'bin' / 'java.exe'
    if java_exe.is_file():
        datas_list.append((str(java_bundle), 'bundle/java'))
        print(f"  [OK] Bundling Java for DB2 JDBC: {java_exe}")
    else:
        print(
            "  [INFO] Java not embedded in exe — run installer\\download_java.ps1 "
            "and rebuild, or use build_installer.ps1 -IncludeJava"
        )

    # BCP / SQL Command Line Utilities MSI (run installer/build_installer.ps1 to download)
    for tools_candidate in (app_dir / 'tools', app_dir / 'installer' / 'tools'):
        if tools_candidate.is_dir() and any(tools_candidate.glob('*.msi')):
            datas_list.append((str(tools_candidate), 'tools'))
            break

    # AzCopy v10 (run installer/download_azcopy.ps1 or build_installer.ps1)
    azcopy_candidates = (
        app_dir / 'tools' / 'azcopy',
        app_dir / 'installer' / 'azcopy',
    )
    for azcopy_dir in azcopy_candidates:
        azcopy_exe = azcopy_dir / 'azcopy.exe'
        if azcopy_exe.is_file():
            datas_list.append((str(azcopy_dir), 'tools/azcopy'))
            print(f"  [OK] Bundling AzCopy: {azcopy_exe}")
            break
    else:
        print(
            "  [WARN] AzCopy not bundled — run installer\\download_azcopy.ps1 before build "
            "(blob upload will require a system AzCopy install)."
        )

    # MariaDB client (MyDumper DLLs / mysql.exe) — run installer/download_mariadb_client.ps1
    maria_candidates = (
        app_dir / 'tools' / 'mariadb_client',
        app_dir / 'installer' / 'mariadb_client',
    )
    for maria_dir in maria_candidates:
        mysql_exe = maria_dir / 'extracted' / 'mariadb-10.11.10-winx64' / 'bin' / 'mysql.exe'
        if mysql_exe.is_file():
            datas_list.append((str(maria_dir), 'tools/mariadb_client'))
            print(f"  [OK] Bundling MariaDB client: {mysql_exe}")
            break
    else:
        print(
            "  [WARN] MariaDB client not bundled — run installer\\download_mariadb_client.ps1 "
            "before build (Mydumper tab / MySQL TLS)."
        )

    legacy_maria_candidates = (
        app_dir / 'tools' / 'mariadb_client_legacy',
        app_dir / 'installer' / 'mariadb_client_legacy',
    )
    for legacy_dir in legacy_maria_candidates:
        legacy_dump = (
            legacy_dir / 'extracted' / 'mariadb-10.1.48-winx64' / 'bin' / 'mysqldump.exe'
        )
        if legacy_dump.is_file():
            datas_list.append((str(legacy_dir), 'tools/mariadb_client_legacy'))
            print(f"  [OK] Bundling legacy MariaDB client: {legacy_dump}")
            break
    else:
        print(
            "  [FAIL] Legacy MariaDB 10.1 client not bundled — run "
            "installer\\download_mariadb_legacy_client.ps1 before release."
        )
        return False

    # MyDumper / MyLoader — run installer/download_mydumper.ps1 when Windows ZIP URL or exes present
    mydumper_candidates = (
        app_dir / 'tools' / 'mydumper',
        app_dir / 'installer' / 'mydumper',
    )
    for my_dir in mydumper_candidates:
        md = my_dir / 'mydumper.exe'
        ml = my_dir / 'myloader.exe'
        if md.is_file() and ml.is_file():
            datas_list.append((str(my_dir), 'tools/mydumper'))
            print(f"  [OK] Bundling MyDumper: {md}")
            break
    else:
        print(
            "  [WARN] MyDumper not bundled — run installer\\download_mydumper.ps1 "
            "(set mydumper_windows.url or place exes in installer\\mydumper)."
        )
    
    # Add gui, setup, backup, and src folders
    for subdir in ['gui', 'setup', 'backup', 'src']:
        subdir_path = app_dir / subdir
        if subdir_path.exists():
            datas_list.append((str(subdir_path), subdir))
    
    datas_str = repr(datas_list)
    console_str = "True" if console else "False"

    icon_path = ensure_app_ico(app_dir)
    icon_line = ""
    if icon_path and icon_path.is_file():
        # Forward slashes work in PyInstaller spec on Windows
        icon_spec = icon_path.resolve().as_posix()
        icon_line = f'\n    icon=r"{icon_spec}",'

    # Create spec file
    spec_content = f'''# -*- mode: python ; coding: utf-8 -*-
from PyInstaller.utils.hooks import collect_submodules, collect_all

# Small exe - PySpark NOT bundled (users install it via: pip install pyspark)
# DB2 JDBC driver IS bundled in drivers folder

app_datas = {datas_str}

# WAM broker (SSMS-style MFA) ships a native runtime (pymsalruntime) — bundle its
# binaries/data/submodules so the frozen exe can do broker sign-in. Optional: if the
# package isn't installed, skip it gracefully.
_broker_datas, _broker_binaries, _broker_hidden = [], [], []
try:
    _broker_datas, _broker_binaries, _broker_hidden = collect_all("pymsalruntime")
except Exception:
    pass
try:
    _broker_hidden += collect_submodules("azure.identity.broker")
except Exception:
    pass
app_datas = app_datas + _broker_datas

# Collect ALL submodules from packages that use dynamic/lazy imports
_azure_hidden = (
    collect_submodules("azure.storage.blob")
    + collect_submodules("azure.identity")
    + collect_submodules("azure.core")
    + collect_submodules("azure.mgmt.storage")
    + collect_submodules("azure.mgmt.subscription")
    + collect_submodules("azure.mgmt.datafactory")
    + collect_submodules("azure.keyvault.secrets")
    + collect_submodules("msal")
    + _broker_hidden
)

a = Analysis(
    [r"{app_dir / 'main.py'}"],
    pathex=[r"{project_root}", r"{app_dir}"],
    binaries=_broker_binaries,
    datas=app_datas,
    hiddenimports=_azure_hidden + [
        # App modules - gui
        "gui", "gui.main_window",
        "gui.tabs", "gui.tabs.schema_tab", "gui.tabs.data_migration_tab",
        "gui.tabs.data_validation_tab", "gui.tabs.schema_validation_tab",
        "gui.tabs.mi_pitr_restore_tab", "gui.tabs.mi_pitr_bulk_restore_tab",
        "gui.tabs.legacy_schema_validation_tab", "gui.tabs.legacy_data_validation_tab",
        "gui.tabs.full_migration_tab", "gui.tabs.project_tab",
        "gui.tabs.backup_restore_tab", "gui.tabs.adf_trigger_tab",
        "gui.tabs.identity_cdc_tab",
        "gui.utils", "gui.utils.schema_comparison", "gui.utils.log_console",
        "gui.utils.database_utils", "gui.utils.db2_type_mapping", "gui.utils.db2_schema",
        "gui.utils.schema_matching", "gui.utils.schema_remap", "gui.utils.compare_keys",
        "gui.utils.schema_script_generator",
        "gui.utils.excel_utils", "gui.utils.scrollable_frame", "gui.utils.canvas_mousewheel",
        "gui.utils.server_config", "gui.utils.blob_config", "gui.utils.backup_capacity",
        "gui.utils.tooltip", "gui.utils.input_history", "gui.utils.schema_column_align",
        "gui.widgets", "gui.widgets.connection_widget", "gui.widgets.source_target_db_mapping",
        "gui.widgets.schema_tree",
        "gui.widgets.schema_diff_viewer", "gui.widgets.azure_blob_browser",
        "gui.dialogs", "gui.dialogs.restore_preview_dialog",
        "gui.dialogs.prerequisites_row_dialog",
        "gui.utils.prerequisites_profiles",
        # Setup
        "setup", "setup.auto_setup",
        # Validation (Legacy schema/data comparison – Python only)
        "validation", "validation.schema_service", "validation.data_service",
        "validation.run_subprocess", "validation.connections", "validation.config",
        "validation.azure_catalog",
        # Local backup module
        "backup", "backup.exporters",
        # src module (schema backup/restore/migration)
        "src", "src.backup", "src.backup.exporters", "src.backup.schema_backup",
        "src.backup.bak_to_blob", "src.backup.local_backup_and_upload",
        "src.backup.db2_schema_backup", "src.backup.db2_backup_exporters",
        "src.restore", "src.restore.schema_restore", "src.restore.nullability_fix",
        "src.restore.restore_from_blob", "src.restore.restore_from_disk", "src.restore.download_from_blob",
        "src.migration", "src.migration.data_migration", "src.migration.bcp_preflight",
        "src.migration.prerequisites_check",
        "gui.tabs.prerequisites_tool_tab",
        "src.utils.bcp_tools",
        "src.orchestration", "src.orchestration.full_migration",
        "src.utils", "src.utils.database", "src.utils.sql", "src.utils.paths",
        "src.utils.redact_secrets", "src.utils.subprocess_utils",
        "src.azure_mgmt", "src.azure_mgmt.mi_pitr_restore",
        "utils", "utils.azure_shared_credential",
        "utils.adf_client", "utils.keyvault_client",
        "utils.driver_utils", "utils.identity_cdc",
        "src.utils.config", "src.utils.logging", "src.utils.azure_compat",
        "src.utils.app_update",
        # External modules (Legacy tabs: no PySpark, no db2_azure_validation)
        "jaydebeapi", "jpype1", "jpype", "jpype.imports", "pyodbc", "pandas",
        "openpyxl", "requests", "msal",
        # Azure SDK (blob backup/restore, identity, management)
        "azure", "azure.identity", "azure.identity._credentials",
        "azure.identity._credentials.azure_cli",
        "azure.identity._credentials.azure_powershell",
        "azure.identity._credentials.browser",
        "azure.identity._credentials.chained",
        "azure.identity._credentials.default",
        "azure.identity._credentials.managed_identity",
        "azure.identity._internal",
        "azure.core", "azure.core.credentials",
        "azure.core.pipeline", "azure.core.pipeline.policies",
        "azure.core.pipeline.transport",
        "azure.core.exceptions", "azure.core.rest",
        "azure.storage", "azure.storage.blob",
        "azure.storage.blob._shared",
        "azure.storage.blob._shared.authentication",
        "azure.storage.blob._shared.policies",
        "azure.storage.blob._blob_client",
        "azure.storage.blob._blob_service_client",
        "azure.storage.blob._container_client",
        "azure.storage.blob._serialize", "azure.storage.blob._deserialize",
        "azure.storage.blob._generated",
        "azure.storage.blob._generated.operations",
        "azure.storage.blob._generated.models",
        "azure.mgmt.storage", "azure.mgmt.subscription",
        "azure.mgmt.datafactory", "azure.keyvault.secrets",
        # WAM broker (SSMS-style MFA)
        "azure.identity.broker", "pymsalruntime",
        "tkinter", "tkinter.ttk", "tkinter.messagebox", "tkinter.filedialog",
        "tkinter.scrolledtext",
    ],
    hookspath=[],
    hooksconfig={{}},
    runtime_hooks=[],
    excludes=[
        "matplotlib", "scipy", "numpy.testing", "pytest",
        # Exclude pyspark completely - users install it separately
        "pyspark", "pyspark.sql", "pyspark.errors", "pyspark.util",
        "py4j",
    ],
    noarchive=False,
)

pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name="AzureMigrationTool",
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    runtime_tmpdir=None,
    console={console_str},{icon_line}
)
'''
    
    spec_file = app_dir / 'AzureMigrationTool.spec'
    spec_file.write_text(spec_content)
    print(f"  Created spec file")
    
    cmd = [
        sys.executable, '-m', 'PyInstaller',
        '--noconfirm',
        '--distpath', str(app_dir / 'dist'),
        '--workpath', str(app_dir / 'build'),
        str(spec_file),
    ]
    
    print("  Building exe (this takes a few minutes)...")
    result = subprocess.run(cmd, cwd=str(app_dir), capture_output=True, text=True)
    
    exe = app_dir / 'dist' / 'AzureMigrationTool.exe'
    if exe.exists():
        size = exe.stat().st_size / (1024 * 1024)
        # Get version and rename to single versioned file (AzureMigrationTool_1.2.0.exe)
        version = None
        init_py = app_dir / '__init__.py'
        if init_py.exists():
            try:
                text = init_py.read_text(encoding='utf-8')
                import re
                m = re.search(r'__version__\s*=\s*["\']([^"\']+)["\']', text)
                if m:
                    version = m.group(1).strip()
            except Exception:
                pass
        if version:
            versioned = app_dir / 'dist' / f'AzureMigrationTool_{version}.exe'
            exe.rename(versioned)
            print(f"  Built: {versioned.name} ({size:.0f} MB)")
        else:
            print(f"  Built: {exe.name} ({size:.0f} MB)")
        return True
    else:
        print(f"  Build failed!")
        print("  STDOUT:", result.stdout[-2000:] if result.stdout else "None")
        print("  STDERR:", result.stderr[-2000:] if result.stderr else "None")
        return False


def main():
    parser = argparse.ArgumentParser(description='Build Azure Migration Tool')
    parser.add_argument('--clean', action='store_true', help='(Legacy flag, clean is now the default)')
    parser.add_argument('--no-clean', action='store_true', help='Skip cleaning build/dist (reuse cache)')
    parser.add_argument('--debug', action='store_true', help='Build with console window')
    args = parser.parse_args()
    
    # All paths relative to this script (azure_migration_tool folder)
    app_dir = Path(__file__).parent.resolve()
    dist_dir = app_dir / 'dist'
    build_dir = app_dir / 'build'
    drivers_dir = app_dir / 'drivers'
    
    print_header("Azure Migration Tool - Build System")
    print(f"App Directory: {app_dir}")
    
    # Always clean unless --no-clean is passed (ensures new packages are picked up)
    if not args.no_clean:
        print("\nCleaning previous build...")
        for d in [dist_dir, build_dir]:
            if d.exists():
                shutil.rmtree(d)
                print(f"  Removed {d.name}")
        spec_file = app_dir / 'AzureMigrationTool.spec'
        if spec_file.exists():
            spec_file.unlink()
            print("  Removed AzureMigrationTool.spec")
    
    # Check / embed drivers (build-time only — runtime never downloads)
    print("\nChecking bundled drivers...")
    drivers_dir.mkdir(exist_ok=True)

    db2_jar = drivers_dir / 'db2jcc4.jar'
    if not db2_jar.exists() or db2_jar.stat().st_size < 1_000_000:
        if not ensure_bundled_db2_jdbc(drivers_dir):
            print("\n[FAIL] db2jcc4.jar is required to build the exe.")
            print(f"  Place it in: {drivers_dir}")
            print("  Or run: .\\installer\\download_db2_jdbc.ps1")
            return 1
    if db2_jar.exists() and db2_jar.stat().st_size >= 1_000_000:
        size = db2_jar.stat().st_size / (1024 * 1024)
        print(f"  [OK] db2jcc4.jar ({size:.1f} MB) — will be embedded in exe")
    else:
        print("\n[FAIL] db2jcc4.jar missing or too small after fetch attempt.")
        print(f"  Expected: {db2_jar}")
        return 1

    print("\nChecking bundled MariaDB clients (setup installs both)...")
    if sys.platform.startswith("win") and not ensure_bundled_mariadb_clients(app_dir):
        print("\n[FAIL] MariaDB 10.11 + legacy 10.1 clients are required for release builds.")
        print("  Run: .\\installer\\download_mariadb_client.ps1")
        print("       .\\installer\\download_mariadb_legacy_client.ps1")
        return 1

    # Build
    print_header("Building Executable")
    if not build_pyinstaller(app_dir, args.debug):
        print("\nBuild failed!")
        return 1
    
    # Summary (exe is versioned: AzureMigrationTool_<version>.exe)
    version = None
    init_py = app_dir / '__init__.py'
    if init_py.exists():
        try:
            import re
            text = init_py.read_text(encoding='utf-8')
            m = re.search(r'__version__\s*=\s*["\']([^"\']+)["\']', text)
            if m:
                version = m.group(1).strip()
        except Exception:
            pass
    exe_path = (dist_dir / f'AzureMigrationTool_{version}.exe') if version else (dist_dir / 'AzureMigrationTool.exe')
    if exe_path.exists():
        size = exe_path.stat().st_size / (1024 * 1024)
        print_header("BUILD SUCCESSFUL!")
        print(f"\nExecutable: {exe_path}")
        print(f"Size: {size:.0f} MB")
        
        print("\n" + "-" * 60)
        print("REQUIRED ON DESTINATION (target PC):")
        print("-" * 60)
        print("• Windows (this exe is Windows-only)")
        print("• ODBC Driver for SQL Server (for Azure SQL / SQL Server)")
        print("  Install: https://aka.ms/downloadmsodbcsql or use Tools > Install database driver")
        print("• Java 11+ ONLY if you use Compare DB2 (Schema/Data) tabs (for DB2 connection)")
        print("  Install: https://adoptium.net/")
        print("• No Python or PySpark needed on target – everything is bundled in the exe")
        print("\nTO USE: Copy the exe to target PC and double-click to run.")
        scripts_dir = app_dir.parent / 'scripts'
        if scripts_dir.exists():
            print("\nFor target PCs that show dependency errors (e.g. VCRUNTIME140.dll missing),")
            print("  copy the 'scripts' folder next to the exe and run Install-Dependencies-and-Run.bat")
            print(f"  Scripts: {scripts_dir}")
        
        print("\nBUNDLED DRIVERS:")
        if db2_jar.exists():
            print("  - db2jcc4.jar (DB2 JDBC driver)")
        else:
            print("  - None (add db2jcc4.jar to drivers folder)")
    
    return 0


if __name__ == '__main__':
    sys.exit(main())
