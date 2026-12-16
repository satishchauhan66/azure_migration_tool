# Author: Satish Chauhan

"""Locate mydumper/myloader and prepare PATH for bundled MySQL/MariaDB client libraries."""

from __future__ import annotations

import logging
import os
import re
import shutil
import sys
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

from .bcp_tools import get_app_base_dir, get_bundled_resource_dir

MARIADB_CLIENT_VERSION = "10.11.10"
MARIADB_ZIP_NAME = f"mariadb-{MARIADB_CLIENT_VERSION}-winx64.zip"
MARIADB_DOWNLOAD_URL = (
    f"https://downloads.mariadb.com/MariaDB/mariadb-{MARIADB_CLIENT_VERSION}"
    f"/winx64-packages/{MARIADB_ZIP_NAME}"
)

# Older MariaDB/MySQL sources (e.g. 10.1): use matching-era mysqldump (avoids generation_expression IS errors).
MARIADB_LEGACY_CLIENT_VERSION = "10.1.48"
MARIADB_LEGACY_ZIP_NAME = f"mariadb-{MARIADB_LEGACY_CLIENT_VERSION}-winx64.zip"
MARIADB_LEGACY_DOWNLOAD_URL = (
    f"https://archive.mariadb.org/mariadb-{MARIADB_LEGACY_CLIENT_VERSION}"
    f"/winx64-packages/{MARIADB_LEGACY_ZIP_NAME}"
)

logger = logging.getLogger(__name__)

_SHARED_TOOLS_DIRNAME = "AzureMigrationTool"


def shared_migration_tools_root() -> Path:
    """Machine-wide folder (all users): e.g. C:\\ProgramData\\AzureMigrationTool\\tools."""
    override = (os.environ.get("AMT_SHARED_TOOLS_ROOT") or "").strip()
    if override:
        return Path(override)
    program_data = (os.environ.get("ProgramData") or "").strip()
    if not program_data:
        program_data = r"C:\ProgramData"
    return Path(program_data) / _SHARED_TOOLS_DIRNAME / "tools"


def _unique_paths(candidates: List[Path]) -> List[Path]:
    seen: set[str] = set()
    out: List[Path] = []
    for p in candidates:
        key = str(p).lower()
        if key in seen:
            continue
        seen.add(key)
        out.append(p)
    return out


_EXE_NAMES = (
    ("mydumper.exe", "mydumper"),
    ("myloader.exe", "myloader"),
)


def bundled_mydumper_search_roots() -> List[Path]:
    """Directories that may contain mydumper/myloader."""
    shared = shared_migration_tools_root()
    repo = Path(__file__).resolve().parent.parent.parent.parent
    roots: List[Path] = [
        shared / "mydumper",
        shared / "mydumper" / "bin",
    ]
    for base in (get_app_base_dir(), get_bundled_resource_dir()):
        roots.extend([base / "tools" / "mydumper", base / "tools" / "mydumper" / "bin"])
    roots.extend([repo / "tools" / "mydumper", repo / "tools" / "mydumper" / "bin"])
    return _unique_paths(roots)


def mariadb_client_bin_dirs() -> List[Path]:
    """MariaDB client folders (libmysql) often required by mydumper on Windows."""
    version_dir = f"mariadb-{MARIADB_CLIENT_VERSION}-winx64"
    rel = Path("mariadb_client") / "extracted" / version_dir / "bin"
    repo = Path(__file__).resolve().parent.parent.parent.parent
    dirs: List[Path] = [shared_migration_tools_root() / rel]
    for base in (get_app_base_dir(), get_bundled_resource_dir(), repo):
        dirs.append(base / "tools" / rel)
    dirs.append(repo / "installer" / rel)
    unique: List[Path] = []
    for d in _unique_paths(dirs):
        if d.is_dir():
            unique.append(d)
    return unique


def get_mydumper_bundle_dir() -> Path:
    return shared_migration_tools_root() / "mydumper"


def get_mariadb_client_target_dir() -> Path:
    return (
        shared_migration_tools_root()
        / "mariadb_client"
        / "extracted"
        / f"mariadb-{MARIADB_CLIENT_VERSION}-winx64"
    )


def get_mariadb_legacy_client_target_dir() -> Path:
    return (
        shared_migration_tools_root()
        / "mariadb_client_legacy"
        / "extracted"
        / f"mariadb-{MARIADB_LEGACY_CLIENT_VERSION}-winx64"
    )


def mariadb_legacy_bin_dirs() -> List[Path]:
    version_dir = f"mariadb-{MARIADB_LEGACY_CLIENT_VERSION}-winx64"
    rel = Path("mariadb_client_legacy") / "extracted" / version_dir / "bin"
    repo = Path(__file__).resolve().parent.parent.parent.parent
    dirs: List[Path] = [shared_migration_tools_root() / rel]
    for base in (get_app_base_dir(), get_bundled_resource_dir(), repo):
        dirs.append(base / "tools" / rel)
    dirs.append(repo / "installer" / "mariadb_client_legacy" / "extracted" / version_dir / "bin")
    unique: List[Path] = []
    for d in _unique_paths(dirs):
        if d.is_dir():
            unique.append(d)
    return unique


def parse_server_version(version: str) -> Tuple[int, int]:
    m = re.search(r"(\d+)\.(\d+)", version or "")
    if not m:
        return (99, 99)
    return int(m.group(1)), int(m.group(2))


def needs_legacy_mysqldump(server_version: str) -> bool:
    """True when a 10.11 client mysqldump is known to break against this server version."""
    major, minor = parse_server_version(server_version)
    if major < 10:
        return True
    if major == 10 and minor < 2:
        return True
    return False


def find_legacy_mysqldump_exe() -> Optional[str]:
    for d in mariadb_legacy_bin_dirs():
        p = d / "mysqldump.exe"
        if p.is_file():
            return str(p.resolve())
    return None


def legacy_mariadb_client_missing_message() -> str:
    return (
        f"MariaDB/MySQL 10.1 (or older) sources need mysqldump from MariaDB "
        f"{MARIADB_LEGACY_CLIENT_VERSION}.\n\n"
        "This PC does not have the legacy client that ships inside the setup installer.\n"
        "Install or upgrade using the latest Azure Migration Tool_Setup_*.exe "
        "(it installs tools\\mariadb_client_legacy automatically).\n\n"
        f"Expected location after setup: "
        r"Program Files\Azure Migration Tool\tools\mariadb_client_legacy"
    )


def pick_mysqldump_exe(server_version: Optional[str] = None) -> Optional[str]:
    if server_version and needs_legacy_mysqldump(server_version):
        legacy = find_legacy_mysqldump_exe()
        if legacy:
            return legacy
    for d in mariadb_client_bin_dirs():
        p = d / "mysqldump.exe"
        if p.is_file():
            return str(p.resolve())
    if server_version and needs_legacy_mysqldump(server_version):
        return find_legacy_mysqldump_exe()
    return shutil.which("mysqldump.exe") or shutil.which("mysqldump")


def _copy_mariadb_dlls_to(target: Path) -> None:
    target.mkdir(parents=True, exist_ok=True)
    for bin_dir in mariadb_client_bin_dirs():
        for dll in bin_dir.glob("*.dll"):
            shutil.copy2(dll, target / dll.name)
        return


def download_mariadb_client_python(
    log: Optional[Callable[[str], None]] = None,
) -> Tuple[bool, str]:
    """Download and extract official MariaDB Windows client ZIP into tools/mariadb_client."""
    import tempfile
    import urllib.request
    import zipfile

    _log = log or (lambda _m: None)
    target = get_mariadb_client_target_dir()
    mysql_exe = target / "bin" / "mysql.exe"
    if mysql_exe.is_file() and mysql_exe.stat().st_size > 100_000:
        return True, f"MariaDB client already installed: {target}"
    _log(f"Downloading {MARIADB_DOWNLOAD_URL} ...")
    try:
        with tempfile.TemporaryDirectory(prefix="amt_mariadb_") as tmp:
            zip_path = Path(tmp) / MARIADB_ZIP_NAME
            urllib.request.urlretrieve(MARIADB_DOWNLOAD_URL, zip_path)  # noqa: S310
            if zip_path.stat().st_size < 1_000_000:
                return False, "MariaDB download was too small."
            extract_root = Path(tmp) / "extract"
            extract_root.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(zip_path, "r") as zf:
                zf.extractall(extract_root)
            folder = extract_root / f"mariadb-{MARIADB_CLIENT_VERSION}-winx64"
            if not (folder / "bin" / "mysql.exe").is_file():
                return False, "MariaDB ZIP layout unexpected (missing bin/mysql.exe)."
            if target.parent.exists():
                shutil.rmtree(target.parent, ignore_errors=True)
            shutil.copytree(folder, target)
    except Exception as e:
        return False, f"MariaDB download failed: {e}"
    _copy_mariadb_dlls_to(get_mydumper_bundle_dir())
    return True, f"Database client installed for all users under {shared_migration_tools_root()}"


def run_download_scripts(
    *,
    allow_partial_mydumper: bool = True,
    log: Optional[Callable[[str], None]] = None,
) -> Tuple[bool, str]:
    """
    Run installer PowerShell download scripts (MariaDB + mydumper).
    Returns (success, message). success=True if MariaDB installed; mydumper may still be missing.
    """
    from .subprocess_utils import run_silent

    _log = log or (lambda _m: None)
    if not sys.platform.startswith("win"):
        return False, "Automatic download is supported on Windows only."

    repo = Path(__file__).resolve().parent.parent.parent
    ps = repo / "installer" / "download_mydumper.ps1"
    if not ps.is_file():
        ps = repo.parent / "azure_migration_tool" / "installer" / "download_mydumper.ps1"
    if not ps.is_file():
        _log("PowerShell bundle script not found; using Python MariaDB download only.")
        ok_m, msg_m = download_mariadb_client_python(log=_log)
        if ok_m and migration_engine_ready():
            return True, "Migration tools are ready."
        if ok_m:
            return False, msg_m + " " + install_instructions()
        return False, msg_m

    args = [
        "powershell.exe",
        "-NoProfile",
        "-ExecutionPolicy",
        "Bypass",
        "-File",
        str(ps),
    ]
    if allow_partial_mydumper:
        args.append("-AllowPartial")
    _log(f"Installing to shared folder: {shared_migration_tools_root()}")
    try:
        r = run_silent(args, capture_output=True, text=True, timeout=900, cwd=str(ps.parent))
    except Exception as e:
        return False, str(e)
    out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
    for line in out.splitlines():
        text = line.strip()
        if not text:
            continue
        if "already present" in text.lower() or text.lower().startswith("mariadb client installed"):
            _log(text)
        elif "migration engine ready" in text.lower() or "downloading mariadb" in text.lower():
            _log(text)
        elif "migration engine package was not" in text.lower():
            _log(text)
        elif "database client is in" in text.lower():
            _log(text.split(":")[0] + " (see status line above).")
    shared = shared_migration_tools_root()
    if r.returncode == 0 and migration_engine_ready():
        return True, (
            f"Migration tools are ready for all users ({migration_engine_label()}).\n{shared}"
        )
    if r.returncode == 0:
        return False, install_instructions()
    return False, (
        f"Could not install tools under {shared}. "
        "Run the app once as Administrator or use the full setup installer."
    )


def prepare_mydumper_env(env: Optional[Dict[str, str]] = None) -> Dict[str, str]:
    """Prepend bundled tool and MariaDB client bin dirs to PATH."""
    merged = dict(env or os.environ)
    prefixes: List[str] = []
    for root in bundled_mydumper_search_roots():
        if root.is_dir():
            prefixes.append(str(root.resolve()))
    for d in mariadb_client_bin_dirs():
        prefixes.append(str(d.resolve()))
    path_val = merged.get("PATH", "")
    for prefix in prefixes:
        if prefix.lower() not in path_val.lower():
            path_val = prefix + os.pathsep + path_val
    merged["PATH"] = path_val
    return merged


def _find_in_roots(roots: List[Path], names: Tuple[str, ...]) -> Optional[str]:
    for root in roots:
        if not root.is_dir():
            continue
        for name in names:
            p = root / name
            if p.is_file():
                return str(p.resolve())
    return None


def find_mydumper_exe(*, override: Optional[str] = None) -> Optional[str]:
    if override and Path(override).is_file():
        return str(Path(override).resolve())
    roots = bundled_mydumper_search_roots()
    found = _find_in_roots(roots, _EXE_NAMES[0])
    if found:
        return found
    for name in _EXE_NAMES[0]:
        w = shutil.which(name)
        if w:
            return w
    return None


def find_mysqldump_exe(server_version: Optional[str] = None) -> Optional[str]:
    return pick_mysqldump_exe(server_version)


def ensure_legacy_mariadb_client_python(
    log: Optional[Callable[[str], None]] = None,
    *,
    allow_download: bool = True,
) -> Tuple[bool, str]:
    """Install MariaDB 10.1 Windows client for dumps from 10.1 / older sources."""
    if find_legacy_mysqldump_exe():
        target = get_mariadb_legacy_client_target_dir()
        return True, f"Legacy client already installed: {target}"
    if not allow_download:
        return False, legacy_mariadb_client_missing_message()
    import tempfile
    import urllib.request
    import zipfile

    _log = log or (lambda _m: None)
    target = get_mariadb_legacy_client_target_dir()

    _log(f"Downloading legacy MariaDB client {MARIADB_LEGACY_CLIENT_VERSION}...")
    try:
        with tempfile.TemporaryDirectory(prefix="amt_mariadb_legacy_") as tmp:
            zip_path = Path(tmp) / MARIADB_LEGACY_ZIP_NAME
            urllib.request.urlretrieve(MARIADB_LEGACY_DOWNLOAD_URL, zip_path)  # noqa: S310
            if zip_path.stat().st_size < 1_000_000:
                return False, "Legacy MariaDB download was too small."
            extract_root = Path(tmp) / "extract"
            extract_root.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(zip_path, "r") as zf:
                zf.extractall(extract_root)
            folder = extract_root / f"mariadb-{MARIADB_LEGACY_CLIENT_VERSION}-winx64"
            if not (folder / "bin" / "mysqldump.exe").is_file():
                return False, "Legacy MariaDB ZIP layout unexpected."
            if target.parent.exists():
                shutil.rmtree(target.parent, ignore_errors=True)
            shutil.copytree(folder, target)
    except Exception as e:
        return False, f"Legacy MariaDB download failed: {e}"

    # Mirror for installer builds
    repo = Path(__file__).resolve().parent.parent.parent
    inst = repo / "installer" / "mariadb_client_legacy" / "extracted" / target.name
    try:
        inst.parent.mkdir(parents=True, exist_ok=True)
        if inst.exists():
            shutil.rmtree(inst)
        shutil.copytree(target, inst)
    except OSError:
        pass

    _log(f"Legacy MariaDB client installed: {target}")
    return True, f"Legacy client installed: {target}"


def find_mysql_cli_exe() -> Optional[str]:
    for d in mariadb_client_bin_dirs():
        p = d / "mysql.exe"
        if p.is_file():
            return str(p.resolve())
    return shutil.which("mysql.exe") or shutil.which("mysql")


def migration_engine_ready() -> bool:
    """True when parallel (mydumper) or standard (mysqldump/mysql) migration can run."""
    if find_mydumper_exe() and find_myloader_exe():
        return True
    return bool(find_mysqldump_exe() and find_mysql_cli_exe())


def migration_engine_label() -> str:
    if find_mydumper_exe() and find_myloader_exe():
        return "parallel dump/load"
    if migration_engine_ready():
        return "standard dump/load (mysqldump)"
    return "not installed"


def find_myloader_exe(*, override: Optional[str] = None) -> Optional[str]:
    if override and Path(override).is_file():
        return str(Path(override).resolve())
    roots = bundled_mydumper_search_roots()
    found = _find_in_roots(roots, _EXE_NAMES[1])
    if found:
        return found
    for name in _EXE_NAMES[1]:
        w = shutil.which(name)
        if w:
            return w
    return None


def mydumper_tool_status(
    *,
    mydumper_override: Optional[str] = None,
    myloader_override: Optional[str] = None,
) -> Tuple[bool, str]:
    """Return (ok, human-readable summary)."""
    md = find_mydumper_exe(override=mydumper_override)
    ml = find_myloader_exe(override=myloader_override)
    lines = []
    if md:
        lines.append(f"mydumper: {md}")
    else:
        lines.append("mydumper: not found")
    if ml:
        lines.append(f"myloader: {ml}")
    else:
        lines.append("myloader: not found")
    ok = bool(md and ml)
    return ok, "\n".join(lines)


def migration_tools_ui_status() -> Tuple[str, str, bool]:
    """
    User-facing setup state.

    Returns (status_line, detail_for_log, can_migrate).
    """
    shared = shared_migration_tools_root()
    if migration_engine_ready():
        return (
            f"Migration tools are ready ({migration_engine_label()}).",
            "",
            True,
        )
    maria_ok = any((d / "mysql.exe").is_file() for d in mariadb_client_bin_dirs())
    if maria_ok:
        return (
            "Database client is installed but migration commands are incomplete. "
            "Click Install migration tools to repair.",
            "",
            False,
        )
    return (
        "Migration tools are not installed yet. Click Install migration tools.",
        "",
        False,
    )


def install_instructions() -> str:
    line, _, _ = migration_tools_ui_status()
    return (
        f"{line}\n\n"
        "If you already used the application setup, try repair install or ask your administrator "
        "to deploy the build that includes MySQL migration."
    )


def tool_version_lines(
    *,
    mydumper_override: Optional[str] = None,
    myloader_override: Optional[str] = None,
) -> List[str]:
    """Best-effort --version lines (non-fatal if unsupported)."""
    from .subprocess_utils import run_silent

    env = prepare_mydumper_env()
    lines: List[str] = []
    for label, finder in (
        ("mydumper", lambda: find_mydumper_exe(override=mydumper_override)),
        ("myloader", lambda: find_myloader_exe(override=myloader_override)),
    ):
        exe = finder()
        if not exe:
            lines.append(f"{label}: (missing)")
            continue
        try:
            r = run_silent(
                [exe, "--version"],
                capture_output=True,
                text=True,
                timeout=30,
                env=env,
            )
            out = (r.stdout or r.stderr or "").strip().splitlines()
            lines.append(f"{label}: {out[0] if out else '(no version output)'}")
        except Exception as e:
            lines.append(f"{label}: {e}")
    return lines