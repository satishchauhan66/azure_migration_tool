# Author: Satish Chauhan
"""
AzCopy + Azure CLI helpers for large .bak uploads to blob storage.

AzCopy is preferred for multi-GB backup files (parallel blocks, resume).
Managed-identity / Azure AD uploads run ``azcopy login`` once per app session, then a
single AzCopy job per stripe folder (avoids dozens of parallel Azure CLI token calls).
"""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import sys
import time
import threading
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote

try:
    from .subprocess_utils import popen_silent, run_silent
except ImportError:
    from src.utils.subprocess_utils import popen_silent, run_silent

# ARM token scope used by Browse Azure, subscription list, and storage key retrieval.
AZ_ARM_LOGIN_SCOPE = "https://management.azure.com/.default"

_AZCOPY_WIN_CANDIDATES = (
    r"C:\Program Files\AzCopy\azcopy.exe",
    r"C:\Program Files (x86)\Microsoft SDKs\Azure\AzCopy\AzCopy.exe",
)

# Per-file block upload parallelism inside each AzCopy process (I/O routines).
DEFAULT_AZCOPY_CONCURRENCY_VALUE = 32
# Max simultaneous AzCopy processes when uploading multiple .bak stripes.
DEFAULT_MAX_PARALLEL_FILE_UPLOADS = 16
MAX_PARALLEL_FILE_UPLOADS_CAP = 64
# Many simultaneous AzCopy + AZCLI auto-login calls fail (AzureCLICredential status 1).
MAX_PARALLEL_ENTRA_FILE_UPLOADS = 4

_azcopy_entra_lock = threading.Lock()
_azcopy_entra_session_ready = False


def mark_azcopy_entra_session_ready() -> None:
    """Mark that AzCopy already has an Entra login cache for this process."""
    global _azcopy_entra_session_ready
    with _azcopy_entra_lock:
        _azcopy_entra_session_ready = True


def is_azcopy_entra_session_ready() -> bool:
    with _azcopy_entra_lock:
        return bool(_azcopy_entra_session_ready)


def clear_azcopy_entra_session() -> None:
    """Forget AzCopy Entra session so the next upload runs azcopy login again."""
    global _azcopy_entra_session_ready
    with _azcopy_entra_lock:
        _azcopy_entra_session_ready = False


_AZ_CLI_WIN_CANDIDATES = (
    r"C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin\az.cmd",
    r"C:\Program Files (x86)\Microsoft SDKs\Azure\CLI2\wbin\az.cmd",
    r"C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin\az.exe",
)


def _app_install_dirs() -> List[Path]:
    """Install dir (next to exe) and PyInstaller bundle dir."""
    dirs: List[Path] = []
    try:
        from .bcp_tools import get_app_base_dir, get_bundled_resource_dir
    except ImportError:
        try:
            from src.utils.bcp_tools import get_app_base_dir, get_bundled_resource_dir
        except ImportError:
            return dirs
    dirs.append(get_app_base_dir())
    bundled = get_bundled_resource_dir()
    if bundled not in dirs:
        dirs.append(bundled)
    return dirs


def find_azcopy_executable() -> Optional[str]:
    """Return path to azcopy.exe: bundled with app first, then PATH / system install."""
    for base in _app_install_dirs():
        bundled = base / "tools" / "azcopy" / "azcopy.exe"
        if bundled.is_file():
            return str(bundled.resolve())

    found = shutil.which("azcopy")
    if found:
        return found
    if sys.platform.startswith("win"):
        for candidate in _AZCOPY_WIN_CANDIDATES:
            if os.path.isfile(candidate):
                return candidate
        local = os.environ.get("LOCALAPPDATA", "")
        if local:
            guess = os.path.join(local, "Microsoft", "AzureStorage", "AzCopy", "azcopy.exe")
            if os.path.isfile(guess):
                return guess
    return None


def augment_path_for_azure_tools() -> None:
    """Prepend bundled AzCopy and common Azure CLI install dirs to PATH (GUI/frozen exe)."""
    if not sys.platform.startswith("win"):
        return
    extras: List[str] = []
    for base in _app_install_dirs():
        azcopy_dir = base / "tools" / "azcopy"
        if azcopy_dir.is_dir():
            extras.append(str(azcopy_dir))
    for candidate in _AZ_CLI_WIN_CANDIDATES:
        wbin = os.path.dirname(candidate)
        if wbin and os.path.isdir(wbin) and wbin not in extras:
            extras.append(wbin)
    path = os.environ.get("PATH", "")
    for entry in extras:
        if entry and entry not in path.split(os.pathsep):
            path = entry + os.pathsep + path
    os.environ["PATH"] = path


def find_az_cli_executable() -> Optional[str]:
    """Return path to ``az`` CLI (PATH, then standard Windows install locations)."""
    augment_path_for_azure_tools()
    found = shutil.which("az")
    if found and os.path.isfile(found):
        return found
    if sys.platform.startswith("win"):
        for candidate in _AZ_CLI_WIN_CANDIDATES:
            if os.path.isfile(candidate):
                return candidate
    return None


def _az_cli_command(*cli_args: str) -> List[str]:
    """Build argv for Azure CLI (handles az.cmd on Windows)."""
    az = find_az_cli_executable()
    if not az:
        raise FileNotFoundError("Azure CLI (az) is not installed.")
    if sys.platform.startswith("win") and az.lower().endswith(".cmd"):
        return ["cmd.exe", "/c", az, *cli_args]
    return [az, *cli_args]


def _run_cmd(
    args: List[str],
    *,
    env: Optional[Dict[str, str]] = None,
    timeout: int = 120,
    visible_console: bool = False,
) -> Tuple[int, str, str]:
    """Run a subprocess; optionally show a console window (for interactive az login)."""
    kwargs: Dict[str, Any] = {
        "capture_output": True,
        "text": True,
        "timeout": timeout,
        "env": env,
    }
    if visible_console and sys.platform.startswith("win"):
        kwargs.pop("capture_output", None)
        kwargs["creationflags"] = subprocess.CREATE_NEW_CONSOLE
        proc = subprocess.Popen(args, env=env)
        proc.wait(timeout=timeout)
        return proc.returncode or 0, "", ""
    result = run_silent(args, **kwargs)
    return result.returncode, (result.stdout or "").strip(), (result.stderr or "").strip()


def get_azcopy_version() -> str:
    exe = find_azcopy_executable()
    if not exe:
        return ""
    try:
        rc, out, err = _run_cmd([exe, "--version"], timeout=30)
        text = out or err
        if rc == 0 and text:
            return text.splitlines()[0].strip()
    except Exception:
        pass
    return ""


def _extract_device_code_message(stdout: str, stderr: str) -> str:
    """Pull device-login URL/code lines for a GUI message box."""
    lines: List[str] = []
    for raw in (stdout + "\n" + stderr).splitlines():
        line = raw.strip()
        if not line:
            continue
        lower = line.lower()
        if "microsoft.com/devicelogin" in lower or "to sign in, use a web browser" in lower:
            lines.append(line)
        if "code" in lower and any(ch.isdigit() for ch in line):
            lines.append(line)
    return "\n".join(lines[:6])


def _resolve_use_device_code(use_device_code: Optional[bool]) -> bool:
    """Production default is browser ``az login`` (never device code unless explicitly requested)."""
    return bool(use_device_code)


def _az_login_wam_broker_failed(text: str) -> bool:
    upper = (text or "").upper()
    return (
        "LOGON SESSION DOES NOT EXIST" in upper
        or "ACCOUNTS CONTROL" in upper
        or "528315211" in upper
        or "-2147023584" in upper
    )


def _powershell_az_login_script(tenant_id: str) -> str:
    """Script for an interactive PowerShell window (browser-based ``az login``)."""
    login_cmd = f"az login --scope {AZ_ARM_LOGIN_SCOPE}"
    if tenant_id:
        login_cmd = f"az login --tenant {shlex.quote(tenant_id)} --scope {AZ_ARM_LOGIN_SCOPE}"
    return (
        "Write-Host 'Azure CLI sign-in (browser). Complete MFA if prompted, then return to the app.' "
        "-ForegroundColor Cyan; "
        f"{login_cmd}; "
        "if ($LASTEXITCODE -eq 0) { "
        "Write-Host 'Login OK — you can close this window and click Load subscriptions in the app.' "
        "-ForegroundColor Green "
        "} else { "
        "Write-Host 'Login failed — fix errors above or run az logout / az login manually.' "
        "-ForegroundColor Red "
        "}"
    )


def _wait_for_az_cli_login(
    log: Callable[[str], None],
    *,
    timeout_sec: int = 600,
) -> bool:
    """Poll ``az account show`` until signed in or timeout."""
    deadline = time.monotonic() + timeout_sec
    next_hint = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        if azure_cli_logged_in():
            acct = get_azure_cli_account()
            log(f"[OK] Signed in as {acct.get('user') or 'user'}")
            return True
        if time.monotonic() >= next_hint:
            log("Waiting for Azure CLI sign-in in the PowerShell window…")
            next_hint = time.monotonic() + 15.0
        time.sleep(1.0)
    log(f"Timed out after {timeout_sec}s waiting for az login.")
    return False


def _run_interactive_az_login_browser(
    log: Callable[[str], None],
    *,
    tenant_id: str = "",
) -> bool:
    """
    Open browser-based ``az login`` in the user's PowerShell console and poll for completion.

    Avoids ``cmd.exe /c az.cmd`` (WAM / accounts control failures from GUI subprocesses).
    """
    scope_flag = f"--scope {AZ_ARM_LOGIN_SCOPE}"
    if tenant_id:
        log(f"az login --tenant <id> {scope_flag}")
    else:
        log(f"az login {scope_flag}")
    if sys.platform.startswith("win"):
        log("Opening PowerShell — complete sign-in in the browser, then return to this app.")
        script = _powershell_az_login_script(tenant_id)
        subprocess.Popen(
            ["powershell.exe", "-NoExit", "-Command", script],
            creationflags=subprocess.CREATE_NEW_CONSOLE,
        )
        return _wait_for_az_cli_login(log)
    login_cli: List[str] = ["login", "--scope", AZ_ARM_LOGIN_SCOPE]
    if tenant_id:
        login_cli = ["login", "--tenant", tenant_id, "--scope", AZ_ARM_LOGIN_SCOPE]
    proc = subprocess.Popen(_az_cli_command(*login_cli))
    try:
        proc.wait(timeout=600)
    except subprocess.TimeoutExpired:
        proc.kill()
        return False
    return azure_cli_logged_in()


def _run_az_login_device_code_streaming(
    args: List[str],
    log: Callable[[str], None],
    *,
    on_device_code: Optional[Callable[[str], None]] = None,
    timeout: int = 600,
) -> Tuple[int, str]:
    """
    Run ``az login --use-device-code`` with hidden console; stream lines to ``log`` and
    show the code via ``on_device_code`` as soon as Azure prints it.
    """
    collected: List[str] = []
    device_hint_sent = False
    proc = popen_silent(
        args,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    assert proc.stdout is not None
    try:
        while True:
            line = proc.stdout.readline()
            if not line:
                if proc.poll() is not None:
                    break
                continue
            line = line.rstrip("\r\n")
            if line:
                collected.append(line)
                log(line)
            if on_device_code and not device_hint_sent:
                hint = _extract_device_code_message("\n".join(collected), "")
                if hint and (
                    "devicelogin" in hint.lower()
                    or any(ch.isdigit() for ch in hint)
                ):
                    on_device_code(hint)
                    device_hint_sent = True
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        log(f"az login timed out after {timeout}s.")
        return 1, "\n".join(collected)
    rc = int(proc.returncode or 0)
    return rc, "\n".join(collected)


def azure_cli_logged_in() -> bool:
    """True when ``az account show`` reports a signed-in user."""
    return bool(get_azure_cli_account().get("logged_in"))


def get_azure_cli_account() -> Dict[str, Any]:
    """
    Return Azure CLI status: installed, logged_in, user, subscription, tenant.

    Does not prompt; uses existing ``az login`` session only.
    """
    az = find_az_cli_executable()
    out: Dict[str, Any] = {
        "installed": bool(az),
        "path": az or "",
        "logged_in": False,
        "user": "",
        "subscription": "",
        "tenant": "",
        "message": "",
    }
    if not az:
        out["message"] = "Azure CLI (az) is not installed or not on PATH."
        return out
    try:
        rc, stdout, stderr = _run_cmd(
            _az_cli_command("account", "show", "--output", "json"),
            timeout=45,
        )
        if rc != 0:
            out["message"] = (
                stderr or stdout or "Not signed in. Run 'Sign in to Azure' in the app."
            )
            return out
        import json

        data = json.loads(stdout or "{}")
        out["logged_in"] = True
        user = data.get("user") or {}
        upn = str(user.get("userPrincipalName") or "").strip()
        display = str(user.get("name") or "").strip()
        # Prefer UPN — Azure MySQL Entra needs email; ``name`` is often a short Windows id.
        if "@" in upn:
            out["user"] = upn
        elif "@" in display:
            out["user"] = display
        else:
            out["user"] = upn or display
        out["subscription"] = str(data.get("name") or data.get("id") or "")
        out["tenant"] = str(data.get("tenantId") or "")
        out["message"] = f"Signed in as {out['user']}" if out["user"] else "Signed in."
        return out
    except Exception as exc:
        out["message"] = str(exc)
        return out


def format_azure_tools_status() -> str:
    """One-line human-readable status for the GUI."""
    azcopy_ver = get_azcopy_version()
    azcopy_ok = bool(find_azcopy_executable())
    cli = get_azure_cli_account()
    parts: List[str] = []
    if azcopy_ok:
        parts.append(f"AzCopy: {azcopy_ver or 'installed'}")
    else:
        parts.append("AzCopy: not installed")
    if not cli.get("installed"):
        parts.append("Azure CLI: not installed")
    elif cli.get("logged_in"):
        user = cli.get("user") or "signed in"
        parts.append(f"Azure CLI: {user}")
    else:
        parts.append("Azure CLI: not signed in")
    return " | ".join(parts)


def install_instructions() -> str:
    bundled = find_azcopy_executable()
    az = find_az_cli_executable()
    if bundled:
        azcopy_line = f"AzCopy is available with this app:\n  {bundled}\n"
    else:
        azcopy_line = (
            "AzCopy was not found next to this app.\n"
            "Re-run the Azure Migration Tool Setup installer, or:\n"
            "  winget install Microsoft.Azure.AzCopy\n"
        )
    if az:
        cli_line = f"Azure CLI is installed:\n  {az}\nClick 'Sign in to Azure' (browser / az login).\n"
    else:
        cli_line = (
            "Azure CLI (az) is required for Azure AD blob uploads.\n"
            "Re-run Setup (All users) so it installs Azure CLI, or:\n"
            "  winget install Microsoft.AzureCLI\n"
            "Then restart this app and click 'Sign in to Azure'.\n"
        )
    return (
        azcopy_line
        + "\n"
        + cli_line
        + "\nOr use Step 3 connection-string / account-key mode (no Azure sign-in needed)."
    )


def run_az_logout(log: Optional[Callable[[str], None]] = None) -> bool:
    """Run ``az logout`` and clear local AzCopy Entra session state."""
    _log = log or (lambda _m: None)
    clear_azcopy_entra_session()
    az = find_az_cli_executable()
    if not az:
        _log("Azure CLI (az) is not installed.")
        return False
    before = get_azure_cli_account()
    if not before.get("logged_in"):
        _log("Azure CLI: already signed out.")
        return True
    try:
        rc, stdout, stderr = _run_cmd(_az_cli_command("logout"), timeout=120)
        for line in (stdout + "\n" + stderr).splitlines():
            line = line.strip()
            if line:
                _log(line)
        if rc != 0:
            _log(f"az logout failed (exit {rc}).")
            return False
    except Exception as exc:
        _log(f"az logout error: {exc}")
        return False
    after = get_azure_cli_account()
    if after.get("logged_in"):
        _log("Azure CLI still reports a signed-in account after logout.")
        return False
    _log("[OK] Signed out of Azure CLI.")
    return True


def run_az_login(
    log: Optional[Callable[[str], None]] = None,
    *,
    use_device_code: Optional[bool] = None,
    on_device_code: Optional[Callable[[str], None]] = None,
    force: bool = False,
    tenant: str = "",
) -> bool:
    """
    Run ``az login``. Returns True when an account is available afterward.

    Default is browser sign-in via an interactive PowerShell window on Windows.
    Set ``use_device_code=True`` only when device code is explicitly required.
    With ``force=True``, always opens sign-in even if a session already exists.
    """
    _log = log or (lambda _m: None)
    az = find_az_cli_executable()
    if not az:
        _log("Azure CLI (az) is not installed.")
        _log(install_instructions())
        return False

    before = get_azure_cli_account()
    tenant_id = (tenant or before.get("tenant") or "").strip()
    if before.get("logged_in") and not force:
        _log(f"Already signed in: {before.get('user')}")
        return True

    device_code = _resolve_use_device_code(use_device_code)
    login_args: List[str] = ["login"]
    if tenant_id:
        login_args.extend(["--tenant", tenant_id])
    login_args.extend(["--scope", AZ_ARM_LOGIN_SCOPE])
    if device_code:
        login_args.append("--use-device-code")

    try:
        if device_code:
            scope_flag = f"--scope {AZ_ARM_LOGIN_SCOPE}"
            _log(f"az login {scope_flag} --use-device-code")
            rc, combined = _run_az_login_device_code_streaming(
                _az_cli_command(*login_args),
                _log,
                on_device_code=on_device_code,
                timeout=600,
            )
            if rc != 0:
                _log(f"az login failed (exit {rc}).")
                if _az_login_wam_broker_failed(combined):
                    _log("Broker login is unavailable in this session.")
                return False
        elif not _run_interactive_az_login_browser(_log, tenant_id=tenant_id):
            return False
    except Exception as exc:
        _log(f"az login error: {exc}")
        return False

    if azure_cli_logged_in():
        return True
    _log(
        "Sign-in did not complete. In PowerShell run: az logout "
        f"then az login --scope {AZ_ARM_LOGIN_SCOPE}"
    )
    return False


def run_az_logout_and_login(
    log: Optional[Callable[[str], None]] = None,
    *,
    use_device_code: Optional[bool] = None,
    on_device_code: Optional[Callable[[str], None]] = None,
    tenant: str = "",
) -> bool:
    """
    Run ``az logout`` then ``az login --scope <AZ_ARM_LOGIN_SCOPE>`` (interactive).

    Use for Browse Azure and blob upload sign-in so ARM tokens match subscription listing.
    """
    _log = log or (lambda _m: None)
    _log("az logout")
    if not run_az_logout(_log):
        _log("(warn) az logout did not complete — continuing with az login anyway.")
    tenant_id = (tenant or get_azure_cli_account().get("tenant") or "").strip()
    scope_flag = f"--scope {AZ_ARM_LOGIN_SCOPE}"
    if tenant_id:
        _log(f"az login --tenant <id> {scope_flag}")
    else:
        _log(f"az login {scope_flag}")
    return run_az_login(
        _log,
        use_device_code=use_device_code,
        on_device_code=on_device_code,
        force=True,
        tenant=tenant_id,
    )


def run_az_relogin(
    log: Optional[Callable[[str], None]] = None,
    *,
    use_device_code: Optional[bool] = None,
    on_device_code: Optional[Callable[[str], None]] = None,
) -> bool:
    """Sign out of Azure CLI, then scoped ``az login`` (for MFA / token refresh)."""
    tenant = (get_azure_cli_account().get("tenant") or "").strip()
    return run_az_logout_and_login(
        log,
        use_device_code=use_device_code,
        on_device_code=on_device_code,
        tenant=tenant,
    )


def build_blob_destination_url(
    *,
    account_url: str,
    container: str,
    blob_path: str,
) -> str:
    """Build https://account.blob.../container/path for AzCopy."""
    raw = (account_url or "").strip().rstrip("/")
    if not raw:
        raise ValueError("Storage account URL is required.")
    # Normalize when caller passed account/container in the URL (reuse bak_to_blob when available).
    if raw.count("/") > 3:
        try:
            try:
                from ..backup.bak_to_blob import _parse_storage_account_url
            except ImportError:
                from src.backup.bak_to_blob import _parse_storage_account_url
            raw, _ = _parse_storage_account_url(raw, container or "")
        except Exception:
            parts = raw.split("/")
            raw = "/".join(parts[:3])
    cont = (container or "").strip().strip("/")
    path = (blob_path or "").strip().lstrip("/")
    if not cont:
        raise ValueError("Container name is required for AzCopy upload.")
    encoded_path = "/".join(quote(part, safe="") for part in path.split("/") if part)
    if encoded_path:
        return f"{raw}/{cont}/{encoded_path}"
    return f"{raw}/{cont}"


def _parse_storage_parts(connection_string: str) -> Tuple[str, str, str]:
    try:
        from ..backup.bak_to_blob import _parse_storage_connection_string
    except ImportError:
        from src.backup.bak_to_blob import _parse_storage_connection_string

    parts = _parse_storage_connection_string(connection_string)
    account = parts.get("accountname", "")
    key = parts.get("accountkey", "")
    suffix = parts.get("endpointsuffix", "core.windows.net")
    return account, key, suffix


def resolve_parallel_upload_workers(file_count: int, requested: Optional[int] = None) -> int:
    """
    How many .bak files to upload at once with separate AzCopy jobs.

    ``requested`` None or <= 0 means all stripe files in parallel (up to MAX_PARALLEL_FILE_UPLOADS_CAP).
    """
    n = max(1, int(file_count or 1))
    if requested is None or requested <= 0:
        return min(n, MAX_PARALLEL_FILE_UPLOADS_CAP)
    return max(1, min(int(requested), n, MAX_PARALLEL_FILE_UPLOADS_CAP))


def azcopy_concurrency_for_parallel_jobs(parallel_file_jobs: int) -> int:
    """Tune per-file AzCopy concurrency when multiple uploads run in parallel."""
    jobs = max(1, int(parallel_file_jobs or 1))
    base = DEFAULT_AZCOPY_CONCURRENCY_VALUE
    per_job = max(4, min(base, base // jobs))
    return per_job


def apply_azcopy_performance_env(
    env: Dict[str, str],
    *,
    parallel_file_jobs: int = 1,
    concurrency_value: Optional[int] = None,
) -> Dict[str, str]:
    """Set AzCopy env vars for high-throughput upload (respect existing env overrides)."""
    out = dict(env)
    if "AZCOPY_CONCURRENCY_VALUE" not in out:
        cv = concurrency_value
        if cv is None:
            cv = azcopy_concurrency_for_parallel_jobs(parallel_file_jobs)
        out["AZCOPY_CONCURRENCY_VALUE"] = str(max(1, int(cv)))
    if parallel_file_jobs > 1 and "AZCOPY_CONCURRENT_FILES" not in out:
        out["AZCOPY_CONCURRENT_FILES"] = str(
            min(MAX_PARALLEL_FILE_UPLOADS_CAP, parallel_file_jobs)
        )
    return out


def apply_azcopy_entra_auth_env(
    env: Dict[str, str],
    *,
    tenant_id: str = "",
    use_azcopy_login_cache: bool = False,
) -> Dict[str, str]:
    """
    Configure AzCopy for Microsoft Entra ID.

    After ``azcopy login``, leave env unchanged so AzCopy uses its cached token.
    Otherwise set ``AZCOPY_AUTO_LOGIN_TYPE=AZCLI`` (one AzCopy process at a time is safest).
    """
    out = dict(env)
    if use_azcopy_login_cache:
        return out
    if "AZCOPY_AUTO_LOGIN_TYPE" not in out:
        out["AZCOPY_AUTO_LOGIN_TYPE"] = "AZCLI"
    tid = (tenant_id or "").strip()
    if tid and "AZCOPY_TENANT_ID" not in out:
        out["AZCOPY_TENANT_ID"] = tid
    return out


def run_azcopy_login(
    log: Callable[[str], None],
    *,
    tenant_id: str = "",
) -> bool:
    """Run ``azcopy login`` using the existing ``az login`` session (non-interactive)."""
    azcopy = find_azcopy_executable()
    if not azcopy:
        log("AzCopy executable not found.")
        return False
    env = dict(os.environ)
    env["AZCOPY_AUTO_LOGIN_TYPE"] = "AZCLI"
    tid = (tenant_id or "").strip()
    if tid:
        env["AZCOPY_TENANT_ID"] = tid
    cmd = [azcopy, "login", "--login-type", "AZCLI"]
    if tid:
        cmd.extend(["--tenant-id", tid])
    log("AzCopy: establishing Entra ID session (azcopy login, uses your az login)...")
    try:
        rc, stdout, stderr = _run_cmd(cmd, timeout=180, env=env)
        for line in (stdout + "\n" + stderr).splitlines():
            line = line.strip()
            if line:
                log(line)
        if rc != 0:
            log(f"azcopy login failed (exit {rc}).")
            return False
        return True
    except Exception as exc:
        log(f"azcopy login error: {exc}")
        return False


def prepare_azcopy_entra_auth(
    log: Callable[[str], None],
    *,
    auto_login: bool = True,
) -> Optional[str]:
    """
    One-time Entra ID setup for AzCopy uploads on this process.

    Requires Azure CLI (``az login``) then ``azcopy login --login-type AZCLI``.
    Returns an error message, or None when ready.
    """
    global _azcopy_entra_session_ready
    with _azcopy_entra_lock:
        if _azcopy_entra_session_ready:
            return None
        if not find_azcopy_executable():
            return "AzCopy is not installed.\n\n" + install_instructions()
        cli_err = ensure_azure_cli_login_for_azcopy(log, auto_login=auto_login)
        if cli_err:
            return cli_err
        cli = get_azure_cli_account()
        if not run_azcopy_login(log, tenant_id=str(cli.get("tenant") or "")):
            return (
                "AzCopy could not sign in with your Azure CLI session.\n\n"
                "In a terminal run: az login\n"
                "Then: azcopy login --login-type AZCLI\n"
                "Or use Blob connection string (account key) mode for uploads."
            )
        _azcopy_entra_session_ready = True
        user = cli.get("user") or "signed in"
        log(f"AzCopy Entra ID session ready ({user})")
        return None


def cap_parallel_workers_for_entra(blob_auth_mode: str, workers: int) -> int:
    mode = (blob_auth_mode or "").strip().lower()
    if mode != "managed_identity":
        return workers
    return max(1, min(workers, MAX_PARALLEL_ENTRA_FILE_UPLOADS))


def _stream_process_output(
    proc,
    log: Callable[[str], None],
    on_line: Optional[Callable[[str], None]] = None,
) -> int:
    assert proc.stdout is not None
    for line in proc.stdout:
        text = line.rstrip()
        if text:
            log(text)
            if on_line:
                on_line(text)
    proc.wait()
    return int(proc.returncode or 0)


def upload_file_with_azcopy(
    local_file: Path,
    *,
    blob_auth_mode: str,
    blob_connection_string: str,
    blob_account_url: str,
    container: str,
    blob_path: str,
    log: Callable[[str], None],
    parallel_file_jobs: int = 1,
    concurrency_value: Optional[int] = None,
    on_azcopy_line: Optional[Callable[[str], None]] = None,
) -> str:
    """
    Upload a local file with AzCopy. Returns the blob URL on success.

    Raises RuntimeError / ValueError with user-facing messages on failure.
    """
    azcopy = find_azcopy_executable()
    if not azcopy:
        raise RuntimeError(
            "AzCopy is not installed on this host.\n\n" + install_instructions()
        )

    mode = (blob_auth_mode or "connection_string").strip().lower()
    env = apply_azcopy_performance_env(
        dict(os.environ),
        parallel_file_jobs=parallel_file_jobs,
        concurrency_value=concurrency_value,
    )
    resolved_account_url = (blob_account_url or "").strip()

    if mode == "managed_identity":
        prep_err = prepare_azcopy_entra_auth(log, auto_login=True)
        if prep_err:
            raise RuntimeError(prep_err)
        cli = get_azure_cli_account()
        if not resolved_account_url:
            raise ValueError("Storage account URL is required for Managed Identity / AzCopy login mode.")
        env = apply_azcopy_entra_auth_env(
            env,
            tenant_id=str(cli.get("tenant") or ""),
            use_azcopy_login_cache=_azcopy_entra_session_ready,
        )
        log(
            f"  AzCopy auth: Microsoft Entra ID ({cli.get('user') or 'signed in'})"
        )
    else:
        if not blob_connection_string or not blob_connection_string.strip():
            raise ValueError("Blob connection string is required for key-based AzCopy upload.")
        account, key, suffix = _parse_storage_parts(blob_connection_string)
        env["AZCOPY_ACCOUNT_NAME"] = account
        env["AZCOPY_ACCOUNT_KEY"] = key
        log("  AzCopy auth: storage account key (AZCOPY_ACCOUNT_NAME / KEY)")
        if not resolved_account_url:
            resolved_account_url = f"https://{account}.blob.{suffix}"

    dest_url = build_blob_destination_url(
        account_url=resolved_account_url,
        container=container,
        blob_path=blob_path,
    )
    cmd = [
        azcopy,
        "copy",
        str(local_file),
        dest_url,
        "--overwrite=true",
        "--check-length=true",
        "--log-level=INFO",
    ]

    log(
        f"  AzCopy: {local_file.name} -> {dest_url} "
        f"(concurrency={env.get('AZCOPY_CONCURRENCY_VALUE', '?')})"
    )
    proc = popen_silent(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        bufsize=1,
    )
    rc = _stream_process_output(proc, log, on_line=on_azcopy_line)
    if rc != 0:
        raise RuntimeError(f"AzCopy failed (exit code {rc}). See log above.")
    return dest_url


def upload_directory_with_azcopy(
    local_dir: Path,
    *,
    blob_auth_mode: str,
    blob_connection_string: str,
    blob_account_url: str,
    container: str,
    blob_dest_prefix: str,
    log: Callable[[str], None],
    parallel_file_jobs: int = 1,
    concurrency_value: Optional[int] = None,
    on_azcopy_line: Optional[Callable[[str], None]] = None,
) -> str:
    """
    Upload all files under ``local_dir`` to ``container/blob_dest_prefix/`` in one AzCopy job.

    Uses ``--recursive`` and ``--as-subdir=false`` so stripe files land directly under the prefix.
    Returns the destination folder URL (no trailing file name).
    """
    azcopy = find_azcopy_executable()
    if not azcopy:
        raise RuntimeError(
            "AzCopy is not installed on this host.\n\n" + install_instructions()
        )
    if not local_dir.is_dir():
        raise ValueError(f"Not a directory: {local_dir}")

    mode = (blob_auth_mode or "connection_string").strip().lower()
    env = apply_azcopy_performance_env(
        dict(os.environ),
        parallel_file_jobs=parallel_file_jobs,
        concurrency_value=concurrency_value,
    )
    resolved_account_url = (blob_account_url or "").strip()

    if mode == "managed_identity":
        prep_err = prepare_azcopy_entra_auth(log, auto_login=True)
        if prep_err:
            raise RuntimeError(prep_err)
        cli = get_azure_cli_account()
        if not resolved_account_url:
            raise ValueError("Storage account URL is required for Managed Identity / AzCopy login mode.")
        env = apply_azcopy_entra_auth_env(
            env,
            tenant_id=str(cli.get("tenant") or ""),
            use_azcopy_login_cache=_azcopy_entra_session_ready,
        )
        log(
            f"  AzCopy auth: Microsoft Entra ID ({cli.get('user') or 'signed in'})"
        )
    else:
        if not blob_connection_string or not blob_connection_string.strip():
            raise ValueError("Blob connection string is required for key-based AzCopy upload.")
        account, key, suffix = _parse_storage_parts(blob_connection_string)
        env["AZCOPY_ACCOUNT_NAME"] = account
        env["AZCOPY_ACCOUNT_KEY"] = key
        log("  AzCopy auth: storage account key (AZCOPY_ACCOUNT_NAME / KEY)")
        if not resolved_account_url:
            resolved_account_url = f"https://{account}.blob.{suffix}"

    prefix = (blob_dest_prefix or "").strip().strip("/")
    dest_url = build_blob_destination_url(
        account_url=resolved_account_url,
        container=container,
        blob_path=prefix,
    )
    if not dest_url.endswith("/"):
        dest_url += "/"

    cmd = [
        azcopy,
        "copy",
        str(local_dir),
        dest_url,
        "--recursive=true",
        "--as-subdir=false",
        "--overwrite=true",
        "--check-length=true",
        "--log-level=INFO",
    ]
    log(
        f"  AzCopy folder: {local_dir} -> {dest_url} "
        f"(concurrency={env.get('AZCOPY_CONCURRENCY_VALUE', '?')})"
    )
    proc = popen_silent(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        bufsize=1,
    )
    rc = _stream_process_output(proc, log, on_line=on_azcopy_line)
    if rc != 0:
        raise RuntimeError(f"AzCopy failed (exit code {rc}). See log above.")
    return dest_url.rstrip("/")


def run_azcopy_smoke_check(log: Callable[[str], None]) -> Optional[str]:
    """
    Verify AzCopy runs (``azcopy --version``). Returns error message or None.
    """
    azcopy = find_azcopy_executable()
    if not azcopy:
        return "AzCopy executable not found."
    ver = get_azcopy_version()
    if not ver:
        return "AzCopy did not return a version string."
    log(f"AzCopy smoke check OK: {ver.splitlines()[0] if ver else ver}")
    return None


def ensure_azure_cli_login_for_azcopy(
    log: Optional[Callable[[str], None]] = None,
    *,
    auto_login: bool = False,
) -> Optional[str]:
    """
    For AzCopy Entra ID uploads (``AZCOPY_AUTO_LOGIN_TYPE=AZCLI``). Returns error message,
    or None when CLI is signed in.
    """
    _log = log or (lambda _m: None)
    cli = get_azure_cli_account()
    if not cli.get("installed"):
        return "Azure CLI is not installed.\n\n" + install_instructions()
    if cli.get("logged_in"):
        _log(f"Azure CLI session OK ({cli.get('user')})")
        return None
    if auto_login:
        _log("Azure CLI not signed in — starting az login (browser) for AzCopy...")
        if run_az_login(_log, use_device_code=False):
            return None
        return (
            "Azure CLI sign-in failed. Click 'Sign in to Azure' in Step 3, "
            "or run: az login"
        )
    return (
        "Azure CLI is not signed in. AzCopy uploads in Managed Identity / Azure AD mode "
        "require az login on this host. Click 'Sign in to Azure' in Step 3."
    )


def ensure_azcopy_ready_for_upload(
    blob_auth_mode: str,
    log: Optional[Callable[[str], None]] = None,
    *,
    auto_login: bool = False,
) -> Optional[str]:
    """
    Pre-flight for AzCopy uploads. Returns an error message string, or None if ready.
    """
    _log = log or (lambda _m: None)
    if not find_azcopy_executable():
        msg = "AzCopy is not installed.\n\n" + install_instructions()
        _log(msg)
        return msg
    mode = (blob_auth_mode or "").strip().lower()
    smoke = run_azcopy_smoke_check(_log)
    if smoke:
        _log(smoke)
        return smoke
    if mode == "managed_identity":
        login_err = ensure_azure_cli_login_for_azcopy(_log, auto_login=auto_login)
        if login_err:
            _log(login_err)
            return login_err
        prep = prepare_azcopy_entra_auth(_log, auto_login=auto_login)
        if prep:
            _log(prep)
            return prep
        cli = get_azure_cli_account()
        _log(f"AzCopy ready (Azure AD: {cli.get('user')})")
    else:
        _log("AzCopy ready (storage account key mode)")
    return None
