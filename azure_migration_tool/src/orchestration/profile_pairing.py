# Author: Satish Chauhan

"""Blob storage ↔ MI pairing for restores (fixes profile label vs real target mismatches)."""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

# Org-known good pairs (storage account host → MI FQDN)
_BUILTIN_PAIRINGS: Dict[str, str] = {
    "pgsdbbackupeus2q.blob.core.windows.net": (
        "route66-qa-eus2-sqlmi-02.28065f71d854.database.windows.net"
    ),
    "pgsdbbackupeus2u.blob.core.windows.net": (
        "route66-uat-eus2-sqlmi-03.57f0abd6c147.database.windows.net"
    ),
    "pgsdbbackupeus2d.blob.core.windows.net": (
        "route66-dev-eus2-sqlmi-02.a96bd999faac.database.windows.net"
    ),
}


def _storage_host_from_job(job: Dict[str, Any]) -> str:
    blob = job.get("blob") or {}
    url = (blob.get("storage_account_url") or "").strip()
    if not url and blob.get("use_saved_settings"):
        try:
            from gui.utils.blob_settings import load_blob_settings
        except ImportError:
            from azure_migration_tool.gui.utils.blob_settings import load_blob_settings
        saved = load_blob_settings()
        url = (saved.get("storage_account_url") or saved.get("account_url") or "").strip()
    if not url:
        return ""
    parsed = urlparse(url if "://" in url else f"https://{url}")
    host = (parsed.netloc or parsed.path.split("/")[0] or "").strip().lower()
    if host and "." not in host:
        host = f"{host}.blob.core.windows.net"
    return host


def load_blob_mi_pairings() -> Dict[str, str]:
    try:
        from gui.utils.org_settings import load_org_settings
    except ImportError:
        from azure_migration_tool.gui.utils.org_settings import load_org_settings
    org = load_org_settings()
    custom = org.get("blob_mi_pairings") or {}
    out = dict(_BUILTIN_PAIRINGS)
    if isinstance(custom, dict):
        for k, v in custom.items():
            key = str(k).strip().lower()
            val = str(v).strip()
            if key and val:
                if "." not in key:
                    key = f"{key}.blob.core.windows.net"
                out[key] = val
    learned = _pairings_from_successful_runs()
    for k, v in learned.items():
        out.setdefault(k, v)
    return out


def _pairings_from_successful_runs() -> Dict[str, str]:
    out: Dict[str, str] = {}
    try:
        from gui.utils.run_history import load_run_history
    except ImportError:
        from azure_migration_tool.gui.utils.run_history import load_run_history
    for row in load_run_history(80):
        if (row.get("status") or "").lower() != "success":
            continue
        dest = (row.get("dest_server") or "").strip().lower()
        if not dest:
            continue
        for line in row.get("log_lines") or []:
            text = str(line)
            m = re.search(
                r"https://([a-z0-9]+\.blob\.core\.windows\.net)/",
                text,
                re.IGNORECASE,
            )
            if m:
                host = m.group(1).lower()
                if host not in out:
                    out[host] = dest if dest.endswith(".database.windows.net") else row.get("dest_server", "")
                break
    return out


def apply_blob_mi_pairing(job: Dict[str, Any]) -> Tuple[Dict[str, Any], List[str]]:
    """
    If blob storage has a known paired MI, set restore_target.server when missing or mismatched.
    """
    notes: List[str] = []
    host = _storage_host_from_job(job)
    if not host:
        return job, notes
    pairings = load_blob_mi_pairings()
    expected_mi = (pairings.get(host) or "").strip()
    if not expected_mi:
        return job, notes
    tgt = job.setdefault("restore_target", {})
    if not isinstance(tgt, dict):
        tgt = {}
        job["restore_target"] = tgt
    current = (tgt.get("server") or "").strip()
    if not current:
        tgt["server"] = expected_mi
        notes.append(f"restore_target.server set from blob pairing ({host}).")
        return job, notes
    if current.lower() != expected_mi.lower():
        tgt["server"] = expected_mi
        notes.append(
            f"restore_target.server aligned to blob pairing: {current} → {expected_mi}"
        )
    return job, notes


def check_environment_profiles() -> Dict[str, Any]:
    """Report profile issues agents should fix in the GUI wizard."""
    try:
        from gui.utils.environment_profiles import load_environment_profiles
    except ImportError:
        from azure_migration_tool.gui.utils.environment_profiles import load_environment_profiles

    data = load_environment_profiles()
    profiles = data.get("profiles") or {}
    pairings = load_blob_mi_pairings()
    issues: List[str] = []
    warnings: List[str] = []
    rows: List[Dict[str, Any]] = []

    for env, prof in sorted(profiles.items()):
        if not isinstance(prof, dict):
            continue
        mi = (prof.get("mi_server") or "").strip()
        url = (prof.get("storage_account_url") or "").strip()
        host = _storage_host_from_job({"blob": {"storage_account_url": url}})
        expected = (pairings.get(host) or "").strip() if host else ""
        row = {
            "environment": env,
            "mi_server": mi,
            "storage_account_url": url,
            "restore_user_set": bool((prof.get("restore_user") or "").strip()),
            "paired_mi_expected": expected,
            "mi_matches_pairing": (not expected or mi.lower() == expected.lower()),
        }
        rows.append(row)
        if not mi:
            warnings.append(f"{env}: mi_server is empty.")
        if not url:
            warnings.append(f"{env}: storage_account_url is empty.")
        if expected and mi and mi.lower() != expected.lower():
            issues.append(
                f"{env}: MI '{mi}' does not match blob pairing for {host} "
                f"(expected '{expected}'). Fix wizard step 4 or set "
                f"organization_settings.json → blob_mi_pairings."
            )
        if not (prof.get("restore_user") or "").strip():
            warnings.append(
                f"{env}: restore_user empty (MCP uses az login user when available)."
            )

    return {
        "profiles": rows,
        "issues": issues,
        "warnings": warnings,
        "ok": not issues,
        "blob_mi_pairings_in_use": pairings,
        "fix_hint": "Tools → Organization setup → Environment profiles, or edit "
        "%APPDATA%\\AzureMigrationTool\\organization_settings.json "
        '("blob_mi_pairings": {"pgsdbbackupeus2q.blob.core.windows.net": "your-mi…"}).',
    }