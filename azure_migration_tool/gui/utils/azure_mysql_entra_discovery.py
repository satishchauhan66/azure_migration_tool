# Author: Satish Chauhan

"""Discover Microsoft Entra login names configured on Azure Database for MySQL."""

from __future__ import annotations

import json
import logging
import re
from typing import List, Optional

logger = logging.getLogger(__name__)


def azure_mysql_server_name_from_host(host: str) -> Optional[str]:
    h = (host or "").strip().split(",")[0].strip().lower()
    suffix = ".mysql.database.azure.com"
    if not h.endswith(suffix):
        return None
    name = h[: -len(suffix)].strip()
    return name if re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", name) else None


def list_entra_admin_logins_with_mfa(host: str, email: str) -> List[str]:
    """Look up this server across visible subscriptions, without requiring Azure CLI."""
    server = azure_mysql_server_name_from_host(host)
    if not server or "@" not in email:
        return []
    try:
        import requests
        try:
            from azure_token_cache import get_mysql_mfa_token
        except ImportError:
            from azure_migration_tool.azure_token_cache import get_mysql_mfa_token

        arm = "https://management.azure.com"
        token = get_mysql_mfa_token(f"{arm}/.default", email)
        if not token:
            return []
        headers = {"Authorization": f"Bearer {token}"}
        result = requests.post(
            f"{arm}/providers/Microsoft.ResourceGraph/resources?api-version=2022-10-01",
            headers=headers,
            json={
                "query": "Resources | where type =~ 'Microsoft.DBforMySQL/flexibleServers' "
                         f"and name =~ '{server}' | project id",
                "options": {"resultFormat": "objectArray"},
            },
            timeout=12,
        )
        result.raise_for_status()
        rows = result.json().get("data", [])
        if len(rows) != 1:
            return []
        resource_id = rows[0]["id"]
        result = requests.get(
            f"{arm}{resource_id}/administrators?api-version=2024-12-30",
            headers=headers, timeout=12,
        )
        result.raise_for_status()
        return [row["properties"]["login"].strip() for row in result.json().get("value", [])
                if row.get("properties", {}).get("login")]
    except Exception as exc:
        logger.debug("Optional MySQL administrator lookup unavailable: %s", exc)
        return []


def list_entra_admin_logins_from_azure(host: str) -> List[str]:
    """
    Read Entra administrator ``login`` values from Azure (ARM via Azure CLI).
    Usually 0 or 1 entry (user UPN or group display name).
    """
    server = azure_mysql_server_name_from_host(host)
    if not server:
        return []
    try:
        try:
            from src.utils.azcopy_utils import (
                _az_cli_command,
                _run_cmd,
                find_az_cli_executable,
            )
        except ImportError:
            from azure_migration_tool.src.utils.azcopy_utils import (
                _az_cli_command,
                _run_cmd,
                find_az_cli_executable,
            )
    except ImportError:
        return []

    if not find_az_cli_executable():
        return []

    try:
        rc, stdout, _stderr = _run_cmd(
            _az_cli_command(
                "resource",
                "list",
                "--name",
                server,
                "--resource-type",
                "Microsoft.DBforMySQL/flexibleServers",
                "--query",
                "[0].{rg:resourceGroup,name:name}",
                "-o",
                "json",
            ),
            timeout=15,
        )
        if rc != 0 or not stdout:
            return []
        meta = json.loads(stdout)
        if isinstance(meta, list):
            meta = meta[0] if meta else {}
        rg = (meta.get("rg") or meta.get("resourceGroup") or "").strip()
        srv = (meta.get("name") or server).strip()
        if not rg:
            return []

        rc2, stdout2, _err2 = _run_cmd(
            _az_cli_command(
                "mysql",
                "flexible-server",
                "ad-admin",
                "list",
                "-g",
                rg,
                "-s",
                srv,
                "-o",
                "json",
            ),
            timeout=15,
        )
        if rc2 != 0 or not stdout2:
            return []
        rows = json.loads(stdout2)
        if not isinstance(rows, list):
            rows = [rows] if rows else []
        out: List[str] = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            login = (row.get("login") or "").strip()
            if not login:
                props = row.get("properties") or {}
                login = (props.get("login") or "").strip()
            if login:
                out.append(login)
        return out
    except Exception as exc:
        logger.debug("Entra admin discovery via Azure CLI failed: %s", exc)
        return []


def list_entra_mysql_user_stubs(
    host: str,
    port: int,
    sql_admin_user: str,
    sql_admin_password: str,
) -> List[str]:
    """Optional fallback: names in mysql.user with plugin aad_auth (may be truncated)."""
    if not (sql_admin_user and sql_admin_password):
        return []
    try:
        import pymysql
    except ImportError:
        return []
    host_clean = (host or "").strip().split(",")[0].strip()
    try:
        conn = pymysql.connect(
            host=host_clean,
            port=int(port),
            user=sql_admin_user.strip(),
            password=sql_admin_password,
            database="mysql",
            connect_timeout=30,
            charset="utf8mb4",
            ssl={"ssl": {}},
        )
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT user FROM mysql.user WHERE plugin='aad_auth' ORDER BY user"
                )
                return [str(r[0]).strip() for r in cur.fetchall() if r and r[0]]
        finally:
            conn.close()
    except Exception as exc:
        logger.debug("mysql.user Entra stub discovery failed: %s", exc)
        return []


def _saved_entra_logins_for_host(host: str) -> List[str]:
    """Reuse entra_user from saved connection profiles for the same Azure MySQL host."""
    host_key = (host or "").strip().split(",")[0].strip().lower()
    if not host_key:
        return []
    try:
        try:
            from gui.utils.server_config import load_saved_servers
        except ImportError:
            from azure_migration_tool.gui.utils.server_config import load_saved_servers
    except ImportError:
        return []
    out: List[str] = []
    seen: set[str] = set()
    for row in load_saved_servers():
        if not isinstance(row, dict):
            continue
        srv = (row.get("server") or "").strip().split(",")[0].strip().lower()
        if srv != host_key:
            continue
        if row.get("auth") not in ("entra_mfa", "azure_cli", "device_code"):
            continue
        for key in ("entra_login", "user"):
            name = (row.get(key) or "").strip()
            if not name or "@" in name or name.lower() == "mysqladmin":
                continue
            lk = name.lower()
            if lk in seen:
                continue
            seen.add(lk)
            out.append(name)
    return out


def _azure_cli_upn() -> str:
    try:
        try:
            from src.utils.azcopy_utils import get_azure_cli_account
        except ImportError:
            from azure_migration_tool.src.utils.azcopy_utils import get_azure_cli_account

        return (get_azure_cli_account().get("user") or "").strip()
    except Exception:
        return ""


def mysql_login_for_entra_identity(
    user: str,
    configured: List[str],
    *,
    cli_upn: str = "",
) -> str:
    """
  Map what the user typed (usually work email) to the MySQL ``USER`` name on the server.

  Group-based Entra admins require the **group** login from Azure AD admin settings,
  not the member's personal UPN, even though the MFA token is for the user.
  """
    u = (user or "").strip()
    if not u:
        return u
    if "@" not in u:
        return u

    cfg = [c.strip() for c in configured if (c or "").strip()]
    if not cfg:
        return u

    lower = u.casefold()
    for name in cfg:
        if name.casefold() == lower:
            return name

    # Never substitute another person's UPN or guess between multiple groups.
    group_logins = list(dict.fromkeys(n for n in cfg if "@" not in n))
    if len(group_logins) == 1:
        return group_logins[0]
    return u


def pick_mysql_entra_login_name(
    user: str,
    host: str = "",
    *,
    sql_admin_user: str = "",
    sql_admin_password: str = "",
    port: int = 3306,
    auth: str = "",
) -> str:
    """
    Choose the MySQL username for Entra token auth.

    For group-based Entra admins, members must connect with the **group login name**
    from Azure (not their personal UPN). This function loads that name from Azure when
    the field is empty, holds a Windows short name, or holds a work email that must map
    to a group admin on the server.
    """
    try:
        from gui.utils.mysql_connection import _looks_like_windows_sam_name
    except ImportError:
        from azure_migration_tool.gui.utils.mysql_connection import _looks_like_windows_sam_name

    u = (user or "").strip()

    if u and "@" not in u and not _looks_like_windows_sam_name(u):
        return u
    configured = (list_entra_admin_logins_with_mfa(host, u) if auth == "entra_mfa"
                  else list_entra_admin_logins_from_azure(host))
    if not configured and not auth:
        configured = _saved_entra_logins_for_host(host)
    if not configured and host:
        stubs = list_entra_mysql_user_stubs(
            host, port, sql_admin_user, sql_admin_password
        )
        if stubs:
            configured = stubs

    if "@" in u:
        return mysql_login_for_entra_identity(u, configured)

    cli_upn = _azure_cli_upn()
    if "@" in cli_upn:
        return mysql_login_for_entra_identity(cli_upn, configured)
    if u and _looks_like_windows_sam_name(u):
        raise ValueError(
            f"Microsoft Entra sign-in for MySQL requires your work email (UPN), not '{u}'. "
            "Enter your email, click Sign in to Azure, or run 'az login' on this machine."
        )
    raise ValueError(
        "Microsoft Entra sign-in for MySQL requires your work email (UPN). Click "
        "'Sign in to Azure' on this screen, or run 'az login' so the tool can discover "
        "the Entra admin configured on the server. You do not need to know the Entra group name."
    )