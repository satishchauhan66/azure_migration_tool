# Author: Satish Chauhan
"""Extract database users / role memberships from SQL Server, Azure MI, and DB2."""

from __future__ import annotations

import csv
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

SQL_USERS_ROLES_DETAIL = """
SELECT
    dp1.name AS DatabaseUser,
    dp1.type_desc AS UserType,
    dp1.default_schema_name AS DefaultSchema,
    dp2.name AS DatabaseRole,
    sl.name AS LoginName
FROM sys.database_principals dp1
LEFT JOIN sys.database_role_members drm ON dp1.principal_id = drm.member_principal_id
LEFT JOIN sys.database_principals dp2 ON drm.role_principal_id = dp2.principal_id
LEFT JOIN sys.server_principals sl ON dp1.sid = sl.sid
WHERE dp1.type IN ('S', 'U', 'G')
    AND dp1.name NOT IN ('sys', 'information_schema', 'guest')
ORDER BY DatabaseUser, DatabaseRole;
"""

SQL_USERS_SUMMARY_STANDARD = """
SELECT
    dp1.name AS DatabaseUser,
    dp1.type_desc AS UserType,
    sl.name AS ServerLoginName,
    CASE
        WHEN sl.is_disabled = 1 THEN 'Disabled'
        WHEN sl.name IS NULL THEN 'No server login'
        ELSE 'Enabled'
    END AS LoginStatus
FROM sys.database_principals dp1
LEFT JOIN sys.server_principals sl ON dp1.sid = sl.sid
WHERE dp1.type IN ('S', 'U', 'G')
    AND dp1.name NOT IN ('sys', 'information_schema', 'guest')
ORDER BY DatabaseUser;
"""

SQL_USERS_SUMMARY_MI = """
SELECT
    dp1.name AS DatabaseUser,
    dp1.type_desc AS UserType,
    sl.name AS ServerLoginName,
    CASE
        WHEN sl.is_disabled = 1 THEN 'Disabled'
        WHEN sl.name IS NULL AND dp1.type IN ('E', 'X') THEN 'External (Entra Object)'
        ELSE 'Enabled'
    END AS LoginStatus,
    ISNULL(STRING_AGG(dp2.name, ', ') WITHIN GROUP (ORDER BY dp2.name), 'public') AS AssignedRoles
FROM sys.database_principals dp1
LEFT JOIN sys.database_role_members drm ON dp1.principal_id = drm.member_principal_id
LEFT JOIN sys.database_principals dp2 ON drm.role_principal_id = dp2.principal_id
LEFT JOIN sys.server_principals sl ON dp1.sid = sl.sid
WHERE dp1.type IN ('S', 'U', 'G', 'E', 'X')
    AND dp1.name NOT IN ('sys', 'information_schema', 'guest')
GROUP BY
    dp1.name,
    dp1.type_desc,
    sl.name,
    sl.is_disabled,
    dp1.type
ORDER BY DatabaseUser;
"""

SQL_USERS_SUMMARY_MI_NO_AGG = """
SELECT
    dp1.name AS DatabaseUser,
    dp1.type_desc AS UserType,
    sl.name AS ServerLoginName,
    CASE
        WHEN sl.is_disabled = 1 THEN 'Disabled'
        WHEN sl.name IS NULL AND dp1.type IN ('E', 'X') THEN 'External (Entra Object)'
        ELSE 'Enabled'
    END AS LoginStatus,
    dp2.name AS AssignedRole
FROM sys.database_principals dp1
LEFT JOIN sys.database_role_members drm ON dp1.principal_id = drm.member_principal_id
LEFT JOIN sys.database_principals dp2 ON drm.role_principal_id = dp2.principal_id
LEFT JOIN sys.server_principals sl ON dp1.sid = sl.sid
WHERE dp1.type IN ('S', 'U', 'G', 'E', 'X')
    AND dp1.name NOT IN ('sys', 'information_schema', 'guest')
ORDER BY DatabaseUser, AssignedRole;
"""


def _slug(value: str, fallback: str = "item") -> str:
    text = (value or "").strip()
    if not text:
        return fallback
    slug = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", text)
    slug = re.sub(r"\s+", "_", slug)
    slug = slug.strip("._") or fallback
    return slug[:120]


def is_azure_sql_host(server: str) -> bool:
    """Azure SQL / Managed Instance hostnames (Entra users in export)."""
    s = (server or "").strip().lower()
    return "database.windows.net" in s


def resolve_platform(row: Dict[str, Any]) -> str:
    """Return sqlserver | azure_mi | db2."""
    explicit = (
        row.get("platform")
        or row.get("engine")
        or row.get("db_engine")
        or ""
    )
    p = str(explicit).strip().lower()
    if p in ("db2", "ibm db2", "ibm_db2"):
        return "db2"
    db_type = str(row.get("src_db_type") or "sqlserver").strip().lower()
    if db_type == "db2":
        return "db2"
    server = str(row.get("src_server") or "")
    if p in (
        "azure_mi",
        "mi",
        "managed_instance",
        "azure sql managed instance",
        "azure_sql_mi",
        "sql",  # generic SQL UI — detect Azure from hostname
        "sqlserver",
        "azure sql",
    ):
        if is_azure_sql_host(server):
            return "azure_mi"
        if p in (
            "azure_mi",
            "mi",
            "managed_instance",
            "azure sql managed instance",
            "azure_sql_mi",
        ):
            return "azure_mi"
    if row.get("azure_mi") in (True, "true", "yes", "1", 1):
        return "azure_mi"
    if is_azure_sql_host(server):
        return "azure_mi"
    return "sqlserver"


def normalize_inventory_row(row: Dict[str, Any]) -> Dict[str, Any]:
    """Map spreadsheet / dialog keys to connection fields."""
    merged = dict(row)
    merged.setdefault("src_server", merged.get("server") or "")
    merged.setdefault("src_db", merged.get("database") or merged.get("db") or "")
    merged.setdefault("src_auth", merged.get("auth") or "windows")
    merged.setdefault("src_user", merged.get("user") or "")
    merged.setdefault("src_password", merged.get("password") or "")
    merged.setdefault("src_port", merged.get("port") or 50000)
    merged.setdefault("row_label", merged.get("label") or "")
    return merged


def _jdbc_cell(val: Any) -> Any:
    if val is None:
        return None
    if isinstance(val, (str, int, float, bool)):
        return val
    try:
        mod = getattr(type(val), "__module__", "") or ""
        if "java" in mod.lower():
            return str(val)
    except Exception:
        pass
    try:
        return str(val)
    except Exception:
        return val


def _fetch_all_dicts(cur) -> List[Dict[str, Any]]:
    if not cur.description:
        return []
    columns = [col[0] for col in cur.description]
    out: List[Dict[str, Any]] = []
    for row in cur.fetchall():
        out.append({col: _jdbc_cell(row[i]) for i, col in enumerate(columns)})
    return out


def _write_csv(path: Path, rows: Sequence[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames: List[str] = []
    seen = set()
    for row in rows:
        for key in row.keys():
            if key not in seen:
                seen.add(key)
                fieldnames.append(key)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def _aggregate_mi_roles(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Collapse per-role rows into one row per user with comma-separated roles."""
    by_user: Dict[Tuple[Any, ...], Dict[str, Any]] = {}
    for row in rows:
        key = (
            row.get("DatabaseUser"),
            row.get("UserType"),
            row.get("ServerLoginName"),
            row.get("LoginStatus"),
        )
        if key not in by_user:
            copy = dict(row)
            roles: List[str] = []
            if row.get("AssignedRole"):
                roles.append(str(row["AssignedRole"]))
            copy["AssignedRoles"] = ", ".join(roles) if roles else "public"
            copy.pop("AssignedRole", None)
            by_user[key] = copy
        else:
            role = row.get("AssignedRole")
            if role:
                existing = by_user[key].get("AssignedRoles") or "public"
                parts = [p.strip() for p in existing.split(",") if p.strip()]
                if role not in parts:
                    parts.append(str(role))
                by_user[key]["AssignedRoles"] = ", ".join(sorted(parts))
    return list(by_user.values())


def extract_sql_users(
    cur,
    *,
    platform: str,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Return (detail_rows, summary_rows)."""
    cur.execute(SQL_USERS_ROLES_DETAIL)
    detail = _fetch_all_dicts(cur)

    is_mi = platform == "azure_mi"
    summary: List[Dict[str, Any]]
    if is_mi:
        try:
            cur.execute(SQL_USERS_SUMMARY_MI)
            summary = _fetch_all_dicts(cur)
        except Exception as exc:
            logger.warning("STRING_AGG summary failed, using row-level fallback: %s", exc)
            cur.execute(SQL_USERS_SUMMARY_MI_NO_AGG)
            summary = _aggregate_mi_roles(_fetch_all_dicts(cur))
    else:
        cur.execute(SQL_USERS_SUMMARY_STANDARD)
        summary = _fetch_all_dicts(cur)
    return detail, summary


def extract_db2_users(cur, *, include_groups: bool) -> List[Dict[str, Any]]:
    if include_groups:
        sql = """
SELECT
    GRANTEE AS User_Or_Group,
    GRANTEETYPE AS GranteeType,
    ROLENAME AS Assigned_Role,
    GRANTOR AS Granted_By
FROM SYSCAT.ROLEAUTH
WHERE GRANTEETYPE IN ('U', 'G')
ORDER BY User_Or_Group, Assigned_Role
"""
    else:
        sql = """
SELECT
    GRANTEE AS User_Or_Group,
    GRANTEETYPE AS GranteeType,
    ROLENAME AS Assigned_Role,
    GRANTOR AS Granted_By
FROM SYSCAT.ROLEAUTH
WHERE GRANTEETYPE = 'U'
ORDER BY User_Or_Group, Assigned_Role
"""
    cur.execute(sql)
    return _fetch_all_dicts(cur)


@dataclass
class DatabaseUsersExportResult:
    row_label: str
    platform: str
    server: str
    database: str
    ok: bool
    output_dir: Optional[str] = None
    detail_count: int = 0
    summary_count: int = 0
    error: Optional[str] = None
    files: List[str] = field(default_factory=list)


def _connect_for_row(row: Dict[str, Any], platform: str):
    try:
        from src.utils.database import (
            check_odbc_driver,
            connect_to_database,
            connect_to_db2_resilient,
        )
    except ImportError:
        from azure_migration_tool.src.utils.database import (
            check_odbc_driver,
            connect_to_database,
            connect_to_db2_resilient,
        )

    normalized = normalize_inventory_row(row)
    if platform == "db2":
        port = normalized.get("src_port") or 50000
        try:
            port = int(port)
        except (TypeError, ValueError):
            port = 50000
        return connect_to_db2_resilient(
            normalized["src_server"],
            port,
            normalized["src_db"],
            normalized.get("src_user") or "",
            normalized.get("src_password") or "",
            logger=logger,
        )

    ok, driver = check_odbc_driver()
    if not ok or not driver:
        raise RuntimeError("SQL Server ODBC driver is not installed.")
    return connect_to_database(
        normalized["src_server"],
        normalized["src_db"],
        normalized.get("src_user") or "",
        driver,
        normalized.get("src_auth") or "windows",
        normalized.get("src_password"),
        logger=logger,
    )


def _row_include_db2_groups(row: Dict[str, Any], default: bool) -> bool:
    val = row.get("include_db2_groups")
    if val is None or val == "":
        return default
    if isinstance(val, bool):
        return val
    return str(val).strip().lower() in ("1", "true", "yes", "y")


def export_database_users_for_row(
    row: Dict[str, Any],
    output_root: Path,
    *,
    include_db2_groups: bool = False,
    on_log: Optional[Callable[[str], None]] = None,
) -> DatabaseUsersExportResult:
    normalized = normalize_inventory_row(row)
    platform = resolve_platform(normalized)
    label = (
        str(normalized.get("row_label") or "").strip()
        or f"{normalized.get('src_server')}_{normalized.get('src_db')}"
    )
    server = str(normalized.get("src_server") or "")
    database = str(normalized.get("src_db") or "")

    result = DatabaseUsersExportResult(
        row_label=label,
        platform=platform,
        server=server,
        database=database,
        ok=False,
    )

    def log(msg: str) -> None:
        logger.info(msg)
        if on_log:
            on_log(msg)

    child_dir = output_root / _slug(server, "server") / _slug(database, "database")
    try:
        conn = _connect_for_row(normalized, platform)
    except Exception as exc:
        result.error = str(exc)
        child_dir.mkdir(parents=True, exist_ok=True)
        (child_dir / "error.txt").write_text(result.error, encoding="utf-8")
        log(f"FAIL {label}: {exc}")
        return result

    try:
        cur = conn.cursor()
        meta = {
            "row_label": label,
            "platform": platform,
            "server": server,
            "database": database,
            "exported_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        child_dir.mkdir(parents=True, exist_ok=True)

        if platform == "db2":
            include_groups = _row_include_db2_groups(normalized, include_db2_groups)
            rows = extract_db2_users(cur, include_groups=include_groups)
            out_path = child_dir / "db2_role_auth.csv"
            _write_csv(out_path, rows)
            result.files.append(str(out_path))
            result.summary_count = len(rows)
            meta["artifact"] = "db2_role_auth.csv"
        else:
            detail, summary = extract_sql_users(cur, platform=platform)
            detail_path = child_dir / "sql_users_roles_detail.csv"
            summary_path = child_dir / "sql_users_summary.csv"
            _write_csv(detail_path, detail)
            _write_csv(summary_path, summary)
            result.files.extend([str(detail_path), str(summary_path)])
            result.detail_count = len(detail)
            result.summary_count = len(summary)
            meta["artifacts"] = [
                "sql_users_roles_detail.csv",
                "sql_users_summary.csv",
            ]

        (child_dir / "metadata.json").write_text(
            json.dumps(meta, indent=2),
            encoding="utf-8",
        )
        result.output_dir = str(child_dir)
        result.ok = True
        log(f"OK {label} → {child_dir}")
    except Exception as exc:
        result.error = str(exc)
        child_dir.mkdir(parents=True, exist_ok=True)
        (child_dir / "error.txt").write_text(result.error, encoding="utf-8")
        log(f"FAIL {label}: {exc}")
    finally:
        try:
            conn.close()
        except Exception:
            pass

    return result


def export_database_users_batch(
    rows: Sequence[Dict[str, Any]],
    output_root: Path,
    *,
    include_db2_groups: bool = False,
    on_log: Optional[Callable[[str], None]] = None,
) -> Dict[str, Any]:
    output_root = Path(output_root)
    output_root.mkdir(parents=True, exist_ok=True)
    summary_dir = output_root / "_summary"
    summary_dir.mkdir(parents=True, exist_ok=True)

    results: List[DatabaseUsersExportResult] = []
    consolidated: List[Dict[str, Any]] = []

    for row in rows:
        res = export_database_users_for_row(
            row,
            output_root,
            include_db2_groups=include_db2_groups,
            on_log=on_log,
        )
        results.append(res)
        consolidated.append(
            {
                "RowLabel": res.row_label,
                "Platform": res.platform,
                "Server": res.server,
                "Database": res.database,
                "Status": "OK" if res.ok else "FAIL",
                "DetailRows": res.detail_count,
                "SummaryRows": res.summary_count,
                "OutputFolder": res.output_dir or "",
                "Error": res.error or "",
            }
        )

    manifest = {
        "exported_at_utc": datetime.now(timezone.utc).isoformat(),
        "database_count": len(rows),
        "success_count": sum(1 for r in results if r.ok),
        "failure_count": sum(1 for r in results if not r.ok),
        "results": [r.__dict__ for r in results],
    }
    (summary_dir / "run_manifest.json").write_text(
        json.dumps(manifest, indent=2, default=str),
        encoding="utf-8",
    )
    _write_csv(summary_dir / "databases_index.csv", consolidated)

    return {
        "output_root": str(output_root),
        "results": results,
        "manifest_path": str(summary_dir / "run_manifest.json"),
        "index_path": str(summary_dir / "databases_index.csv"),
    }