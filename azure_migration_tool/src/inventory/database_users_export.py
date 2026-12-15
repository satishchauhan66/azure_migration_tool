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

MASTER_PRIVILEGE_COLUMNS = (
    "Server",
    "Database",
    "AUTHID",
    "PRIVILEGE",
    "OBJECTSCHEMA",
    "OBJECTTYPE",
)

MASTER_SCHEMA_COLUMNS = ("Server", "Database", "OBJECTSCHEMA")

_DB2_TABAUTH_PRIV_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ("CONTROL", "CONTROLAUTH"),
    ("ALTER", "ALTERAUTH"),
    ("DELETE", "DELETEAUTH"),
    ("INDEX", "INDEXAUTH"),
    ("INSERT", "INSERTAUTH"),
    ("REFERENCES", "REFAUTH"),
    ("SELECT", "SELECTAUTH"),
    ("UPDATE", "UPDATEAUTH"),
)

_SQL_OBJECT_TYPE_LABELS: Dict[str, str] = {
    "U": "TABLE",
    "V": "VIEW",
    "P": "PROCEDURE",
    "PC": "PROCEDURE",
    "X": "PROCEDURE",
    "RF": "FUNCTION",
    "FN": "FUNCTION",
    "IF": "FUNCTION",
    "TF": "FUNCTION",
    "FS": "FUNCTION",
    "FT": "FUNCTION",
}

SQL_OBJECT_PRIVILEGES = """
SELECT
    grantee.name AS AUTHID,
    dp.permission_name AS PRIVILEGE,
    dp.class_desc AS ClassDesc,
    COALESCE(SCHEMA_NAME(o.schema_id), SCHEMA_NAME(typ.schema_id)) AS ObjectSchema,
    COALESCE(o.name, typ.name) AS ObjectName,
    o.type AS SqlObjectType
FROM sys.database_permissions dp
JOIN sys.database_principals grantee ON grantee.principal_id = dp.grantee_principal_id
LEFT JOIN sys.objects o
    ON o.object_id = dp.major_id
   AND dp.class_desc IN (N'OBJECT_OR_COLUMN', N'OBJECT')
LEFT JOIN sys.types typ
    ON typ.user_type_id = dp.major_id
   AND dp.class_desc = N'TYPE'
WHERE dp.class <> 0
  AND grantee.principal_id NOT IN (1, 2, 3, 4)
  AND dp.permission_name <> 'CONNECT'
ORDER BY AUTHID, PRIVILEGE, ObjectSchema;
"""

DB2_TABAUTH_PRIVILEGES = """
SELECT
    RTRIM(t.GRANTEE) AS GRANTEE,
    RTRIM(t.TABSCHEMA) AS TABSCHEMA,
    RTRIM(t.TABNAME) AS TABNAME,
    t.CONTROLAUTH,
    t.ALTERAUTH,
    t.DELETEAUTH,
    t.INDEXAUTH,
    t.INSERTAUTH,
    t.REFAUTH,
    t.SELECTAUTH,
    t.UPDATEAUTH,
    COALESCE(tab.TYPE, 'T') AS TABLE_TYPE
FROM SYSCAT.TABAUTH t
LEFT JOIN SYSCAT.TABLES tab
    ON t.TABSCHEMA = tab.TABSCHEMA AND t.TABNAME = tab.TABNAME
ORDER BY GRANTEE, TABSCHEMA, TABNAME
"""

DB2_SCHEMAS_SQL = """
SELECT RTRIM(SCHEMANAME) AS SCHEMANAME
FROM SYSCAT.SCHEMATA
WHERE SCHEMANAME NOT LIKE 'SYS%'
ORDER BY SCHEMANAME
"""

SQL_SCHEMAS_SQL = """
SELECT name AS SchemaName
FROM sys.schemas
ORDER BY name
"""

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
    merged.setdefault("all_databases", merged.get("discover_all_databases") or "")
    merged.setdefault(
        "catalog_database",
        merged.get("bootstrap_db")
        or merged.get("catalog_db")
        or merged.get("database")
        or "",
    )
    return merged


def _db2_bootstrap_database(merged: Dict[str, Any]) -> str:
    for key in ("catalog_database", "bootstrap_db", "database", "src_db"):
        text = str(merged.get(key) or "").strip()
        if text:
            return text
    return ""


def row_exports_all_databases(row: Dict[str, Any]) -> bool:
    merged = normalize_inventory_row(row)
    flag = str(merged.get("all_databases") or "").strip().lower()
    if flag in ("1", "true", "yes", "y", "all"):
        return True
    return not str(merged.get("src_db") or "").strip()


def _import_list_databases():
    try:
        from gui.utils.database_utils import list_databases, list_db2_databases
    except ImportError:
        from azure_migration_tool.gui.utils.database_utils import (
            list_databases,
            list_db2_databases,
        )
    return list_databases, list_db2_databases


def discover_databases_for_inventory_row(
    row: Dict[str, Any],
    *,
    on_log: Optional[Callable[[str], None]] = None,
    tk_root: Any = None,
) -> List[str]:
    """List database names reachable from one inventory row."""
    list_databases, list_db2_databases = _import_list_databases()
    merged = normalize_inventory_row(row)
    platform = resolve_platform(merged)
    server = str(merged.get("src_server") or "")
    user = str(merged.get("src_user") or "")
    password = str(merged.get("src_password") or "")
    if not server:
        raise ValueError("Server/host is required to discover databases.")
    if platform == "db2":
        port = merged.get("src_port") or 50000
        try:
            port = int(port)
        except (TypeError, ValueError):
            port = 50000
        bootstrap = _db2_bootstrap_database(merged)
        try:
            from gui.utils.db2_ssh_discovery import resolve_ssh_credentials_for_db2_row
        except ImportError:
            from azure_migration_tool.gui.utils.db2_ssh_discovery import (
                resolve_ssh_credentials_for_db2_row,
            )
        ssh_user, ssh_password, ssh_port, ssh_key_path = resolve_ssh_credentials_for_db2_row(
            merged
        )
        names = list_db2_databases(
            server,
            user,
            password,
            bootstrap or None,
            port=port,
            timeout=60,
            filter_connectable=False,
            ssh_user=ssh_user,
            ssh_password=ssh_password,
            ssh_port=ssh_port,
            ssh_key_path=ssh_key_path,
            try_ssh_first=str(merged.get("db2_ssh_first", "yes")).lower()
            not in ("0", "false", "no"),
        )
        if not names and not bootstrap:
            raise ValueError(
                "DB2: SSH did not return databases and no catalog database was set "
                f"(try catalog database D_AUPY on {server})."
            )
    else:
        auth = str(merged.get("src_auth") or "windows")
        names = list_databases(
            server,
            auth,
            user,
            password or None,
            timeout=60,
            tk_root=tk_root,
        )
    if on_log:
        on_log(f"Discovered {len(names)} database(s) on {server}")
    if not names:
        raise ValueError(f"No databases discovered on {server}.")
    return names


def _parse_selected_export_databases(row: Dict[str, Any]) -> List[str]:
    raw = str(row.get("selected_export_databases") or "").strip()
    if not raw:
        return []
    return [part.strip() for part in raw.split(",") if part.strip()]


def fan_out_row_to_databases(
    row: Dict[str, Any],
    database_names: Sequence[str],
) -> List[Dict[str, Any]]:
    merged = normalize_inventory_row(row)
    server = str(merged.get("src_server") or "")
    label_root = str(merged.get("row_label") or "").strip() or server
    names = [str(n).strip() for n in database_names if str(n).strip()]
    out: List[Dict[str, Any]] = []
    for db_name in names:
        child = dict(row)
        child["src_db"] = db_name
        child["all_databases"] = "no"
        child["selected_export_databases"] = ""
        child["row_label"] = label_root if len(names) == 1 else f"{label_root}/{db_name}"
        out.append(child)
    return out


def expand_inventory_rows_for_discovery(
    rows: Sequence[Dict[str, Any]],
    *,
    on_log: Optional[Callable[[str], None]] = None,
    tk_root: Any = None,
) -> List[Dict[str, Any]]:
    """When src_db is empty, discover and fan out to every database on the server."""
    expanded: List[Dict[str, Any]] = []
    for row in rows:
        if not row_exports_all_databases(row):
            expanded.append(dict(row))
            continue
        names = discover_databases_for_inventory_row(
            row, on_log=on_log, tk_root=tk_root
        )
        expanded.extend(fan_out_row_to_databases(row, names))
    return expanded


def resolve_export_rows_with_database_picker(
    parent: Any,
    rows: Sequence[Dict[str, Any]],
    *,
    on_log: Optional[Callable[[str], None]] = None,
    tk_root: Any = None,
) -> Optional[List[Dict[str, Any]]]:
    """Discover DBs when needed, prompt for selection, return concrete per-database rows."""
    try:
        from gui.dialogs.database_users_db_picker_dialog import (
            open_database_users_db_picker_dialog,
        )
    except ImportError:
        from azure_migration_tool.gui.dialogs.database_users_db_picker_dialog import (
            open_database_users_db_picker_dialog,
        )

    resolved: List[Dict[str, Any]] = []
    for row in rows:
        if not row_exports_all_databases(row):
            resolved.append(dict(row))
            continue
        preselected = _parse_selected_export_databases(row)
        if preselected:
            resolved.extend(fan_out_row_to_databases(row, preselected))
            continue
        names = discover_databases_for_inventory_row(
            row, on_log=on_log, tk_root=tk_root
        )
        merged = normalize_inventory_row(row)
        server = str(merged.get("src_server") or "")
        label = str(merged.get("row_label") or server or "Databases")
        picked = open_database_users_db_picker_dialog(
            parent,
            title=f"Select databases — {label}",
            server=server,
            database_names=names,
            preselected=preselected or names,
        )
        if picked is None:
            return None
        row_copy = dict(row)
        row_copy["selected_export_databases"] = ",".join(picked)
        resolved.extend(fan_out_row_to_databases(row_copy, picked))
    return resolved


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


def _db2_auth_granted(flag: Any) -> bool:
    text = str(flag or "").strip().upper()
    return text in ("Y", "G")


def _db2_tab_object_type(type_code: Any) -> str:
    code = str(type_code or "T").strip().upper()
    if code == "V":
        return "VIEW"
    if code == "T":
        return "TABLE"
    if code == "S":
        return "SUMMARY_TABLE"
    if code:
        return code
    return "TABLE"


def _sql_master_object_type(row: Dict[str, Any]) -> str:
    class_desc = str(row.get("ClassDesc") or "").upper()
    if class_desc == "DATABASE":
        return "DATABASE"
    if class_desc == "SCHEMA":
        return "SCHEMA"
    if class_desc == "TYPE":
        return "TYPE"
    sql_type = str(row.get("SqlObjectType") or "").strip().upper()
    if sql_type in _SQL_OBJECT_TYPE_LABELS:
        return _SQL_OBJECT_TYPE_LABELS[sql_type]
    if sql_type:
        return sql_type
    if class_desc in ("OBJECT", "OBJECT_OR_COLUMN"):
        return "OBJECT"
    return class_desc or "OBJECT"


def _sql_master_object_schema(row: Dict[str, Any]) -> str:
    class_desc = str(row.get("ClassDesc") or "").upper()
    schema = str(row.get("ObjectSchema") or "").strip()
    if class_desc == "SCHEMA" and not schema:
        schema = str(row.get("ObjectName") or "").strip()
    return schema


def unpivot_db2_tabauth_rows(
    wide_rows: Sequence[Dict[str, Any]],
    *,
    server: str,
    database: str,
) -> List[Dict[str, str]]:
    """Map SYSCAT.TABAUTH wide auth columns to master CSV rows."""
    out: List[Dict[str, str]] = []
    server_name = str(server or "").strip()
    db_name = str(database or "").strip()
    for wide in wide_rows:
        authid = str(wide.get("GRANTEE") or "").strip()
        obj_schema = str(wide.get("TABSCHEMA") or "").strip()
        obj_type = _db2_tab_object_type(wide.get("TABLE_TYPE"))
        for privilege, col in _DB2_TABAUTH_PRIV_COLUMNS:
            if not _db2_auth_granted(wide.get(col)):
                continue
            out.append(
                {
                    "Server": server_name,
                    "Database": db_name,
                    "AUTHID": authid,
                    "PRIVILEGE": privilege,
                    "OBJECTSCHEMA": obj_schema,
                    "OBJECTTYPE": obj_type,
                }
            )
    return out


def map_sql_privilege_rows(
    sql_rows: Sequence[Dict[str, Any]],
    *,
    server: str,
    database: str,
) -> List[Dict[str, str]]:
    server_name = str(server or "").strip()
    db_name = str(database or "").strip()
    out: List[Dict[str, str]] = []
    for row in sql_rows:
        authid = str(row.get("AUTHID") or "").strip()
        privilege = str(row.get("PRIVILEGE") or "").strip().upper()
        if not authid or not privilege:
            continue
        out.append(
            {
                "Server": server_name,
                "Database": db_name,
                "AUTHID": authid,
                "PRIVILEGE": privilege,
                "OBJECTSCHEMA": _sql_master_object_schema(row),
                "OBJECTTYPE": _sql_master_object_type(row),
            }
        )
    return out


def schema_inventory_as_master_rows(
    schema_inventory_rows: Sequence[Dict[str, str]],
) -> List[Dict[str, str]]:
    out: List[Dict[str, str]] = []
    for row in schema_inventory_rows:
        out.append(
            {
                "Server": str(row.get("Server") or "").strip(),
                "Database": str(row.get("Database") or "").strip(),
                "AUTHID": "",
                "PRIVILEGE": "",
                "OBJECTSCHEMA": str(
                    row.get("OBJECTSCHEMA") or row.get("Schema") or ""
                ).strip(),
                "OBJECTTYPE": "",
            }
        )
    return out


def combine_master_csv_rows(
    privilege_rows: Sequence[Dict[str, str]],
    schema_inventory_rows: Sequence[Dict[str, str]],
) -> List[Dict[str, str]]:
    return schema_inventory_as_master_rows(schema_inventory_rows) + [
        dict(row) for row in privilege_rows
    ]


def build_schema_inventory_rows(
    *,
    server: str,
    database: str,
    schema_names: Sequence[str],
) -> List[Dict[str, str]]:
    server_name = str(server or "").strip()
    db_name = str(database or "").strip()
    rows: List[Dict[str, str]] = []
    for name in schema_names:
        schema = str(name or "").strip()
        if not schema:
            continue
        rows.append({"Server": server_name, "Database": db_name, "OBJECTSCHEMA": schema})
    return rows


def extract_db2_schemas(cur) -> List[str]:
    cur.execute(DB2_SCHEMAS_SQL)
    seen: set[str] = set()
    out: List[str] = []
    for row in _fetch_all_dicts(cur):
        name = str(row.get("SCHEMANAME") or "").strip()
        key = name.casefold()
        if not name or key in seen:
            continue
        seen.add(key)
        out.append(name)
    return out


def extract_sql_schemas(cur) -> List[str]:
    cur.execute(SQL_SCHEMAS_SQL)
    return [
        str(row.get("SchemaName") or "").strip()
        for row in _fetch_all_dicts(cur)
        if str(row.get("SchemaName") or "").strip()
    ]


def extract_db2_object_privileges(
    cur, *, server: str, database: str
) -> List[Dict[str, str]]:
    cur.execute(DB2_TABAUTH_PRIVILEGES)
    return unpivot_db2_tabauth_rows(
        _fetch_all_dicts(cur), server=server, database=database
    )


def extract_sql_object_privileges(
    cur, *, server: str, database: str
) -> List[Dict[str, str]]:
    cur.execute(SQL_OBJECT_PRIVILEGES)
    return map_sql_privilege_rows(
        _fetch_all_dicts(cur), server=server, database=database
    )


def _inventory_key(server: Any, database: Any) -> Tuple[str, str]:
    return (
        str(server or "").strip().casefold(),
        str(database or "").strip().casefold(),
    )


def _row_inventory_key(row: Dict[str, Any]) -> Tuple[str, str]:
    return _inventory_key(row.get("Server"), row.get("Database"))


def _normalize_master_privilege_row(raw: Dict[str, Any]) -> Dict[str, str]:
    legacy_schema = str(raw.get("OBJECTSCHEMA") or raw.get("Schema") or "").strip()
    row = {
        col: str(raw.get(col) or "").strip()
        for col in MASTER_PRIVILEGE_COLUMNS
    }
    if not row["OBJECTSCHEMA"]:
        row["OBJECTSCHEMA"] = legacy_schema
    return row


def _read_master_privileges_csv(path: Path) -> List[Dict[str, str]]:
    if not path.is_file():
        return []
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        if not reader.fieldnames:
            return []
        rows: List[Dict[str, str]] = []
        for raw in reader:
            row = _normalize_master_privilege_row(raw)
            if any(row.values()):
                rows.append(row)
        return rows


def merge_master_privileges(
    existing: Sequence[Dict[str, str]],
    new_rows: Sequence[Dict[str, str]],
    *,
    replace_targets: Sequence[Tuple[str, str]],
) -> List[Dict[str, str]]:
    """Drop prior rows for exported server/database pairs, then append this run's rows."""
    replace_keys = {_inventory_key(server, database) for server, database in replace_targets}
    kept = [row for row in existing if _row_inventory_key(row) not in replace_keys]
    kept.extend(dict(row) for row in new_rows)
    return kept


def _write_master_privileges_csv(path: Path, rows: Sequence[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    ordered = sorted(
        rows,
        key=lambda r: (
            str(r.get("Server") or ""),
            str(r.get("Database") or ""),
            str(r.get("OBJECTSCHEMA") or r.get("Schema") or ""),
            str(r.get("AUTHID") or ""),
            str(r.get("OBJECTTYPE") or ""),
            str(r.get("PRIVILEGE") or ""),
        ),
    )
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(MASTER_PRIVILEGE_COLUMNS), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(ordered)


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
    master_privilege_count: int = 0
    schema_count: int = 0
    error: Optional[str] = None
    files: List[str] = field(default_factory=list)
    master_privilege_rows: List[Dict[str, str]] = field(default_factory=list)
    schema_rows: List[Dict[str, str]] = field(default_factory=list)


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


def _db2_export_via_ssh(row: Dict[str, Any]) -> bool:
    return str(row.get("db2_export_via_ssh") or "").lower() in (
        "1",
        "true",
        "yes",
        "y",
    )


def _db2_ssh_inventory_fallback(row: Dict[str, Any]) -> bool:
    flag = str(row.get("db2_ssh_first") or row.get("db2_ssh_inventory") or "yes").lower()
    return flag not in ("0", "false", "no", "off")


def _export_db2_via_ssh_inventory(
    normalized: Dict[str, Any],
    result: DatabaseUsersExportResult,
    child_dir: Path,
    *,
    server: str,
    database: str,
    label: str,
    log: Callable[[str], None],
) -> DatabaseUsersExportResult:
    try:
        from gui.utils.db2_ssh_inventory import export_db2_database_via_ssh
    except ImportError:
        from azure_migration_tool.gui.utils.db2_ssh_inventory import (
            export_db2_database_via_ssh,
        )

    child_dir.mkdir(parents=True, exist_ok=True)
    log(f"SSH extract {label} (db2 CLI on {server})…")
    schema_rows, master_rows = export_db2_database_via_ssh(
        normalized, database, server=server
    )
    meta = {
        "row_label": label,
        "platform": "db2",
        "server": server,
        "database": database,
        "exported_at_utc": datetime.now(timezone.utc).isoformat(),
        "export_mode": "ssh_db2_cli",
    }
    result.schema_rows = schema_rows
    result.schema_count = len(schema_rows)
    result.master_privilege_rows = master_rows
    result.master_privilege_count = len(master_rows)
    _write_master_privileges_csv(child_dir / "object_privileges.csv", master_rows)
    result.files.append(str(child_dir / "object_privileges.csv"))
    meta["master_privilege_count"] = len(master_rows)
    meta["schema_count"] = len(schema_rows)
    (child_dir / "metadata.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    result.output_dir = str(child_dir)
    result.ok = True
    log(f"OK {label} via SSH → {child_dir}")
    return result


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
    conn = None
    if platform == "db2" and _db2_export_via_ssh(normalized):
        try:
            return _export_db2_via_ssh_inventory(
                normalized,
                result,
                child_dir,
                server=server,
                database=database,
                label=label,
                log=log,
            )
        except Exception as ssh_exc:
            log(f"SSH extract failed for {label}, trying JDBC: {ssh_exc}")

    try:
        conn = _connect_for_row(normalized, platform)
    except Exception as exc:
        if platform == "db2" and (
            _db2_export_via_ssh(normalized) or _db2_ssh_inventory_fallback(normalized)
        ):
            try:
                return _export_db2_via_ssh_inventory(
                    normalized,
                    result,
                    child_dir,
                    server=server,
                    database=database,
                    label=label,
                    log=log,
                )
            except Exception as ssh_exc:
                result.error = f"JDBC: {exc}; SSH: {ssh_exc}"
        else:
            result.error = str(exc)
        child_dir.mkdir(parents=True, exist_ok=True)
        (child_dir / "error.txt").write_text(result.error or "", encoding="utf-8")
        log(f"FAIL {label}: {result.error}")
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

        master_rows: List[Dict[str, str]] = []
        if platform == "db2":
            include_groups = _row_include_db2_groups(normalized, include_db2_groups)
            rows = extract_db2_users(cur, include_groups=include_groups)
            out_path = child_dir / "db2_role_auth.csv"
            _write_csv(out_path, rows)
            result.files.append(str(out_path))
            result.summary_count = len(rows)
            meta["artifact"] = "db2_role_auth.csv"
            master_rows = extract_db2_object_privileges(
                cur, server=server, database=database
            )
            schema_names = extract_db2_schemas(cur)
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
            master_rows = extract_sql_object_privileges(
                cur, server=server, database=database
            )
            schema_names = extract_sql_schemas(cur)

        schema_rows = build_schema_inventory_rows(
            server=server,
            database=database,
            schema_names=schema_names,
        )
        result.schema_rows = schema_rows
        result.schema_count = len(schema_rows)

        master_path = child_dir / "object_privileges.csv"
        _write_master_privileges_csv(master_path, master_rows)
        result.files.append(str(master_path))
        result.master_privilege_rows = master_rows
        result.master_privilege_count = len(master_rows)
        meta["master_privilege_columns"] = list(MASTER_PRIVILEGE_COLUMNS)
        meta["master_privilege_count"] = len(master_rows)
        meta["schema_columns"] = list(MASTER_SCHEMA_COLUMNS)
        meta["schema_count"] = len(schema_rows)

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
    persistent_master_path: Optional[Path] = None,
    discover_servers: bool = True,
    on_log: Optional[Callable[[str], None]] = None,
    tk_root: Any = None,
) -> Dict[str, Any]:
    output_root = Path(output_root)
    output_root.mkdir(parents=True, exist_ok=True)
    summary_dir = output_root / "_summary"
    summary_dir.mkdir(parents=True, exist_ok=True)

    if discover_servers:
        rows = expand_inventory_rows_for_discovery(rows, on_log=on_log, tk_root=tk_root)

    results: List[DatabaseUsersExportResult] = []
    consolidated: List[Dict[str, Any]] = []
    master_all: List[Dict[str, str]] = []
    schemas_all: List[Dict[str, str]] = []

    for row in rows:
        res = export_database_users_for_row(
            row,
            output_root,
            include_db2_groups=include_db2_groups,
            on_log=on_log,
        )
        results.append(res)
        if res.ok:
            master_all.extend(res.master_privilege_rows)
            schemas_all.extend(res.schema_rows)
        consolidated.append(
            {
                "RowLabel": res.row_label,
                "Platform": res.platform,
                "Server": res.server,
                "Database": res.database,
                "Status": "OK" if res.ok else "FAIL",
                "DetailRows": res.detail_count,
                "SummaryRows": res.summary_count,
                "MasterPrivilegeRows": res.master_privilege_count,
                "SchemaRows": res.schema_count,
                "OutputFolder": res.output_dir or "",
                "Error": res.error or "",
            }
        )

    combined_master = combine_master_csv_rows(master_all, schemas_all)
    master_csv_path = summary_dir / "master.csv"
    _write_master_privileges_csv(master_csv_path, combined_master)

    persistent_master_csv_path: Optional[str] = None
    persistent_master_row_count: Optional[int] = None
    replace_targets = [(res.server, res.database) for res in results if res.ok]
    if persistent_master_path is not None:
        persistent_path = Path(persistent_master_path)
        existing_master = _read_master_privileges_csv(persistent_path)
        merged_master = merge_master_privileges(
            existing_master,
            combined_master,
            replace_targets=replace_targets,
        )
        _write_master_privileges_csv(persistent_path, merged_master)
        persistent_master_csv_path = str(persistent_path)
        persistent_master_row_count = len(merged_master)
        if on_log:
            on_log(
                f"Persistent master ({persistent_master_row_count} rows, "
                f"refreshed {len(replace_targets)} database(s)): {persistent_path}"
            )

    manifest = {
        "exported_at_utc": datetime.now(timezone.utc).isoformat(),
        "database_count": len(rows),
        "success_count": sum(1 for r in results if r.ok),
        "failure_count": sum(1 for r in results if not r.ok),
        "master_csv": str(master_csv_path),
        "master_row_count": len(combined_master),
        "master_privilege_row_count": len(master_all),
        "schema_row_count": len(schemas_all),
        "master_privilege_columns": list(MASTER_PRIVILEGE_COLUMNS),
        "persistent_master_csv": persistent_master_csv_path,
        "persistent_master_row_count": persistent_master_row_count,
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
        "master_csv_path": str(master_csv_path),
        "master_row_count": len(combined_master),
        "master_privilege_row_count": len(master_all),
        "schema_row_count": len(schemas_all),
        "persistent_master_csv_path": persistent_master_csv_path,
        "persistent_master_row_count": persistent_master_row_count,
    }