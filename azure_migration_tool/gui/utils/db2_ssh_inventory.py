# Author: Satish Chauhan
"""Extract DB2 schemas and privileges over SSH (db2 CLI on server)."""

from __future__ import annotations

import logging
import re
import shlex
from typing import Any, Dict, List, Optional, Tuple

from gui.utils.db2_ssh_discovery import resolve_ssh_credentials_for_db2_row, run_ssh_command

logger = logging.getLogger(__name__)


def _shell_quote(value: str) -> str:
    return shlex.quote(value or "")


def _db2_profile_prefix() -> str:
    return (
        ". $HOME/sqllib/db2profile 2>/dev/null; "
        ". /home/db2inst1/sqllib/db2profile 2>/dev/null; "
    )


def _run_db2_sql(
    row: Dict[str, Any],
    database: str,
    sql: str,
    *,
    timeout: int = 180,
) -> str:
    normalized = dict(row)
    host = str(normalized.get("src_server") or "")
    db2_user = str(normalized.get("src_user") or "")
    db2_password = str(normalized.get("src_password") or "")
    ssh_user, ssh_password, ssh_port, ssh_key_path = resolve_ssh_credentials_for_db2_row(
        normalized
    )
    if not database or not db2_user:
        raise ValueError("Database and DB2 user are required for SSH extract.")

    connect = (
        f"db2 connect to {_shell_quote(database)} user {_shell_quote(db2_user)} "
        f"using {_shell_quote(db2_password)}"
    )
    remote = (
        f"bash -lc {_shell_quote(_db2_profile_prefix() + connect + ' >/dev/null && db2 -x ' + _shell_quote(sql))}"
    )
    return run_ssh_command(
        host,
        ssh_user,
        remote,
        ssh_password=ssh_password,
        ssh_port=ssh_port,
        ssh_key_path=ssh_key_path,
        timeout=timeout,
    )


def fetch_db2_schemas_via_ssh(row: Dict[str, Any], database: str) -> List[str]:
    sql = (
        "SELECT RTRIM(SCHEMANAME) FROM SYSCAT.SCHEMATA "
        "WHERE SCHEMANAME NOT LIKE 'SYS%' ORDER BY 1"
    )
    text = _run_db2_sql(row, database, sql)
    seen: set[str] = set()
    out: List[str] = []
    for line in text.splitlines():
        name = line.strip()
        if not name or name.startswith("SQL"):
            continue
        key = name.casefold()
        if key in seen:
            continue
        seen.add(key)
        out.append(name)
    return out


def _parse_db2_x_rows(text: str, columns: int) -> List[List[str]]:
    rows: List[List[str]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.upper().startswith("SQL"):
            continue
        parts = re.split(r"\s+", line, maxsplit=columns - 1)
        if len(parts) < columns:
            continue
        rows.append([p.strip() for p in parts])
    return rows


def fetch_db2_tabauth_via_ssh(row: Dict[str, Any], database: str) -> List[Dict[str, Any]]:
    sql = (
        "SELECT RTRIM(t.GRANTEE), RTRIM(t.TABSCHEMA), COALESCE(tab.TYPE,'T'), "
        "t.CONTROLAUTH, t.ALTERAUTH, t.DELETEAUTH, t.INDEXAUTH, t.INSERTAUTH, "
        "t.REFAUTH, t.SELECTAUTH, t.UPDATEAUTH "
        "FROM SYSCAT.TABAUTH t "
        "LEFT JOIN SYSCAT.TABLES tab ON t.TABSCHEMA=tab.TABSCHEMA AND t.TABNAME=tab.TABNAME"
    )
    try:
        text = _run_db2_sql(row, database, sql)
    except Exception as exc:
        sql = (
            "SELECT RTRIM(GRANTEE), RTRIM(TABSCHEMA), 'T', "
            "CONTROLAUTH, ALTERAUTH, DELETEAUTH, INDEXAUTH, INSERTAUTH, "
            "REFAUTH, SELECTAUTH, UPDATEAUTH FROM SYSCAT.TABAUTH"
        )
        text = _run_db2_sql(row, database, sql)
        logger.debug("TABAUTH join fallback after: %s", exc)

    wide_rows: List[Dict[str, Any]] = []
    for parts in _parse_db2_x_rows(text, 11):
        wide_rows.append(
            {
                "GRANTEE": parts[0],
                "TABSCHEMA": parts[1],
                "TABLE_TYPE": parts[2],
                "CONTROLAUTH": parts[3],
                "ALTERAUTH": parts[4],
                "DELETEAUTH": parts[5],
                "INDEXAUTH": parts[6],
                "INSERTAUTH": parts[7],
                "REFAUTH": parts[8],
                "SELECTAUTH": parts[9],
                "UPDATEAUTH": parts[10],
            }
        )
    return wide_rows


def export_db2_database_via_ssh(
    row: Dict[str, Any],
    database: str,
    *,
    server: str,
) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    """Return (schema_inventory_rows, master_privilege_rows) using SSH/db2 CLI."""
    try:
        from src.inventory.database_users_export import (
            build_schema_inventory_rows,
            unpivot_db2_tabauth_rows,
        )
    except ImportError:
        from azure_migration_tool.src.inventory.database_users_export import (
            build_schema_inventory_rows,
            unpivot_db2_tabauth_rows,
        )

    schema_names = fetch_db2_schemas_via_ssh(row, database)
    schema_rows = build_schema_inventory_rows(
        server=server, database=database, schema_names=schema_names
    )
    wide = fetch_db2_tabauth_via_ssh(row, database)
    master_rows = unpivot_db2_tabauth_rows(wide, server=server, database=database)
    return schema_rows, master_rows