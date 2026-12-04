# Author: S@tish Ch@uhan

"""Database type helpers for SQL Server, DB2, MySQL, and MariaDB."""

from __future__ import annotations

MYSQL_FAMILY = frozenset({"mysql", "mariadb"})


def normalize_db_type(db_type: str) -> str:
    return (db_type or "sqlserver").strip().lower()


def is_mysql_db_type(db_type: str) -> bool:
    return normalize_db_type(db_type) in MYSQL_FAMILY


def is_db2_db_type(db_type: str) -> bool:
    return normalize_db_type(db_type) == "db2"


def is_sqlserver_db_type(db_type: str) -> bool:
    t = normalize_db_type(db_type)
    return t in ("sqlserver", "azure_sql", "azuresql", "")


def source_requires_explicit_schema(db_type: str) -> bool:
    """True when bare table names must not default to dbo (DB2, MySQL/MariaDB)."""
    return is_db2_db_type(db_type) or is_mysql_db_type(db_type)


def default_port_for_db_type(db_type: str) -> int:
    t = normalize_db_type(db_type)
    if t == "db2":
        return 50000
    if is_mysql_db_type(t):
        return 3306
    return 1433


def mysql_table_ref(schema: str, table: str) -> str:
    """Quoted table reference for MySQL/MariaDB."""
    s = (schema or "").replace("`", "``")
    t = (table or "").replace("`", "``")
    return f"`{s}`.`{t}`"